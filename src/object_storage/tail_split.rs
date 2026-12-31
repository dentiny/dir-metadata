use super::*;

// Count raw entries before filtering, including mixed files and prefixes.
// A partial listing must never be committed as a complete directory.
const MAX_PROBE_ENTRIES: usize = 4_096;
const MAX_DRILL_DEPTH: usize = 4;

#[derive(Clone)]
pub(super) struct SplitPlanner {
    pub(super) backend: ObjectStorageBackend,
    pub(super) root_prefix: Arc<str>,
    pub(super) native_start_after: bool,
    pub(super) allow_range_coalescing: bool,
}

pub(super) struct SplitPlan {
    d_rel: String,
    d_op: String,
    c_end: String,
    files: DirMetadata,
    subdirs: Vec<ChildSubdir>,
}

impl SplitPlanner {
    // Only the paused shard is owned across awaits. Node indices remain stable
    // because an outstanding shard keeps its ancestors alive.
    pub(super) async fn probe(
        self,
        mut shard: ShardStream,
        permit: OwnedSemaphorePermit,
        entry: opendal::Entry,
    ) -> Result<(ShardStream, OwnedSemaphorePermit, Vec<SplitPlan>)> {
        let mut plans = Vec::new();
        let mut parent = self.root_prefix.to_string();
        if !shard.parent_rel.is_empty() {
            parent.push_str(&shard.parent_rel);
            parent.push('/');
        }
        let mut end = shard.end_exclusive.clone();
        for _ in 0..MAX_DRILL_DEPTH {
            let Some(dir) = next_child_component(&parent, entry.path()) else {
                break;
            };
            let d_op = format!("{parent}{dir}/");
            if shard.probed_dir_op.as_ref() == Some(&d_op) {
                break;
            }
            let Some(child) = next_child_component(&d_op, entry.path()) else {
                break;
            };
            let c_op = format!("{d_op}{child}/");
            let c_end = replace_trailing_slash_with_zero(&c_op);
            let d_end = replace_trailing_slash_with_zero(&d_op);
            let bound = min_bound(&d_end, end.as_deref());
            let Some((files, subdirs)) = self.list_dir_after(&d_op, &c_op, &c_end, &bound).await?
            else {
                shard.probed_dir_op = Some(d_op);
                break;
            };
            let has_tail = shard.list_prefix != d_op && end.as_ref().is_none_or(|e| d_end < *e);
            let drill = !has_tail && subdirs.is_empty();
            let d_rel = d_op[self.root_prefix.len()..]
                .trim_end_matches('/')
                .to_owned();
            parent = d_op.clone();
            end = Some(min_bound(&c_end, end.as_deref()));
            plans.push(SplitPlan {
                d_rel,
                d_op,
                c_end,
                files,
                subdirs,
            });
            if !drill {
                break;
            }
        }
        Ok((shard, permit, plans))
    }

    // Start after the prefix, not its exclusive upper bound: a direct file
    // named exactly like that bound belongs to the promoted node.
    async fn list_dir_after(
        &self,
        dir_op: &str,
        start_after_hint: &str,
        min_inclusive: &str,
        end_exclusive: &str,
    ) -> Result<Option<(DirMetadata, Vec<ChildSubdir>)>> {
        let root_prefix = self.root_prefix.as_ref();
        let backend = &self.backend;
        let mut req = backend.operator.lister_with(dir_op).recursive(false);
        if self.native_start_after {
            req = req.start_after(start_after_hint);
        }
        let mut lister = req.await?;

        let mut files = DirMetadata::default();
        let mut subdirs = Vec::new();

        let mut remaining = MAX_PROBE_ENTRIES;
        while let Some(entry) = lister.try_next().await? {
            let path = entry.path();
            if path >= end_exclusive {
                break;
            }
            if remaining == 0 {
                return Ok(None);
            }
            remaining -= 1;
            if path == dir_op || path < min_inclusive {
                continue;
            }

            if let Some(filter) = &backend.filter {
                let url = format!("{}/{}", backend.root, path.trim_end_matches('/'));
                if !filter(&url) {
                    continue;
                }
            }

            if entry.metadata().is_dir() {
                let op_dir = if path.ends_with('/') {
                    path.to_owned()
                } else {
                    format!("{path}/")
                };
                let rel_path = op_dir
                    .strip_prefix(root_prefix)
                    .unwrap_or(&op_dir)
                    .trim_matches('/')
                    .to_owned();
                if !rel_path.is_empty() {
                    let url = format!("{}/{}", backend.root, op_dir.trim_end_matches('/'));
                    subdirs.push(ChildSubdir {
                        url,
                        operator_dir: op_dir,
                        rel_path,
                    });
                }
            } else if let Some(info) = entry_info(&backend.operator, &entry).await? {
                info.add_to(&mut files);
            }
        }

        subdirs.sort_unstable_by(|a, b| a.operator_dir.cmp(&b.operator_dir));
        Ok(Some((files, subdirs)))
    }

    pub(super) fn apply(
        &self,
        plans: Vec<SplitPlan>,
        shard: &mut ShardStream,
        nodes: &mut Vec<ExpandedNode>,
        pending_shards: &mut VecDeque<ShardSpec>,
        idle_slots: usize,
    ) {
        let native_start_after = self.native_start_after;
        for SplitPlan {
            d_rel,
            d_op,
            c_end,
            files,
            subdirs,
        } in plans
        {
            let d_end = replace_trailing_slash_with_zero(&d_op);
            let eff_d_end = min_bound(&d_end, shard.end_exclusive.as_deref());
            let eff_c_end = min_bound(&c_end, shard.end_exclusive.as_deref());
            let old_parent_idx = shard.parent_idx;
            let old_parent_rel = shard.parent_rel.clone();
            let old_end_exclusive = shard.end_exclusive.clone();

            let has_sibling_tail = shard.list_prefix != d_op
                && old_end_exclusive
                    .as_deref()
                    .is_none_or(|e| d_end.as_str() < e);

            // Promote `d_rel` into a new `ExpandedNode` under `old_parent_idx`.
            let mut node_meta = shard.promote_front(&d_rel);
            nodes[old_parent_idx].meta += std::mem::take(&mut shard.completed_top_meta);

            let direct_file_count = files.file_count;
            node_meta += files;

            let node_d_idx = nodes.len();
            nodes.push(ExpandedNode {
                rel_path: d_rel.clone(),
                operator_dir: d_op.clone(),
                parent: Some(old_parent_idx),
                meta: node_meta,
                direct_file_count,
                pending_children: 1, // `shard` itself (shrunk to `< eff_c_end`)
            });

            if has_sibling_tail {
                pending_shards.push_back(ShardSpec {
                    parent_idx: old_parent_idx,
                    parent_rel: old_parent_rel,
                    list_prefix: shard.list_prefix.clone(),
                    start_after: Some(d_end),
                    use_server_start_after: native_start_after,
                    end_exclusive: old_end_exclusive.clone(),
                    initial_dir_rel: None,
                });
                nodes[old_parent_idx].pending_children += 1;
            }

            // Shrink `shard` to stay under `node_d_idx` and stop at `eff_c_end`.
            shard.parent_idx = node_d_idx;
            shard.parent_rel = d_rel;
            shard.end_exclusive = Some(eff_c_end);

            // Reuse the initial frontier planner. Only coalesced ranges need
            // clipping: individual child prefixes already lie within the probe.
            if !subdirs.is_empty() {
                let mut children = plan_shards(
                    nodes,
                    vec![(node_d_idx, subdirs)],
                    idle_slots.saturating_mul(2).max(2),
                    self.allow_range_coalescing,
                    native_start_after,
                );
                if let Some(first) = children.front_mut().filter(|s| s.initial_dir_rel.is_none()) {
                    first.start_after = Some(c_end);
                    children.back_mut().unwrap().end_exclusive = Some(eff_d_end);
                }
                pending_shards.append(&mut children);
            }
        }
    }
}

/// Extracts the first directory component strictly beneath `dir_prefix` in
/// `entry_path`, if `entry_path` lies inside a subdirectory of `dir_prefix`.
fn next_child_component<'a>(dir_prefix: &str, entry_path: &'a str) -> Option<&'a str> {
    let rest = entry_path.strip_prefix(dir_prefix)?;
    let (seg, _) = rest.split_once('/')?;
    (!seg.is_empty()).then_some(seg)
}

fn min_bound(a: &str, b: Option<&str>) -> String {
    match b {
        Some(b) if b < a => b.to_owned(),
        _ => a.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mixed_probe_counts_filtered_entries_and_discards_partial_results() {
        let op = Operator::new(opendal::services::Memory::default()).unwrap();
        op.write("a/b/file", "x").await.unwrap();
        for i in 0..=MAX_PROBE_ENTRIES {
            op.write(&format!("a/z{i}"), "x").await.unwrap();
        }
        let backend = ObjectStorageBackend::new(op).with_filter(|url| !url.contains("/z"));
        let planner = SplitPlanner {
            backend,
            root_prefix: Arc::from(""),
            native_start_after: false,
            allow_range_coalescing: true,
        };
        assert!(
            planner
                .list_dir_after("a/", "a/a/", "a/a0", "a0")
                .await
                .unwrap()
                .is_none()
        );
    }
}
