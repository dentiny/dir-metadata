use std::time::SystemTime;

use super::lex_split::compute_lex_splits;
use super::*;

// Count raw entries before filtering, including mixed files and prefixes.
// A partial listing must never be committed as a complete directory.
pub(super) const MAX_PROBE_ENTRIES: usize = 4_096;
const MAX_DRILL_DEPTH: usize = 4;

#[derive(Clone)]
pub(super) struct ShardSplitter {
    pub(super) backend: ObjectStorageBackend,
    pub(super) root_prefix: Arc<str>,
    pub(super) native_start_after: bool,
    pub(super) allow_range_coalescing: bool,
    pub(super) max_probe_entries: usize,
}

pub(super) struct PromoteDirPlan {
    d_rel: String,
    d_op: String,
    c_end: String,
    files: DirMetadata,
    subdirs: Vec<ChildSubdir>,
    boundary_file: Option<EntryInfo>,
}

pub(super) struct PromoteLexPlan {
    d_rel: String,
    d_op: String,
    shard_end: EndBound,
    range_starts: Vec<String>,
    boundary_file: Option<EntryInfo>,
}

pub(super) enum SplitPlan {
    /// Promote `d_op` using an exact shallow listing of remaining entries.
    PromoteDir(PromoteDirPlan),
    /// Promote `d_op` without a full shallow listing and split its remaining
    /// keyspace lexicographically into range shards (`include_parent_files = true`).
    /// Used for wide directories that exceed `max_probe_entries` and for flat
    /// leaf directories with many direct files.
    PromoteLex(PromoteLexPlan),
    /// Further split an already-promoted lexicographic range shard in-place
    /// under `shard.parent_idx`.
    SplitRange { splits: Vec<String> },
}

/// Per-directory context shared across probe helpers.
struct DirProbeContext<'a> {
    d_rel: String,
    d_op: String,
    d_end: String,
    eff_d_end: EndBound,
    parent_end: Option<&'a EndBound>,
    include_parent_files: bool,
    target_splits: usize,
}

/// Mutable state passed through `SplitPlanner::apply` helpers.
struct ApplyState<'a> {
    shard: &'a mut ShardStream,
    nodes: &'a mut Vec<ExpandedNode>,
    pending_shards: &'a mut VecDeque<ShardSpec>,
    idle_slots: usize,
}

/// Input describing a directory promotion shared by `PromoteDir` and `PromoteLex`.
struct PromotionSpec {
    d_rel: String,
    d_op: String,
    direct_files: DirMetadata,
    boundary_file: Option<EntryInfo>,
    extra_children: usize,
    shard_end: EndBound,
    shard_include_parent_files: bool,
}

impl ShardSplitter {
    pub(super) fn new(
        backend: ObjectStorageBackend,
        root_prefix: Arc<str>,
        native_start_after: bool,
        allow_range_coalescing: bool,
    ) -> Self {
        Self {
            backend,
            root_prefix,
            native_start_after,
            allow_range_coalescing,
            max_probe_entries: MAX_PROBE_ENTRIES,
        }
    }

    // Only the paused shard is owned across awaits. Node indices remain stable
    // because an outstanding shard keeps its ancestors alive.
    pub(super) async fn probe(
        self,
        mut shard: ShardStream,
        permit: OwnedSemaphorePermit,
        entry: opendal::Entry,
        target_splits: usize,
    ) -> Result<(ShardStream, OwnedSemaphorePermit, Vec<SplitPlan>)> {
        let mut plans = Vec::new();
        let mut parent = self.parent_prefix(&shard.parent_rel);
        let mut end = shard.end_bound.clone();
        let mut include_parent_files = shard.include_parent_files;

        for _ in 0..MAX_DRILL_DEPTH {
            let Some(dir) = next_child_component(&parent, entry.path()) else {
                if include_parent_files {
                    let splits =
                        compute_lex_splits(&parent, entry.path(), end.as_ref(), target_splits);
                    if !splits.is_empty() {
                        plans.push(SplitPlan::SplitRange { splits });
                    }
                }
                break;
            };

            let d_op = format!("{parent}{dir}/");
            let d_end = replace_trailing_slash_with_zero(&d_op);
            let ctx = DirProbeContext {
                d_rel: self.rel_from_op(&d_op),
                eff_d_end: EndBound::min_with_exclusive(end.as_ref(), &d_end),
                d_op,
                d_end,
                parent_end: end.as_ref(),
                include_parent_files,
                target_splits,
            };

            let Some(child) = next_child_component(&ctx.d_op, entry.path()) else {
                if let Some(plan) = self.probe_flat_leaf(ctx, entry.path()).await? {
                    plans.push(SplitPlan::PromoteLex(plan));
                }
                break;
            };

            if shard.probed_dir_op.as_ref() == Some(&ctx.d_op) {
                break;
            }

            let c_op = format!("{}{child}/", ctx.d_op);
            let c_end = replace_trailing_slash_with_zero(&c_op);
            let has_tail = shard.list_prefix != ctx.d_op
                && end.as_ref().is_none_or(|e| e.has_keys_after(&ctx.d_end));

            match self
                .list_dir_after(&ctx.d_op, &c_op, &c_end, &ctx.eff_d_end)
                .await?
            {
                Some((files, subdirs)) => {
                    let boundary_file = self.maybe_stat_boundary_file(&ctx).await?;
                    let drill = !has_tail && subdirs.is_empty();
                    parent = ctx.d_op.clone();
                    include_parent_files = false;
                    plans.push(SplitPlan::PromoteDir(PromoteDirPlan {
                        d_rel: ctx.d_rel,
                        d_op: ctx.d_op,
                        c_end: c_end.clone(),
                        files,
                        subdirs,
                        boundary_file,
                    }));
                    end = Some(EndBound::min_with_exclusive(end.as_ref(), &c_end));
                    if !drill {
                        break;
                    }
                }
                None => {
                    let d_op_for_mark = ctx.d_op.clone();
                    match self.probe_subdir_overflow(ctx, c_end, has_tail).await? {
                        Some(plan) => plans.push(SplitPlan::PromoteLex(plan)),
                        None => shard.probed_dir_op = Some(d_op_for_mark),
                    }
                    break;
                }
            }
        }
        Ok((shard, permit, plans))
    }

    fn parent_prefix(&self, parent_rel: &str) -> String {
        let mut parent = self.root_prefix.to_string();
        if !parent_rel.is_empty() {
            parent.push_str(parent_rel);
            parent.push('/');
        }
        parent
    }

    fn rel_from_op(&self, d_op: &str) -> String {
        d_op[self.root_prefix.len()..]
            .trim_end_matches('/')
            .to_owned()
    }

    async fn probe_flat_leaf(
        &self,
        ctx: DirProbeContext<'_>,
        cursor: &str,
    ) -> Result<Option<PromoteLexPlan>> {
        let splits = compute_lex_splits(&ctx.d_op, cursor, Some(&ctx.eff_d_end), ctx.target_splits);
        if splits.is_empty() {
            return Ok(None);
        }
        let boundary_file = self.maybe_stat_boundary_file(&ctx).await?;
        let shard_end = EndBound::Inclusive(splits[0].clone());
        Ok(Some(PromoteLexPlan {
            d_rel: ctx.d_rel,
            d_op: ctx.d_op,
            shard_end,
            range_starts: splits,
            boundary_file,
        }))
    }

    async fn probe_subdir_overflow(
        &self,
        ctx: DirProbeContext<'_>,
        c_end: String,
        has_tail: bool,
    ) -> Result<Option<PromoteLexPlan>> {
        let splits = compute_lex_splits(&ctx.d_op, &c_end, Some(&ctx.eff_d_end), ctx.target_splits);
        let has_after_c = ctx.eff_d_end.has_keys_after(&c_end);
        if splits.is_empty() && !(has_after_c && has_tail) {
            return Ok(None);
        }
        let boundary_file = self.maybe_stat_boundary_file(&ctx).await?;
        let shard_end = EndBound::min_with_inclusive(ctx.parent_end, &c_end);
        let mut range_starts = Vec::with_capacity(splits.len() + 1);
        if has_after_c {
            range_starts.push(c_end);
        }
        range_starts.extend(splits);
        Ok(Some(PromoteLexPlan {
            d_rel: ctx.d_rel,
            d_op: ctx.d_op,
            shard_end,
            range_starts,
            boundary_file,
        }))
    }

    async fn maybe_stat_boundary_file(
        &self,
        ctx: &DirProbeContext<'_>,
    ) -> Result<Option<EntryInfo>> {
        if !ctx.include_parent_files || !ctx.parent_end.is_none_or(|e| e.contains(&ctx.d_end)) {
            return Ok(None);
        }
        self.stat_boundary_file(&ctx.d_end).await
    }

    async fn stat_boundary_file(&self, path: &str) -> Result<Option<EntryInfo>> {
        let backend = &self.backend;
        if let Some(filter) = &backend.filter {
            let url = format!("{}/{}", backend.root, path.trim_end_matches('/'));
            let base_len = backend.root.len()
                + if self.root_prefix.is_empty() {
                    0
                } else {
                    1 + self.root_prefix.trim_end_matches('/').len()
                };
            if !passes_filter(filter, &url, base_len) {
                return Ok(None);
            }
        }
        match backend.operator.stat(path).await {
            Ok(meta) if meta.is_file() => Ok(Some(EntryInfo {
                size: meta.content_length(),
                last_modified: meta.last_modified().map(SystemTime::from),
            })),
            Ok(_) => Ok(None),
            Err(err) if err.kind() == opendal::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    // Start after the prefix, not its exclusive upper bound: a direct file
    // named exactly like that bound belongs to the promoted node.
    async fn list_dir_after(
        &self,
        dir_op: &str,
        start_after_hint: &str,
        min_inclusive: &str,
        end_bound: &EndBound,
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

        let mut remaining = self.max_probe_entries;
        while let Some(entry) = lister.try_next().await? {
            let path = entry.path();
            if end_bound.is_past(path) {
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
        let mut state = ApplyState {
            shard,
            nodes,
            pending_shards,
            idle_slots,
        };
        for plan in plans {
            match plan {
                SplitPlan::PromoteDir(p) => self.apply_promote_dir(p, &mut state),
                SplitPlan::PromoteLex(p) => self.apply_promote_lex(p, &mut state),
                SplitPlan::SplitRange { splits } => self.apply_split_range(splits, &mut state),
            }
        }
    }

    fn apply_promote_dir(&self, plan: PromoteDirPlan, state: &mut ApplyState<'_>) {
        let eff_c_end = EndBound::min_with_exclusive(state.shard.end_bound.as_ref(), &plan.c_end);
        let (node_d_idx, eff_d_end) = self.promote_node(
            PromotionSpec {
                d_rel: plan.d_rel,
                d_op: plan.d_op,
                direct_files: plan.files,
                boundary_file: plan.boundary_file,
                extra_children: 0,
                shard_end: eff_c_end,
                shard_include_parent_files: false,
            },
            state,
        );

        // Reuse the initial frontier planner. Only coalesced ranges need
        // clipping: individual child prefixes already lie within the probe.
        if !plan.subdirs.is_empty() {
            let mut children = plan_shards(
                state.nodes,
                vec![(node_d_idx, plan.subdirs)],
                state.idle_slots.saturating_mul(2).max(2),
                self.allow_range_coalescing,
                self.native_start_after,
            );
            if let Some(first) = children.front_mut().filter(|s| s.initial_dir_rel.is_none()) {
                first.start_after = Some(plan.c_end);
                children.back_mut().unwrap().end_bound = Some(eff_d_end);
            }
            state.pending_shards.append(&mut children);
        }
    }

    fn apply_promote_lex(&self, plan: PromoteLexPlan, state: &mut ApplyState<'_>) {
        let d_rel = plan.d_rel.clone();
        let d_op = plan.d_op.clone();
        let (node_d_idx, eff_d_end) = self.promote_node(
            PromotionSpec {
                d_rel: plan.d_rel,
                d_op: plan.d_op,
                direct_files: DirMetadata::default(),
                boundary_file: plan.boundary_file,
                extra_children: plan.range_starts.len(),
                shard_end: plan.shard_end,
                shard_include_parent_files: true,
            },
            state,
        );

        self.push_range_shards(
            node_d_idx,
            &d_rel,
            &d_op,
            &plan.range_starts,
            Some(eff_d_end),
            state.pending_shards,
        );
    }

    fn apply_split_range(&self, splits: Vec<String>, state: &mut ApplyState<'_>) {
        if splits.is_empty() {
            return;
        }
        let parent_idx = state.shard.parent_idx;
        let parent_rel = state.shard.parent_rel.clone();
        let list_prefix = state.nodes[parent_idx].operator_dir.clone();
        let old_end_bound = state.shard.end_bound.clone();

        state.shard.end_bound = Some(EndBound::Inclusive(splits[0].clone()));
        state.nodes[parent_idx].pending_children += splits.len();

        self.push_range_shards(
            parent_idx,
            &parent_rel,
            &list_prefix,
            &splits,
            old_end_bound,
            state.pending_shards,
        );
    }

    /// Promotes `spec.d_rel` into a new `ExpandedNode` under `shard.parent_idx`,
    /// spawns any sibling tail shard beyond `d_end`, and shrinks `shard` to stay
    /// inside the promoted node.
    fn promote_node(&self, spec: PromotionSpec, state: &mut ApplyState<'_>) -> (usize, EndBound) {
        let d_end = replace_trailing_slash_with_zero(&spec.d_op);
        let eff_d_end = EndBound::min_with_exclusive(state.shard.end_bound.as_ref(), &d_end);
        let old_parent_idx = state.shard.parent_idx;
        let old_parent_rel = state.shard.parent_rel.clone();
        let old_end_bound = state.shard.end_bound.clone();
        let old_include_parent_files = state.shard.include_parent_files;

        let has_sibling_tail = state.shard.list_prefix != spec.d_op
            && old_end_bound
                .as_ref()
                .is_none_or(|e| e.has_keys_after(&d_end));

        let mut node_meta = state.shard.promote_front(&spec.d_rel);
        state.nodes[old_parent_idx].meta += std::mem::take(&mut state.shard.completed_top_meta);
        if let Some(info) = spec.boundary_file {
            info.add_to(&mut state.nodes[old_parent_idx].meta);
        }

        let direct_file_count = spec.direct_files.file_count;
        node_meta += spec.direct_files;

        let node_d_idx = state.nodes.len();
        state.nodes.push(ExpandedNode {
            rel_path: spec.d_rel.clone(),
            operator_dir: spec.d_op,
            parent: Some(old_parent_idx),
            meta: node_meta,
            direct_file_count,
            pending_children: 1 + spec.extra_children,
        });

        if has_sibling_tail {
            state.pending_shards.push_back(ShardSpec {
                parent_idx: old_parent_idx,
                parent_rel: old_parent_rel,
                list_prefix: state.shard.list_prefix.clone(),
                start_after: Some(d_end),
                use_server_start_after: self.native_start_after,
                end_bound: old_end_bound,
                initial_dir_rel: None,
                include_parent_files: old_include_parent_files,
            });
            state.nodes[old_parent_idx].pending_children += 1;
        }

        state.shard.parent_idx = node_d_idx;
        state.shard.parent_rel = spec.d_rel;
        state.shard.end_bound = Some(spec.shard_end);
        state.shard.include_parent_files = spec.shard_include_parent_files;

        (node_d_idx, eff_d_end)
    }

    fn push_range_shards(
        &self,
        parent_idx: usize,
        parent_rel: &str,
        list_prefix: &str,
        range_starts: &[String],
        final_end: Option<EndBound>,
        pending_shards: &mut VecDeque<ShardSpec>,
    ) {
        for (i, start) in range_starts.iter().enumerate() {
            let end_bound = range_starts
                .get(i + 1)
                .map(|next| EndBound::Inclusive(next.clone()))
                .or_else(|| final_end.clone());
            pending_shards.push_back(ShardSpec {
                parent_idx,
                parent_rel: parent_rel.to_owned(),
                list_prefix: list_prefix.to_owned(),
                start_after: Some(start.clone()),
                use_server_start_after: self.native_start_after,
                end_bound,
                initial_dir_rel: None,
                include_parent_files: true,
            });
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
        let splitter = ShardSplitter::new(backend, Arc::from(""), false, true);
        let end = EndBound::Exclusive("a0".to_owned());
        assert!(
            splitter
                .list_dir_after("a/", "a/a/", "a/a0", &end)
                .await
                .unwrap()
                .is_none()
        );
    }
}
