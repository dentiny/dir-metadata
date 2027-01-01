use std::time::SystemTime;

use super::*;

// Count raw entries before filtering, including mixed files and prefixes.
// A partial listing must never be committed as a complete directory.
const MAX_PROBE_ENTRIES: usize = 4_096;
const MAX_DRILL_DEPTH: usize = 4;
const MAX_LEX_PREFIX_LEN: usize = 16;

#[derive(Clone)]
pub(super) struct SplitPlanner {
    pub(super) backend: ObjectStorageBackend,
    pub(super) root_prefix: Arc<str>,
    pub(super) native_start_after: bool,
    pub(super) allow_range_coalescing: bool,
    pub(super) max_probe_entries: usize,
}

pub(super) enum SplitPlan {
    /// Promote `d_op` using an exact shallow listing of remaining entries.
    PromoteDir {
        d_rel: String,
        d_op: String,
        c_end: String,
        files: DirMetadata,
        subdirs: Vec<ChildSubdir>,
        boundary_file: Option<EntryInfo>,
    },
    /// Promote `d_op` without a full shallow listing and split its remaining
    /// keyspace lexicographically into range shards (`include_parent_files = true`).
    /// Used for wide directories that exceed `max_probe_entries` and for flat
    /// leaf directories with many direct files.
    PromoteLex {
        d_rel: String,
        d_op: String,
        shard_end: EndBound,
        range_starts: Vec<String>,
        boundary_file: Option<EntryInfo>,
    },
    /// Further split an already-promoted lexicographic range shard in-place
    /// under `shard.parent_idx`.
    SplitRange { splits: Vec<String> },
}

impl SplitPlanner {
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
        let mut parent = self.root_prefix.to_string();
        if !shard.parent_rel.is_empty() {
            parent.push_str(&shard.parent_rel);
            parent.push('/');
        }
        let mut end = shard.end_bound.clone();
        let mut include_parent_files = shard.include_parent_files;

        for _ in 0..MAX_DRILL_DEPTH {
            let Some(dir) = next_child_component(&parent, entry.path()) else {
                // `entry` is a direct file of `parent`. If `parent` is already a
                // lexicographically-split node, subdivide the remaining range in-place.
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
            let eff_d_end = EndBound::min_with_exclusive(end.as_ref(), &d_end);
            let d_rel = d_op[self.root_prefix.len()..]
                .trim_end_matches('/')
                .to_owned();
            let d_end_in_range = end.as_ref().is_none_or(|e| e.contains(&d_end));

            let Some(child) = next_child_component(&d_op, entry.path()) else {
                // `entry` is a direct file of `d_op` (a flat leaf directory).
                // Promote `d_op` and split its remaining keyspace lexicographically.
                let splits =
                    compute_lex_splits(&d_op, entry.path(), Some(&eff_d_end), target_splits);
                if !splits.is_empty() {
                    let boundary_file = if include_parent_files && d_end_in_range {
                        self.stat_boundary_file(&d_end).await?
                    } else {
                        None
                    };
                    let shard_end = EndBound::Inclusive(splits[0].clone());
                    plans.push(SplitPlan::PromoteLex {
                        d_rel,
                        d_op,
                        shard_end,
                        range_starts: splits,
                        boundary_file,
                    });
                }
                break;
            };

            if shard.probed_dir_op.as_ref() == Some(&d_op) {
                break;
            }

            let c_op = format!("{d_op}{child}/");
            let c_end = replace_trailing_slash_with_zero(&c_op);
            let has_tail =
                shard.list_prefix != d_op && end.as_ref().is_none_or(|e| e.has_keys_after(&d_end));

            match self
                .list_dir_after(&d_op, &c_op, &c_end, &eff_d_end)
                .await?
            {
                Some((files, subdirs)) => {
                    let boundary_file = if include_parent_files && d_end_in_range {
                        self.stat_boundary_file(&d_end).await?
                    } else {
                        None
                    };
                    let drill = !has_tail && subdirs.is_empty();
                    parent = d_op.clone();
                    end = Some(EndBound::min_with_exclusive(end.as_ref(), &c_end));
                    include_parent_files = false;
                    plans.push(SplitPlan::PromoteDir {
                        d_rel,
                        d_op,
                        c_end,
                        files,
                        subdirs,
                        boundary_file,
                    });
                    if !drill {
                        break;
                    }
                }
                None => {
                    // `d_op` has more than `max_probe_entries` remaining entries.
                    // Fall back to lexicographic range-splitting of `(c_end, eff_d_end)`.
                    let splits = compute_lex_splits(&d_op, &c_end, Some(&eff_d_end), target_splits);
                    let has_after_c = eff_d_end.has_keys_after(&c_end);
                    if !splits.is_empty() || (has_after_c && has_tail) {
                        let boundary_file = if include_parent_files && d_end_in_range {
                            self.stat_boundary_file(&d_end).await?
                        } else {
                            None
                        };
                        let shard_end = EndBound::min_with_inclusive(end.as_ref(), &c_end);
                        let mut range_starts = Vec::with_capacity(splits.len() + 1);
                        if has_after_c {
                            range_starts.push(c_end);
                        }
                        range_starts.extend(splits);
                        plans.push(SplitPlan::PromoteLex {
                            d_rel,
                            d_op,
                            shard_end,
                            range_starts,
                            boundary_file,
                        });
                    } else {
                        shard.probed_dir_op = Some(d_op);
                    }
                    break;
                }
            }
        }
        Ok((shard, permit, plans))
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
        let native_start_after = self.native_start_after;
        for plan in plans {
            match plan {
                SplitPlan::PromoteDir {
                    d_rel,
                    d_op,
                    c_end,
                    files,
                    subdirs,
                    boundary_file,
                } => {
                    let d_end = replace_trailing_slash_with_zero(&d_op);
                    let eff_d_end = EndBound::min_with_exclusive(shard.end_bound.as_ref(), &d_end);
                    let eff_c_end = EndBound::min_with_exclusive(shard.end_bound.as_ref(), &c_end);
                    let old_parent_idx = shard.parent_idx;
                    let old_parent_rel = shard.parent_rel.clone();
                    let old_end_bound = shard.end_bound.clone();
                    let old_include_parent_files = shard.include_parent_files;

                    let has_sibling_tail = shard.list_prefix != d_op
                        && old_end_bound
                            .as_ref()
                            .is_none_or(|e| e.has_keys_after(&d_end));

                    // Promote `d_rel` into a new `ExpandedNode` under `old_parent_idx`.
                    let mut node_meta = shard.promote_front(&d_rel);
                    nodes[old_parent_idx].meta += std::mem::take(&mut shard.completed_top_meta);
                    if let Some(info) = boundary_file {
                        info.add_to(&mut nodes[old_parent_idx].meta);
                    }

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
                            end_bound: old_end_bound,
                            initial_dir_rel: None,
                            include_parent_files: old_include_parent_files,
                        });
                        nodes[old_parent_idx].pending_children += 1;
                    }

                    // Shrink `shard` to stay under `node_d_idx` and stop at `eff_c_end`.
                    shard.parent_idx = node_d_idx;
                    shard.parent_rel = d_rel;
                    shard.end_bound = Some(eff_c_end);
                    shard.include_parent_files = false;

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
                        if let Some(first) =
                            children.front_mut().filter(|s| s.initial_dir_rel.is_none())
                        {
                            first.start_after = Some(c_end);
                            children.back_mut().unwrap().end_bound = Some(eff_d_end);
                        }
                        pending_shards.append(&mut children);
                    }
                }
                SplitPlan::PromoteLex {
                    d_rel,
                    d_op,
                    shard_end,
                    range_starts,
                    boundary_file,
                } => {
                    let d_end = replace_trailing_slash_with_zero(&d_op);
                    let eff_d_end = EndBound::min_with_exclusive(shard.end_bound.as_ref(), &d_end);
                    let old_parent_idx = shard.parent_idx;
                    let old_parent_rel = shard.parent_rel.clone();
                    let old_end_bound = shard.end_bound.clone();
                    let old_include_parent_files = shard.include_parent_files;

                    let has_sibling_tail = shard.list_prefix != d_op
                        && old_end_bound
                            .as_ref()
                            .is_none_or(|e| e.has_keys_after(&d_end));

                    // Promote `d_rel` into a new `ExpandedNode` under `old_parent_idx`.
                    let node_meta = shard.promote_front(&d_rel);
                    nodes[old_parent_idx].meta += std::mem::take(&mut shard.completed_top_meta);
                    if let Some(info) = boundary_file {
                        info.add_to(&mut nodes[old_parent_idx].meta);
                    }

                    let node_d_idx = nodes.len();
                    nodes.push(ExpandedNode {
                        rel_path: d_rel.clone(),
                        operator_dir: d_op.clone(),
                        parent: Some(old_parent_idx),
                        meta: node_meta,
                        direct_file_count: 0,
                        pending_children: 1 + range_starts.len(),
                    });

                    if has_sibling_tail {
                        pending_shards.push_back(ShardSpec {
                            parent_idx: old_parent_idx,
                            parent_rel: old_parent_rel,
                            list_prefix: shard.list_prefix.clone(),
                            start_after: Some(d_end),
                            use_server_start_after: native_start_after,
                            end_bound: old_end_bound,
                            initial_dir_rel: None,
                            include_parent_files: old_include_parent_files,
                        });
                        nodes[old_parent_idx].pending_children += 1;
                    }

                    // Shrink `shard` to stay under `node_d_idx` and stop at `shard_end`.
                    shard.parent_idx = node_d_idx;
                    shard.parent_rel = d_rel.clone();
                    shard.end_bound = Some(shard_end);
                    shard.include_parent_files = true;

                    for i in 0..range_starts.len() {
                        let end_bound = range_starts
                            .get(i + 1)
                            .map(|next| EndBound::Inclusive(next.clone()))
                            .unwrap_or_else(|| eff_d_end.clone());
                        pending_shards.push_back(ShardSpec {
                            parent_idx: node_d_idx,
                            parent_rel: d_rel.clone(),
                            list_prefix: d_op.clone(),
                            start_after: Some(range_starts[i].clone()),
                            use_server_start_after: native_start_after,
                            end_bound: Some(end_bound),
                            initial_dir_rel: None,
                            include_parent_files: true,
                        });
                    }
                }
                SplitPlan::SplitRange { splits } => {
                    if splits.is_empty() {
                        continue;
                    }
                    let parent_idx = shard.parent_idx;
                    let parent_rel = shard.parent_rel.clone();
                    let list_prefix = nodes[parent_idx].operator_dir.clone();
                    let old_end_bound = shard.end_bound.clone();

                    shard.end_bound = Some(EndBound::Inclusive(splits[0].clone()));
                    nodes[parent_idx].pending_children += splits.len();

                    for i in 0..splits.len() {
                        let end_bound = splits
                            .get(i + 1)
                            .map(|next| EndBound::Inclusive(next.clone()))
                            .or_else(|| old_end_bound.clone());
                        pending_shards.push_back(ShardSpec {
                            parent_idx,
                            parent_rel: parent_rel.clone(),
                            list_prefix: list_prefix.clone(),
                            start_after: Some(splits[i].clone()),
                            use_server_start_after: native_start_after,
                            end_bound,
                            initial_dir_rel: None,
                            include_parent_files: true,
                        });
                    }
                }
            }
        }
    }
}

/// Computes strictly ascending lexicographic split boundaries inside `dir_op`
/// lying strictly between `cursor` and `end_bound`.
///
/// Every returned boundary `B` has the form `"{dir_op}{S}"` where `S` is a
/// non-empty ASCII string containing no `'/'`. Because `S` contains no `'/'`,
/// every subdirectory `"{dir_op}{sub}/"` lies 100% strictly on one side of `B`,
/// preserving single-emission bottom-up directory accounting while allowing
/// arbitrary parallel splitting of both wide directories and flat leaf
/// directories.
fn compute_lex_splits(
    dir_op: &str,
    cursor: &str,
    end_bound: Option<&EndBound>,
    max_splits: usize,
) -> Vec<String> {
    if max_splits == 0 {
        return Vec::new();
    }
    let Some(cur_rest) = cursor.strip_prefix(dir_op) else {
        return Vec::new();
    };
    let cur_comp = cur_rest.split('/').next().unwrap_or(cur_rest);

    let mut candidates = Vec::new();

    // Bounded mode: `end_bound` lies strictly inside `dir_op` (a sub-range
    // created by an earlier lexicographic split).
    if let Some(hi_rest) = end_bound.and_then(|e| e.as_str().strip_prefix(dir_op)) {
        let hi_comp = hi_rest.split('/').next().unwrap_or(hi_rest);
        if cur_comp >= hi_comp {
            return Vec::new();
        }
        let lcp = ascii_lcp_len(cur_comp, hi_comp);
        let lo_byte = cur_comp.as_bytes().get(lcp).copied();
        let hi_byte = hi_comp.as_bytes().get(lcp).copied();

        match (lo_byte, hi_byte) {
            (Some(lo), Some(hi)) if lo.is_ascii() && hi.is_ascii() => {
                if lo + 1 < hi {
                    // Split directly between `lo` and `hi` at position `lcp`.
                    let prefix = &cur_comp[..lcp];
                    for b in (lo + 1)..hi {
                        if b != b'/' && b.is_ascii_graphic() {
                            candidates.push(format!("{dir_op}{prefix}{}", b as char));
                        }
                    }
                } else if lo + 1 == hi {
                    // Adjacent bytes (e.g. '1' and '2'): drill one character deeper
                    // under `cur_comp[..=lcp]`.
                    let prefix = &cur_comp[..=lcp];
                    let next_lo = cur_comp.as_bytes().get(lcp + 1).copied();
                    for b in next_alphabet_bytes(next_lo, cur_comp) {
                        candidates.push(format!("{dir_op}{prefix}{}", b as char));
                    }
                }
            }
            (None, Some(hi)) if hi.is_ascii() => {
                // `cur_comp` is a strict prefix of `hi_comp`.
                for b in b'0'..hi {
                    if b != b'/' && b.is_ascii_alphanumeric() {
                        candidates.push(format!("{dir_op}{cur_comp}{}", b as char));
                    }
                }
            }
            _ => {}
        }
    } else {
        // Unbounded mode: first lexicographic split of `dir_op`.
        // Fan out along position 0 (handles alphabetical words & UUIDs/hex),
        // position 1 (2-char hex/alnum prefixes), and the first few ASCII digit
        // positions (handles `part-000123`, dates `2026-01-05`, numeric IDs).
        let bytes = cur_comp.as_bytes();
        let limit = bytes.len().min(MAX_LEX_PREFIX_LEN);
        let has_upper = bytes.iter().any(|b| b.is_ascii_uppercase());
        let mut digit_positions = 0usize;

        for i in 0..limit {
            let b = bytes[i];
            if !b.is_ascii() {
                break;
            }
            let include_pos = if i == 0 || i == 1 {
                b.is_ascii_alphanumeric()
            } else if b.is_ascii_digit() && digit_positions < 4 {
                digit_positions += 1;
                true
            } else {
                false
            };
            if !include_pos {
                continue;
            }

            let prefix = &cur_comp[..i];
            let mut pos_bytes = Vec::new();
            if b.is_ascii_digit() {
                pos_bytes.extend((b + 1)..=b'9');
                if i <= 1 {
                    if has_upper {
                        pos_bytes.extend(b'A'..=b'F');
                    }
                    pos_bytes.extend(b'a'..=b'f');
                }
            } else if b.is_ascii_lowercase() {
                pos_bytes.extend((b + 1)..=b'z');
            } else if b.is_ascii_uppercase() {
                pos_bytes.extend((b + 1)..=b'Z');
            }

            // Cap per-position fan-out so position 0 letters don't crowd out
            // deeper digit positions when `max_splits` is modest.
            let per_pos_cap = if i == 0 {
                max_splits.min(16)
            } else if b.is_ascii_digit() {
                max_splits.min(10)
            } else {
                max_splits.min(6)
            };
            for nb in downsample_even(&pos_bytes, per_pos_cap) {
                candidates.push(format!("{dir_op}{prefix}{}", nb as char));
            }
        }
    }

    candidates.sort_unstable();
    candidates.dedup();
    candidates.retain(|c| c.as_str() > cursor && end_bound.is_none_or(|e| c.as_str() < e.as_str()));

    if candidates.len() > max_splits {
        downsample_even_strings(candidates, max_splits)
    } else {
        candidates
    }
}

fn ascii_lcp_len(a: &str, b: &str) -> usize {
    a.as_bytes()
        .iter()
        .zip(b.as_bytes())
        .take_while(|(x, y)| x == y && x.is_ascii())
        .count()
}

fn next_alphabet_bytes(next_lo: Option<u8>, context: &str) -> Vec<u8> {
    let has_upper = context.bytes().any(|b| b.is_ascii_uppercase());
    match next_lo {
        Some(b) if b.is_ascii_digit() => {
            let mut out: Vec<u8> = ((b + 1)..=b'9').collect();
            if context.bytes().any(|c| matches!(c, b'a'..=b'f')) {
                out.extend(b'a'..=b'f');
            }
            out
        }
        Some(b) if b.is_ascii_lowercase() => ((b + 1)..=b'z').collect(),
        Some(b) if b.is_ascii_uppercase() => ((b + 1)..=b'Z').collect(),
        Some(b) if b.is_ascii() => ((b + 1)..=b'z')
            .filter(|c| c.is_ascii_alphanumeric())
            .collect(),
        None => {
            let mut out: Vec<u8> = (b'0'..=b'9').collect();
            if has_upper {
                out.extend(b'A'..=b'Z');
            }
            out.extend(b'a'..=b'z');
            out
        }
        _ => Vec::new(),
    }
}

fn downsample_even(items: &[u8], max_len: usize) -> Vec<u8> {
    if items.len() <= max_len || max_len == 0 {
        return items.to_vec();
    }
    (0..max_len)
        .map(|i| items[i * items.len() / max_len])
        .collect()
}

fn downsample_even_strings(items: Vec<String>, max_len: usize) -> Vec<String> {
    let len = items.len();
    if len <= max_len || max_len == 0 {
        return items;
    }
    let mut keep = vec![false; len];
    for i in 0..max_len {
        keep[i * len / max_len] = true;
    }
    items
        .into_iter()
        .zip(keep)
        .filter_map(|(s, k)| k.then_some(s))
        .collect()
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
        let planner = SplitPlanner::new(backend, Arc::from(""), false, true);
        let end = EndBound::Exclusive("a0".to_owned());
        assert!(
            planner
                .list_dir_after("a/", "a/a/", "a/a0", &end)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn lex_splits_cover_numeric_hex_date_and_bounded_ranges() {
        // Prefix + decimal digits: part-000123.parquet
        let end = EndBound::Exclusive("d0".to_owned());
        let splits = compute_lex_splits("d/", "d/part-000123.parquet", Some(&end), 32);
        assert!(!splits.is_empty() && splits.len() <= 32);
        assert!(
            splits
                .iter()
                .any(|s| s.starts_with("d/part-") && s.len() == "d/part-1".len())
        );
        assert!(
            splits
                .iter()
                .any(|s| s.starts_with("d/part-0") && s.len() == "d/part-01".len())
        );
        for w in splits.windows(2) {
            assert!(w[0] < w[1]);
        }
        for s in &splits {
            assert!(!s.strip_prefix("d/").unwrap().contains('/'));
            assert!(s.as_str() > "d/part-000123.parquet");
            assert!(s.as_str() < "d0");
        }

        // Hex / UUID keys
        let hex_splits = compute_lex_splits("d/", "d/0042a9f0", Some(&end), 32);
        assert!(hex_splits.iter().any(|s| s == "d/a"));
        assert!(
            hex_splits
                .iter()
                .any(|s| s.starts_with("d/0") && s.len() == 4)
        );

        // Bounded adjacent bytes: ("d/part-1004", "d/part-2"] drills into "d/part-11".."d/part-19"
        let bounded = EndBound::Inclusive("d/part-2".to_owned());
        let sub = compute_lex_splits("d/", "d/part-1004", Some(&bounded), 16);
        assert!(sub.iter().any(|s| s == "d/part-11"));
        assert!(sub.iter().any(|s| s == "d/part-19"));
        assert!(
            sub.iter()
                .all(|s| s.as_str() > "d/part-1004" && s.as_str() < "d/part-2")
        );

        // Non-ASCII cursor is a safe no-op
        let non_ascii = compute_lex_splits("d/", "d/中文文件.txt", Some(&end), 16);
        assert!(non_ascii.is_empty());
    }
}
