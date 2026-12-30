use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures::TryStreamExt;
use futures::stream::{FuturesUnordered, StreamExt};
use opendal::Operator;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::backend::EntryFilter;
use crate::{Backend, DirCache, DirMetadata, Error, Listing, Result};

mod shard_stream;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timestamp_layer;

use shard_stream::{ShardSpec, ShardStep, ShardStream, entry_info, path_depth, poll_shard};

/// Maximum directory levels below `root` to shallow-list in
/// [`ListingMode::Hybrid`] before switching to `recursive(true)` shard streams.
/// Depth 0 = `root`, depth 1 = top-level prefixes, depth 2 = second-level
/// prefixes, placing recursive shards at depth <= 3.
const HYBRID_MAX_EXPAND_DEPTH: usize = 3;

/// Maximum subdirectories a single parent may have and still be expanded one
/// level deeper during [`ListingMode::Hybrid`] BFS expansion. Wider parents
/// stop expanding immediately and have their children streamed recursively
/// (coalesced into lexicographic `start_after` ranges when supported).
const HYBRID_MAX_EXPAND_CHILDREN_PER_DIR: usize = 2_048;

/// Maximum total shallow `list_dir` calls spent on BFS prefix discovery for
/// one scan in [`ListingMode::Hybrid`].
const HYBRID_MAX_TOTAL_EXPAND_CALLS: usize = 4_096;

/// Minimum raw entries a shard must scan before dynamic tail-splitting will
/// probe it when concurrency slots are idle. Keeps splitting zero-overhead for
/// small/balanced shards while reacting within seconds on multi-million-object
/// tail shards.
const DYNAMIC_SPLIT_MIN_ENTRIES: usize = 4_096;

/// Maximum direct files seen during a single dynamic tail-split probe with
/// zero subdirectories before aborting the probe as a flat leaf directory.
const DYNAMIC_SPLIT_FLAT_LEAF_FILE_LIMIT: usize = 4_096;

/// Maximum single-child levels to drill down in one dynamic tail-split check
/// (e.g. `a/b/c/huge/` where `a`, `b`, `c` have no remaining siblings).
const DYNAMIC_SPLIT_MAX_DRILL_DEPTH: usize = 4;

/// Strategy used by [`ObjectStorageBackend`] when scanning a directory tree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ListingMode {
    /// Two-phase flat listing (default): shallow-lists `root` to discover
    /// top-level prefixes, then streams each prefix concurrently with
    /// `recursive(true)` (`ListObjectsV2` without a delimiter). Minimizes LIST
    /// requests when a bucket has many small nested prefixes.
    #[default]
    Flat,
    /// Parallel hierarchical traversal through the directory worker pool: lists
    /// one `/`-delimited prefix at a time across up to `max_concurrent_lists`
    /// concurrent workers. Avoids single-stream stalls when a few deep
    /// sub-prefixes hold millions of objects.
    Hierarchical,
    /// Bounded shallow BFS prefix expansion followed by concurrent
    /// `recursive(true)` shard streams. Wide frontier parents are coalesced
    /// into contiguous lexicographic `start_after` ranges when supported by
    /// the storage backend, achieving full parallelism without issuing one
    /// LIST request per leaf directory. When concurrency slots go idle while
    /// a few deep or skewed shards are still paging, active tail shards are
    /// dynamically split in-place to keep workers saturated.
    Hybrid,
}

/// Configuration for [`ListingMode::Hybrid`] bounded shallow BFS prefix
/// expansion and shard planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HybridConfig {
    /// Maximum directory levels below `root` to shallow-list before switching
    /// to `recursive(true)` shard streams (values `< 1` are clamped to `1`).
    pub max_expand_depth: usize,
    /// Maximum subdirectories a single parent may have and still be expanded
    /// one level deeper during BFS discovery.
    pub max_expand_children_per_dir: usize,
    /// Maximum total shallow `list_dir` calls spent on BFS prefix discovery
    /// for one scan.
    pub max_total_expand_calls: usize,
    /// Whether wide frontier parents are coalesced into contiguous
    /// lexicographic `start_after` ranges when supported by the backend.
    pub coalesce_ranges: bool,
}

impl Default for HybridConfig {
    fn default() -> Self {
        Self {
            max_expand_depth: HYBRID_MAX_EXPAND_DEPTH,
            max_expand_children_per_dir: HYBRID_MAX_EXPAND_CHILDREN_PER_DIR,
            max_total_expand_calls: HYBRID_MAX_TOTAL_EXPAND_CALLS,
            coalesce_ranges: true,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ShardPlanConfig {
    max_expand_depth: usize,
    max_expand_children_per_dir: usize,
    max_total_expand_calls: usize,
    coalesce_ranges: bool,
    dynamic_tail_split: bool,
    dynamic_split_min_entries: usize,
    #[cfg(test)]
    force_range_coalescing: bool,
    #[cfg(test)]
    force_dynamic_tail_split: bool,
}

impl ShardPlanConfig {
    const FLAT: Self = Self {
        max_expand_depth: 1,
        max_expand_children_per_dir: 0,
        max_total_expand_calls: 1,
        coalesce_ranges: false,
        dynamic_tail_split: false,
        dynamic_split_min_entries: 0,
        #[cfg(test)]
        force_range_coalescing: false,
        #[cfg(test)]
        force_dynamic_tail_split: false,
    };

    fn from_hybrid(config: HybridConfig) -> Self {
        Self {
            max_expand_depth: config.max_expand_depth.max(1),
            max_expand_children_per_dir: config.max_expand_children_per_dir,
            max_total_expand_calls: config.max_total_expand_calls,
            coalesce_ranges: config.coalesce_ranges,
            dynamic_tail_split: true,
            dynamic_split_min_entries: DYNAMIC_SPLIT_MIN_ENTRIES,
            #[cfg(test)]
            force_range_coalescing: false,
            #[cfg(test)]
            force_dynamic_tail_split: false,
        }
    }
}

/// Lists object storage through an OpenDAL [`Operator`], e.g. S3.
///
/// Directories are `/`-delimited prefixes. Paths are URLs under
/// [`root`](Self::root), e.g. `s3://bucket/warehouse/a`.
#[derive(Clone)]
pub struct ObjectStorageBackend {
    operator: Operator,
    /// `{scheme}://{name}{operator root}` without a trailing `/`, e.g.
    /// `s3://bucket`.
    root: String,
    /// Optional predicate deciding whether an entry (by full URL) is included.
    filter: Option<EntryFilter>,
    /// Traversal strategy used by `scan` / `scan_stream`.
    listing_mode: ListingMode,
    /// Expansion and sharding limits used when `listing_mode == ListingMode::Hybrid`.
    hybrid_config: HybridConfig,
    /// Optional maximum directory depth relative to the scan root to track and
    /// emit; deeper objects still roll up into ancestor totals.
    max_depth: Option<usize>,
    /// Optional shared concurrency limiter across multiple backends/buckets.
    concurrency_limiter: Option<Arc<Semaphore>>,
}

impl fmt::Debug for ObjectStorageBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorageBackend")
            .field("root", &self.root)
            .field("has_custom_filter", &self.filter.is_some())
            .field("listing_mode", &self.listing_mode)
            .field("hybrid_config", &self.hybrid_config)
            .field("max_depth", &self.max_depth)
            .field(
                "has_concurrency_limiter",
                &self.concurrency_limiter.is_some(),
            )
            .finish_non_exhaustive()
    }
}

impl ObjectStorageBackend {
    /// Creates a backend listing through `operator`.
    pub fn new(operator: Operator) -> Self {
        let info = operator.info();
        let root = format!(
            "{}://{}{}",
            info.scheme(),
            info.name(),
            info.root().trim_end_matches('/')
        );
        Self {
            operator,
            root,
            filter: None,
            listing_mode: ListingMode::default(),
            hybrid_config: HybridConfig::default(),
            max_depth: None,
            concurrency_limiter: None,
        }
    }

    /// Sets a custom predicate deciding whether an object or prefix should be
    /// included (`true` = include, `false` = skip), receiving the entry's full
    /// URL (e.g. `s3://bucket/warehouse/a/file.parquet`).
    pub fn with_filter(mut self, filter: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(filter));
        self
    }

    /// Sets the [`ListingMode`] used by [`scan`](fn@crate::scan) and
    /// [`scan_stream`](fn@crate::scan_stream).
    ///
    /// Defaults to [`ListingMode::Flat`].
    pub fn with_listing_mode(mut self, mode: ListingMode) -> Self {
        self.listing_mode = mode;
        self
    }

    /// Sets the [`HybridConfig`] used when [`ListingMode::Hybrid`] is active.
    pub fn with_hybrid_config(mut self, config: HybridConfig) -> Self {
        self.hybrid_config = config;
        self
    }

    /// Caps the directory depth relative to the scan root for which individual
    /// [`DirMetadata`] entries are tracked and emitted (`Some(0)` emits only
    /// the root, `Some(1)` adds direct children, etc.). Objects beneath
    /// `max_depth` are still scanned and rolled up into their ancestor totals
    /// without allocating per-directory metadata or sketches for deeper paths.
    pub fn with_max_depth(mut self, max_depth: Option<usize>) -> Self {
        self.max_depth = max_depth;
        self
    }

    /// Shares a global listing-concurrency [`Semaphore`] across one or more
    /// backends so concurrent multi-bucket scans dynamically rebalance a single
    /// request budget instead of statically dividing `max_concurrent_lists`.
    pub fn with_concurrency_limiter(mut self, permits: Arc<Semaphore>) -> Self {
        self.concurrency_limiter = Some(permits);
        self
    }

    /// Returns the configured [`ListingMode`].
    pub fn listing_mode(&self) -> ListingMode {
        self.listing_mode
    }

    /// Returns the configured [`HybridConfig`].
    pub fn hybrid_config(&self) -> HybridConfig {
        self.hybrid_config
    }

    /// Returns the configured maximum emitted directory depth, if any.
    pub fn max_depth(&self) -> Option<usize> {
        self.max_depth
    }

    /// URL of the operator's root, e.g. `s3://bucket`. Directories passed to
    /// [`scan`](fn@crate::scan) must be this or under it.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// Converts a URL under the root into the operator-relative directory
    /// path OpenDAL lists, e.g. `s3://bucket/a` into `a/`, and the root into
    /// `/`.
    fn operator_dir(&self, dir: &str) -> Result<String> {
        match dir.strip_prefix(&self.root) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => {
                Ok(format!("{}/", rest.trim_matches('/')))
            }
            _ => Err(Error::PathOutsideRoot {
                path: dir.to_owned(),
                root: self.root.clone(),
            }),
        }
    }

    async fn list_dir_unthrottled(&self, dir: &str) -> Result<Listing> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self.operator.lister(&operator_dir).await?;
        let mut listing = Listing::default();
        while let Some(entry) = lister.try_next().await? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir || (operator_dir == "/" && entry.path().is_empty()) {
                continue;
            }
            if let Some(filter) = &self.filter {
                let url = format!("{}/{}", self.root, entry.path().trim_end_matches('/'));
                if !filter(&url) {
                    continue;
                }
            }
            if entry.metadata().is_dir() {
                listing.subdirs.push(format!(
                    "{}/{}",
                    self.root,
                    entry.path().trim_end_matches('/')
                ));
            } else if let Some(info) = entry_info(&self.operator, &entry).await? {
                info.add_to(&mut listing.files);
            }
        }
        Ok(listing)
    }

    async fn scan_sharded<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        config: ShardPlanConfig,
        mut on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        let max_conc = max_concurrent_lists.max(1);
        let permits = self
            .concurrency_limiter
            .clone()
            .unwrap_or_else(|| Arc::new(Semaphore::new(max_conc)));
        let root_op_dir = self.operator_dir(root)?;
        let root_prefix = root_op_dir.trim_start_matches('/').to_owned();

        let mut nodes = vec![ExpandedNode {
            rel_path: String::new(),
            operator_dir: root_op_dir,
            parent: None,
            meta: DirMetadata::default(),
            direct_file_count: 0,
            pending_children: 0,
        }];
        let mut frontier_parents: Vec<(usize, Vec<ChildSubdir>)> = Vec::new();
        let mut current_level: Vec<(usize, String)> = vec![(0, root.to_owned())];
        let mut total_expand_calls = 0usize;

        let max_expand_depth = config.max_expand_depth.max(1);
        let max_depth = self.max_depth;

        // Phase 1: Bounded shallow BFS expansion.
        for depth in 0..max_expand_depth {
            if current_level.is_empty() {
                break;
            }
            total_expand_calls += current_level.len();
            let listed = list_level_concurrent(self, &current_level, max_conc, &permits).await?;

            let mut next_level: Vec<(usize, String)> = Vec::new();
            let can_expand_deeper = depth + 1 < max_expand_depth;

            for (node_idx, listing) in listed {
                nodes[node_idx].direct_file_count = listing.files.file_count;
                nodes[node_idx].meta = listing.files;

                let mut subdirs = Vec::with_capacity(listing.subdirs.len());
                for sub_url in listing.subdirs {
                    let op_dir = self.operator_dir(&sub_url)?;
                    let rel = op_dir
                        .strip_prefix(&root_prefix)
                        .unwrap_or(&op_dir)
                        .trim_matches('/')
                        .to_owned();
                    subdirs.push(ChildSubdir {
                        url: sub_url,
                        operator_dir: op_dir,
                        rel_path: rel,
                    });
                }
                subdirs.sort_unstable_by(|a, b| a.operator_dir.cmp(&b.operator_dir));

                if subdirs.is_empty() {
                    finish_node(&mut nodes, node_idx, max_depth, &mut on_dir).await?;
                    continue;
                }

                let expand_this_parent = can_expand_deeper
                    && subdirs.len() <= config.max_expand_children_per_dir
                    && total_expand_calls + next_level.len() + subdirs.len()
                        <= config.max_total_expand_calls;

                if expand_this_parent {
                    nodes[node_idx].pending_children = subdirs.len();
                    for sub in subdirs {
                        let child_idx = nodes.len();
                        nodes.push(ExpandedNode {
                            rel_path: sub.rel_path,
                            operator_dir: sub.operator_dir,
                            parent: Some(node_idx),
                            meta: DirMetadata::default(),
                            direct_file_count: 0,
                            pending_children: 0,
                        });
                        next_level.push((child_idx, sub.url));
                    }
                } else {
                    frontier_parents.push((node_idx, subdirs));
                }
            }

            current_level = next_level;
        }

        let native_start_after = self.operator.info().capability().list_with_start_after;
        #[cfg(test)]
        let allow_range_coalescing =
            config.coalesce_ranges && (native_start_after || config.force_range_coalescing);
        #[cfg(not(test))]
        let allow_range_coalescing = config.coalesce_ranges && native_start_after;

        #[cfg(test)]
        let allow_dynamic_split =
            config.dynamic_tail_split && (native_start_after || config.force_dynamic_tail_split);
        #[cfg(not(test))]
        let allow_dynamic_split = config.dynamic_tail_split && native_start_after;

        let split_check_entries = if allow_dynamic_split {
            config.dynamic_split_min_entries
        } else {
            0
        };

        let desired_shards = max_conc.saturating_mul(4).clamp(64, 4_096);
        let mut pending_shards = plan_shards(
            &mut nodes,
            frontier_parents,
            desired_shards,
            allow_range_coalescing,
            native_start_after,
        );

        // Phase 2: Stream recursive shards concurrently under the semaphore.
        let mut in_flight = FuturesUnordered::new();

        loop {
            while in_flight.len() < max_conc && !pending_shards.is_empty() {
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    break;
                };
                if let Some(spec) = pending_shards.pop_front() {
                    let shard = ShardStream::new(
                        self.operator.clone(),
                        self.root.clone(),
                        root_prefix.clone(),
                        spec,
                        self.filter.clone(),
                        max_depth,
                        split_check_entries,
                    );
                    in_flight.push(poll_shard(shard, permit));
                }
            }

            if in_flight.is_empty() && pending_shards.is_empty() {
                break;
            }

            tokio::select! {
                biased;
                Some(res) = in_flight.next(), if !in_flight.is_empty() => {
                    let (mut shard, permit, step) = res?;
                    match step {
                        ShardStep::Dir(key, meta) => {
                            on_dir(key, meta).await?;
                            if allow_dynamic_split
                                && pending_shards.is_empty()
                                && in_flight.len() + 1 < max_conc
                                && permits.available_permits() > 0
                                && shard.ready.is_empty()
                                && shard.entries_since_split >= config.dynamic_split_min_entries
                            {
                                let idle_slots = max_conc.saturating_sub(in_flight.len() + 1);
                                self.try_split_shard(
                                    &mut shard,
                                    &mut nodes,
                                    &mut pending_shards,
                                    &root_prefix,
                                    idle_slots,
                                    allow_range_coalescing,
                                    native_start_after,
                                )
                                .await?;
                            }
                            in_flight.push(poll_shard(shard, permit));
                        }
                        ShardStep::SplitCheck => {
                            if allow_dynamic_split
                                && pending_shards.is_empty()
                                && in_flight.len() + 1 < max_conc
                                && permits.available_permits() > 0
                                && shard.ready.is_empty()
                                && shard.entries_since_split >= config.dynamic_split_min_entries
                            {
                                let idle_slots = max_conc.saturating_sub(in_flight.len() + 1);
                                self.try_split_shard(
                                    &mut shard,
                                    &mut nodes,
                                    &mut pending_shards,
                                    &root_prefix,
                                    idle_slots,
                                    allow_range_coalescing,
                                    native_start_after,
                                )
                                .await?;
                            } else {
                                shard.entries_since_split = 0;
                            }
                            in_flight.push(poll_shard(shard, permit));
                        }
                        ShardStep::Done => {
                            let parent_idx = shard.parent_idx;
                            let shard_total = shard.shard_total;
                            drop(permit);
                            nodes[parent_idx].meta += shard_total;
                            nodes[parent_idx].pending_children -= 1;
                            if nodes[parent_idx].pending_children == 0 {
                                finish_node(&mut nodes, parent_idx, max_depth, &mut on_dir).await?;
                            }
                        }
                    }
                }
                permit_res = permits.clone().acquire_owned(),
                    if in_flight.len() < max_conc && !pending_shards.is_empty() =>
                {
                    let permit = permit_res.expect("concurrency semaphore closed unexpectedly");
                    if let Some(spec) = pending_shards.pop_front() {
                        let shard = ShardStream::new(
                            self.operator.clone(),
                            self.root.clone(),
                            root_prefix.clone(),
                            spec,
                            self.filter.clone(),
                            max_depth,
                            split_check_entries,
                        );
                        in_flight.push(poll_shard(shard, permit));
                    }
                }
            }
        }

        Ok(nodes[0].meta.clone())
    }

    /// Shallow-lists direct children of `dir_op` strictly at or after
    /// `min_inclusive` (using `start_after(start_after_hint)` when supported by
    /// the backend) and strictly before `end_exclusive`.
    ///
    /// Returns `ProbeOutcome::FlatLeaf` without consuming the whole directory if
    /// more than [`DYNAMIC_SPLIT_FLAT_LEAF_FILE_LIMIT`] direct files are seen
    /// with zero subdirectories, avoiding wasted probes on flat leaf dirs.
    async fn list_dir_after(
        &self,
        dir_op: &str,
        start_after_hint: &str,
        min_inclusive: &str,
        end_exclusive: &str,
        root_prefix: &str,
        use_server_start_after: bool,
    ) -> Result<ProbeOutcome> {
        let mut req = self.operator.lister_with(dir_op).recursive(false);
        if use_server_start_after {
            req = req.start_after(start_after_hint);
        }
        let mut lister = req.await?;

        let mut files = DirMetadata::default();
        let mut subdirs = Vec::new();
        let mut direct_files: usize = 0;

        while let Some(entry) = lister.try_next().await? {
            let path = entry.path();
            if path >= end_exclusive {
                break;
            }
            if path == dir_op || path < min_inclusive {
                continue;
            }

            if let Some(filter) = &self.filter {
                let url = format!("{}/{}", self.root, path.trim_end_matches('/'));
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
                    let url = format!("{}/{}", self.root, op_dir.trim_end_matches('/'));
                    subdirs.push(ChildSubdir {
                        url,
                        operator_dir: op_dir,
                        rel_path,
                    });
                }
            } else {
                direct_files += 1;
                if subdirs.is_empty() && direct_files > DYNAMIC_SPLIT_FLAT_LEAF_FILE_LIMIT {
                    return Ok(ProbeOutcome::FlatLeaf);
                }
                if let Some(info) = entry_info(&self.operator, &entry).await? {
                    info.add_to(&mut files);
                }
            }
        }

        subdirs.sort_by(|a, b| a.operator_dir.cmp(&b.operator_dir));
        Ok(ProbeOutcome::Listed { files, subdirs })
    }

    /// Attempts to dynamically split an active tail `shard` when other worker
    /// slots are idle by promoting its shallowest active directory into an
    /// `ExpandedNode`, shallow-probing remaining siblings after the shard's
    /// current child cursor, and spawning new shards for idle workers.
    ///
    /// Drills up to [`DYNAMIC_SPLIT_MAX_DRILL_DEPTH`] levels through
    /// single-child chains so a deep bottleneck like `a/b/c/huge/` splits in
    /// one trigger without waiting for another `dynamic_split_min_entries`.
    #[allow(clippy::too_many_arguments)]
    async fn try_split_shard(
        &self,
        shard: &mut ShardStream,
        nodes: &mut Vec<ExpandedNode>,
        pending_shards: &mut VecDeque<ShardSpec>,
        root_prefix: &str,
        idle_slots: usize,
        allow_range_coalescing: bool,
        native_start_after: bool,
    ) -> Result<()> {
        shard.entries_since_split = 0;

        for _ in 0..DYNAMIC_SPLIT_MAX_DRILL_DEPTH {
            // Identify the candidate directory `d_rel` (`d_op`) to promote and
            // its active child prefix `c_op` that `shard` is currently inside.
            let (from_stack, d_rel, d_op, c_op) = if let Some((front_rel, _)) = shard.stack.first()
            {
                let d_rel = front_rel.clone();
                let d_op = operator_dir_for_rel(root_prefix, &d_rel);
                let c_op = if let Some((child_rel, _)) = shard.stack.get(1) {
                    operator_dir_for_rel(root_prefix, child_rel)
                } else {
                    let Some(last) = shard.last_entry_path.as_deref() else {
                        break;
                    };
                    let Some(seg) = next_child_component(&d_op, last) else {
                        break;
                    };
                    format!("{d_op}{seg}/")
                };
                (true, d_rel, d_op, c_op)
            } else {
                // `shard.stack` is empty (clamped by `max_depth`): derive both
                // `d_op` (direct child of `shard.parent_rel`) and `c_op`
                // (direct child of `d_op`) from `last_entry_path`.
                let Some(last) = shard.last_entry_path.as_deref() else {
                    break;
                };
                let parent_op = &nodes[shard.parent_idx].operator_dir;
                let parent_prefix = if parent_op == "/" {
                    ""
                } else {
                    parent_op.as_str()
                };
                let Some(d_seg) = next_child_component(parent_prefix, last) else {
                    break;
                };
                let d_op = format!("{parent_prefix}{d_seg}/");
                let Some(c_seg) = next_child_component(&d_op, last) else {
                    break;
                };
                let c_op = format!("{d_op}{c_seg}/");
                let d_rel = if shard.parent_rel.is_empty() {
                    d_seg.to_owned()
                } else {
                    format!("{}/{d_seg}", shard.parent_rel)
                };
                (false, d_rel, d_op, c_op)
            };

            if shard.probed_dir_op.as_deref() == Some(d_op.as_str()) {
                break;
            }

            let d_end = replace_trailing_slash_with_zero(&d_op);
            let c_end = replace_trailing_slash_with_zero(&c_op);
            let eff_d_end = min_bound(&d_end, shard.end_exclusive.as_deref());
            let eff_c_end = min_bound(&c_end, shard.end_exclusive.as_deref());

            // Use `c_op` (ends with `'/'`) as `start_after` so a direct file
            // literally named `c_end` (ends with `'0'`) is NOT skipped, while
            // filtering `>= c_end` skips `c_op` and everything inside `c_op`.
            let ProbeOutcome::Listed { files, subdirs } = self
                .list_dir_after(
                    &d_op,
                    &c_op,
                    &c_end,
                    &eff_d_end,
                    root_prefix,
                    native_start_after,
                )
                .await?
            else {
                shard.probed_dir_op = Some(d_op);
                break;
            };

            let old_parent_idx = shard.parent_idx;
            let old_parent_rel = shard.parent_rel.clone();
            let old_end_exclusive = shard.end_exclusive.clone();

            let has_sibling_tail = shard.list_prefix != d_op
                && old_end_exclusive
                    .as_deref()
                    .is_none_or(|e| d_end.as_str() < e);

            // Promote `d_rel` into a new `ExpandedNode` under `old_parent_idx`.
            let (completed_top, mut node_meta) = if from_stack {
                let (completed, _rel, front_meta) = shard.promote_stack_front();
                (completed, front_meta)
            } else {
                let completed = std::mem::take(&mut shard.completed_top_meta);
                shard.shard_total = DirMetadata::default();
                (completed, DirMetadata::default())
            };
            nodes[old_parent_idx].meta += completed_top;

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

            let spawned = plan_split_child_shards(
                &nodes[node_d_idx],
                node_d_idx,
                subdirs,
                &c_end,
                &eff_d_end,
                old_end_exclusive.as_deref(),
                idle_slots.saturating_mul(2).max(2),
                allow_range_coalescing,
                native_start_after,
                pending_shards,
            );
            nodes[node_d_idx].pending_children += spawned;

            if !pending_shards.is_empty() {
                break;
            }
        }

        Ok(())
    }
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let _permit = match &self.concurrency_limiter {
            Some(sem) => Some(
                sem.clone()
                    .acquire_owned()
                    .await
                    .expect("concurrency semaphore closed unexpectedly"),
            ),
            None => None,
        };
        self.list_dir_unthrottled(dir).await
    }

    /// Streams directory metadata according to [`listing_mode`](Self::listing_mode):
    /// - [`ListingMode::Flat`] (default): shallow non-recursive listing of
    ///   `root` to discover top-level shards, then concurrent `recursive(true)`
    ///   `ListObjectsV2` streams emitting directories bottom-up with an O(depth)
    ///   prefix stack per active shard.
    /// - [`ListingMode::Hierarchical`]: parallel `/`-delimited directory
    ///   traversal via [`walk_tree_stream`](crate::scan::walk_tree_stream)
    ///   across up to `max_concurrent_lists` concurrent workers.
    /// - [`ListingMode::Hybrid`]: bounded shallow BFS expansion followed by
    ///   concurrent `recursive(true)` shard streams with lexicographic
    ///   `start_after` range coalescing on wide frontier parents.
    async fn scan_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        cache: Option<&dyn DirCache>,
        on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        match self.listing_mode {
            ListingMode::Flat => {
                self.scan_sharded(root, max_concurrent_lists, ShardPlanConfig::FLAT, on_dir)
                    .await
            }
            ListingMode::Hierarchical => {
                let max_depth = self.max_depth;
                let mut on_dir = on_dir;
                crate::scan::walk_tree_stream(
                    self,
                    root,
                    max_concurrent_lists,
                    cache,
                    |key, meta| {
                        let emit = max_depth.is_none_or(|d| path_depth(&key) <= d);
                        let fut = emit.then(|| on_dir(key, meta));
                        async move {
                            if let Some(fut) = fut {
                                fut.await?;
                            }
                            Ok(())
                        }
                    },
                )
                .await
            }
            ListingMode::Hybrid => {
                self.scan_sharded(
                    root,
                    max_concurrent_lists,
                    ShardPlanConfig::from_hybrid(self.hybrid_config),
                    on_dir,
                )
                .await
            }
        }
    }
}

struct ExpandedNode {
    rel_path: String,
    operator_dir: String,
    parent: Option<usize>,
    meta: DirMetadata,
    direct_file_count: u64,
    pending_children: usize,
}

struct ChildSubdir {
    url: String,
    operator_dir: String,
    rel_path: String,
}

async fn list_one_with_permit(
    backend: &ObjectStorageBackend,
    node_idx: usize,
    url: String,
    permit: OwnedSemaphorePermit,
) -> Result<(usize, Listing)> {
    let res = backend.list_dir_unthrottled(&url).await;
    drop(permit);
    res.map(|listing| (node_idx, listing))
}

async fn list_level_concurrent(
    backend: &ObjectStorageBackend,
    level: &[(usize, String)],
    max_conc: usize,
    permits: &Arc<Semaphore>,
) -> Result<Vec<(usize, Listing)>> {
    let mut pending = level.iter().cloned().collect::<VecDeque<_>>();
    let mut in_flight = FuturesUnordered::new();
    let mut results = Vec::with_capacity(level.len());

    loop {
        while in_flight.len() < max_conc && !pending.is_empty() {
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                break;
            };
            if let Some((node_idx, url)) = pending.pop_front() {
                in_flight.push(list_one_with_permit(backend, node_idx, url, permit));
            }
        }

        if in_flight.is_empty() && pending.is_empty() {
            break;
        }

        tokio::select! {
            biased;
            Some(res) = in_flight.next(), if !in_flight.is_empty() => {
                results.push(res?);
            }
            permit_res = permits.clone().acquire_owned(),
                if in_flight.len() < max_conc && !pending.is_empty() =>
            {
                let permit = permit_res.expect("concurrency semaphore closed unexpectedly");
                if let Some((node_idx, url)) = pending.pop_front() {
                    in_flight.push(list_one_with_permit(backend, node_idx, url, permit));
                }
            }
        }
    }

    Ok(results)
}

async fn finish_node<F, Fut>(
    nodes: &mut [ExpandedNode],
    mut idx: usize,
    max_depth: Option<usize>,
    on_dir: &mut F,
) -> Result<()>
where
    F: FnMut(String, DirMetadata) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    loop {
        let rel_path = std::mem::take(&mut nodes[idx].rel_path);
        if max_depth.is_none_or(|d| path_depth(&rel_path) <= d) {
            let meta = nodes[idx].meta.clone();
            on_dir(rel_path, meta).await?;
        }
        let Some(parent) = nodes[idx].parent else {
            break;
        };
        let child_meta = std::mem::take(&mut nodes[idx].meta);
        nodes[parent].meta += child_meta;
        nodes[parent].pending_children -= 1;
        if nodes[parent].pending_children > 0 {
            break;
        }
        idx = parent;
    }
    Ok(())
}

/// Replaces the trailing `'/'` (ASCII `0x2F`) of a directory prefix with `'0'`
/// (ASCII `0x30`), producing an exact exclusive upper bound for all keys inside
/// that directory that strictly precedes every lexicographically greater sibling
/// directory prefix.
fn replace_trailing_slash_with_zero(prefix: &str) -> String {
    let stem = prefix.strip_suffix('/').unwrap_or(prefix);
    let mut out = String::with_capacity(stem.len() + 1);
    out.push_str(stem);
    out.push('0');
    out
}

fn plan_shards(
    nodes: &mut [ExpandedNode],
    frontier_parents: Vec<(usize, Vec<ChildSubdir>)>,
    desired_shards: usize,
    allow_range_coalescing: bool,
    use_server_start_after: bool,
) -> VecDeque<ShardSpec> {
    let total_subdirs: usize = frontier_parents.iter().map(|(_, subs)| subs.len()).sum();
    let should_coalesce = allow_range_coalescing && total_subdirs > desired_shards;
    let mut shards = VecDeque::new();

    for (parent_idx, subdirs) in frontier_parents {
        let count = subdirs.len();
        let parent_rel = nodes[parent_idx].rel_path.clone();
        let parent_op_dir = nodes[parent_idx].operator_dir.clone();
        let parent_direct_files = nodes[parent_idx].direct_file_count;

        let target_ranges = if should_coalesce {
            let scaled = (count as u128)
                .saturating_mul(desired_shards as u128)
                .div_ceil(total_subdirs as u128);
            usize::try_from(scaled).unwrap_or(count).clamp(1, count)
        } else {
            count
        };

        let coalesce_parent = should_coalesce
            && target_ranges < count
            && parent_direct_files <= (count as u64).saturating_mul(4);

        if coalesce_parent {
            nodes[parent_idx].pending_children = target_ranges;
            for r in 0..target_ranges {
                let lo = r * count / target_ranges;
                let hi = (r + 1) * count / target_ranges;
                let start_after = (lo > 0)
                    .then(|| replace_trailing_slash_with_zero(&subdirs[lo - 1].operator_dir));
                let end_exclusive = (hi < count)
                    .then(|| replace_trailing_slash_with_zero(&subdirs[hi - 1].operator_dir));
                shards.push_back(ShardSpec {
                    parent_idx,
                    parent_rel: parent_rel.clone(),
                    list_prefix: parent_op_dir.clone(),
                    start_after,
                    use_server_start_after,
                    end_exclusive,
                    initial_dir_rel: None,
                });
            }
        } else {
            nodes[parent_idx].pending_children = count;
            for sub in subdirs {
                shards.push_back(ShardSpec {
                    parent_idx,
                    parent_rel: parent_rel.clone(),
                    list_prefix: sub.operator_dir,
                    start_after: None,
                    use_server_start_after: false,
                    end_exclusive: None,
                    initial_dir_rel: Some(sub.rel_path),
                });
            }
        }
    }

    shards
}

enum ProbeOutcome {
    Listed {
        files: DirMetadata,
        subdirs: Vec<ChildSubdir>,
    },
    FlatLeaf,
}

fn operator_dir_for_rel(root_prefix: &str, rel: &str) -> String {
    format!("{root_prefix}{rel}/")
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

/// Plans shards for `subdirs` discovered during a dynamic tail-split of
/// `parent_node`, returning the number of shards appended to `pending_shards`.
#[allow(clippy::too_many_arguments)]
fn plan_split_child_shards(
    parent_node: &ExpandedNode,
    parent_idx: usize,
    subdirs: Vec<ChildSubdir>,
    c_end: &str,
    eff_d_end: &str,
    old_end_exclusive: Option<&str>,
    target_ranges: usize,
    allow_range_coalescing: bool,
    use_server_start_after: bool,
    pending_shards: &mut VecDeque<ShardSpec>,
) -> usize {
    let count = subdirs.len();
    if count == 0 {
        return 0;
    }

    let coalesce = allow_range_coalescing
        && target_ranges < count
        && parent_node.direct_file_count <= (count as u64).saturating_mul(4);

    if coalesce {
        let ranges = target_ranges.max(1);
        for r in 0..ranges {
            let lo = r * count / ranges;
            let hi = (r + 1) * count / ranges;
            let start_after = if lo == 0 {
                c_end.to_owned()
            } else {
                replace_trailing_slash_with_zero(&subdirs[lo - 1].operator_dir)
            };
            let end_exclusive = if hi < count {
                replace_trailing_slash_with_zero(&subdirs[hi - 1].operator_dir)
            } else {
                eff_d_end.to_owned()
            };
            pending_shards.push_back(ShardSpec {
                parent_idx,
                parent_rel: parent_node.rel_path.clone(),
                list_prefix: parent_node.operator_dir.clone(),
                start_after: Some(start_after),
                use_server_start_after,
                end_exclusive: Some(end_exclusive),
                initial_dir_rel: None,
            });
        }
        ranges
    } else {
        for sub in subdirs {
            let sub_end = replace_trailing_slash_with_zero(&sub.operator_dir);
            let end_exclusive = old_end_exclusive
                .filter(|e| *e < sub_end.as_str())
                .map(str::to_owned);
            pending_shards.push_back(ShardSpec {
                parent_idx,
                parent_rel: parent_node.rel_path.clone(),
                list_prefix: sub.operator_dir,
                start_after: None,
                use_server_start_after: false,
                end_exclusive,
                initial_dir_rel: Some(sub.rel_path),
            });
        }
        count
    }
}
