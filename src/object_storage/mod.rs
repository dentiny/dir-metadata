use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures::TryStreamExt;
use opendal::Operator;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};

use crate::backend::EntryFilter;
use crate::{Backend, DirCache, DirMetadata, Error, Listing, Result};

mod lex_split;
mod shard_split;
mod shard_stream;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timestamp_layer;

use shard_split::{MAX_PROBE_ENTRIES, ShardSplitter};
use shard_stream::{
    EndBound, EntryInfo, ShardBatchOutcome, ShardSpec, ShardStream, entry_info, passes_filter,
    path_depth, poll_shard,
};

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

/// Check for idle workers after this many raw entries, at the next valid cursor.
const DYNAMIC_SPLIT_MIN_ENTRIES: usize = 4_096;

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
    /// Bounded shallow BFS prefix seed followed by concurrent `recursive(true)`
    /// shard streams with unified demand-driven directory splitting. Wide
    /// frontier parents are coalesced into contiguous lexicographic `start_after`
    /// ranges when supported by the storage backend, achieving full parallelism
    /// without issuing one LIST request per leaf directory. Directories that
    /// exceed the shallow-probe entry budget during seeding or have many direct
    /// files are handed straight to the recursive worker pool and split on demand
    /// (by `/` sub-prefixes or lexicographic key ranges) whenever worker slots
    /// go idle.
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
    #[cfg(test)]
    max_probe_entries_override: Option<usize>,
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
        #[cfg(test)]
        max_probe_entries_override: None,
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
            #[cfg(test)]
            max_probe_entries_override: None,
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
        self.list_dir_bounded(dir, None)
            .await
            .map(|opt| opt.expect("unbounded list_dir always returns Some"))
    }

    async fn list_dir_bounded(
        &self,
        dir: &str,
        max_entries: Option<usize>,
    ) -> Result<Option<Listing>> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self.operator.lister(&operator_dir).await?;
        let mut listing = Listing::default();
        let mut remaining = max_entries;
        while let Some(entry) = lister.try_next().await? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir || (operator_dir == "/" && entry.path().is_empty()) {
                continue;
            }
            if let Some(rem) = &mut remaining {
                if *rem == 0 {
                    return Ok(None);
                }
                *rem -= 1;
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
        Ok(Some(listing))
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

        #[cfg(test)]
        let max_probe_entries = config
            .max_probe_entries_override
            .unwrap_or(MAX_PROBE_ENTRIES);
        #[cfg(not(test))]
        let max_probe_entries = MAX_PROBE_ENTRIES;

        let phase1_entry_limit = allow_dynamic_split.then_some(max_probe_entries);

        let mut nodes = vec![ExpandedNode {
            rel_path: String::new(),
            operator_dir: root_op_dir,
            parent: None,
            meta: DirMetadata::default(),
            direct_file_count: 0,
            pending_children: 0,
        }];
        let mut frontier_parents: Vec<(usize, Vec<ChildSubdir>)> = Vec::new();
        let mut overflow_shards: VecDeque<ShardSpec> = VecDeque::new();
        let mut current_level: Vec<(usize, String)> = vec![(0, root.to_owned())];
        let mut total_expand_calls = 0usize;

        let max_expand_depth = config.max_expand_depth.max(1);
        let max_depth = self.max_depth;

        // Phase 1: Bounded shallow BFS seed. Directories exceeding the entry
        // budget are handed straight to Phase 2 so the demand-driven splitter
        // can parallelize them across all workers instead of stalling BFS.
        for depth in 0..max_expand_depth {
            if current_level.is_empty() {
                break;
            }
            total_expand_calls += current_level.len();
            let listed =
                list_level_concurrent(self, &current_level, max_conc, &permits, phase1_entry_limit)
                    .await?;

            let mut next_level: Vec<(usize, String)> = Vec::new();
            let can_expand_deeper = depth + 1 < max_expand_depth;

            for (node_idx, maybe_listing) in listed {
                let Some(listing) = maybe_listing else {
                    nodes[node_idx].pending_children = 1;
                    overflow_shards.push_back(ShardSpec {
                        parent_idx: node_idx,
                        parent_rel: nodes[node_idx].rel_path.clone(),
                        list_prefix: nodes[node_idx].operator_dir.clone(),
                        start_after: None,
                        use_server_start_after: false,
                        end_bound: None,
                        initial_dir_rel: None,
                        include_parent_files: true,
                    });
                    continue;
                };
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

        let split_check_entries = if allow_dynamic_split {
            config.dynamic_split_min_entries
        } else {
            0
        };

        let desired_shards = max_conc.saturating_mul(4).clamp(64, 4_096);
        let mut pending_shards = overflow_shards;
        pending_shards.append(&mut plan_shards(
            &mut nodes,
            frontier_parents,
            desired_shards,
            allow_range_coalescing,
            native_start_after,
        ));

        // Phase 2: Stream recursive shards across Tokio worker threads under
        // the semaphore so XML deserialization and metadata aggregation scale
        // across all CPU cores instead of serializing on a single task.
        let mut in_flight = JoinSet::new();

        // A probe borrows its shard's slot and permit. Keep polling other
        // scans while the probe waits for storage, even with a shared limiter.
        let mut splitter = ShardSplitter::new(
            self.clone(),
            Arc::from(root_prefix.as_str()),
            native_start_after,
            allow_range_coalescing,
        );
        splitter.max_probe_entries = max_probe_entries;
        let mut probes = JoinSet::new();

        loop {
            while in_flight.len() + probes.len() < max_conc && !pending_shards.is_empty() {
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
                    in_flight.spawn(poll_shard(shard, permit));
                }
            }

            let active = in_flight.len() + probes.len();
            let idle = max_conc - active;
            if active == 0 && pending_shards.is_empty() {
                break;
            }

            tokio::select! {
                Some(result) = probes.join_next(), if !probes.is_empty() => {
                    let (mut shard, permit, plans) = result.map_err(join_error)??;
                    splitter.apply(plans, &mut shard, &mut nodes, &mut pending_shards, idle);
                    in_flight.spawn(poll_shard(shard, permit));
                }
                Some(res) = in_flight.join_next(), if !in_flight.is_empty() => {
                    let (shard, permit, batch) = res.map_err(join_error)??;
                    for (key, meta) in batch.dirs {
                        on_dir(key, meta).await?;
                    }
                    match batch.outcome {
                        ShardBatchOutcome::More => {}
                        ShardBatchOutcome::SplitCheck(entry) => {
                            // One free slot should not trigger a probe on every busy shard.
                            let free_slots = idle.min(permits.available_permits());
                            if pending_shards.is_empty() && probes.len() < free_slots {
                                let target_splits = free_slots.clamp(2, 64);
                                probes.spawn(splitter.clone().probe(
                                    shard,
                                    permit,
                                    entry,
                                    target_splits,
                                ));
                                continue;
                            }
                        }
                        ShardBatchOutcome::Done => {
                            let parent_idx = shard.parent_idx;
                            drop(permit);
                            nodes[parent_idx].meta += shard.completed_top_meta;
                            nodes[parent_idx].pending_children -= 1;
                            if nodes[parent_idx].pending_children == 0 {
                                finish_node(&mut nodes, parent_idx, max_depth, &mut on_dir).await?;
                            }
                            continue;
                        }
                    }
                    in_flight.spawn(poll_shard(shard, permit));
                }
                permit_res = permits.clone().acquire_owned(),
                    if idle > 0 && !pending_shards.is_empty() =>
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
                        in_flight.spawn(poll_shard(shard, permit));
                    }
                }
            }
        }

        Ok(nodes[0].meta.clone())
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

fn join_error(err: JoinError) -> Error {
    if err.is_panic() {
        std::panic::resume_unwind(err.into_panic());
    }
    Error::Io {
        path: std::path::PathBuf::new(),
        source: std::io::Error::other(err),
    }
}

async fn list_one_with_permit(
    backend: ObjectStorageBackend,
    node_idx: usize,
    url: String,
    permit: OwnedSemaphorePermit,
    max_entries: Option<usize>,
) -> Result<(usize, Option<Listing>)> {
    let res = backend.list_dir_bounded(&url, max_entries).await;
    drop(permit);
    res.map(|listing| (node_idx, listing))
}

async fn list_level_concurrent(
    backend: &ObjectStorageBackend,
    level: &[(usize, String)],
    max_conc: usize,
    permits: &Arc<Semaphore>,
    max_entries: Option<usize>,
) -> Result<Vec<(usize, Option<Listing>)>> {
    let mut pending = level.iter().cloned().collect::<VecDeque<_>>();
    let mut in_flight = JoinSet::new();
    let mut results = Vec::with_capacity(level.len());

    loop {
        while in_flight.len() < max_conc && !pending.is_empty() {
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                break;
            };
            if let Some((node_idx, url)) = pending.pop_front() {
                in_flight.spawn(list_one_with_permit(
                    backend.clone(),
                    node_idx,
                    url,
                    permit,
                    max_entries,
                ));
            }
        }

        if in_flight.is_empty() && pending.is_empty() {
            break;
        }

        tokio::select! {
            biased;
            Some(res) = in_flight.join_next(), if !in_flight.is_empty() => {
                results.push(res.map_err(join_error)??);
            }
            permit_res = permits.clone().acquire_owned(),
                if in_flight.len() < max_conc && !pending.is_empty() =>
            {
                let permit = permit_res.expect("concurrency semaphore closed unexpectedly");
                if let Some((node_idx, url)) = pending.pop_front() {
                    in_flight.spawn(list_one_with_permit(
                        backend.clone(),
                        node_idx,
                        url,
                        permit,
                        max_entries,
                    ));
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
            nodes[parent_idx].pending_children += target_ranges;
            for r in 0..target_ranges {
                let lo = r * count / target_ranges;
                let hi = (r + 1) * count / target_ranges;
                let start_after = (lo > 0)
                    .then(|| replace_trailing_slash_with_zero(&subdirs[lo - 1].operator_dir));
                let end_bound = (hi < count).then(|| {
                    EndBound::Exclusive(replace_trailing_slash_with_zero(
                        &subdirs[hi - 1].operator_dir,
                    ))
                });
                shards.push_back(ShardSpec {
                    parent_idx,
                    parent_rel: parent_rel.clone(),
                    list_prefix: parent_op_dir.clone(),
                    start_after,
                    use_server_start_after,
                    end_bound,
                    initial_dir_rel: None,
                    include_parent_files: false,
                });
            }
        } else {
            nodes[parent_idx].pending_children += count;
            for sub in subdirs {
                shards.push_back(ShardSpec {
                    parent_idx,
                    parent_rel: parent_rel.clone(),
                    list_prefix: sub.operator_dir,
                    start_after: None,
                    use_server_start_after: false,
                    end_bound: None,
                    initial_dir_rel: Some(sub.rel_path),
                    include_parent_files: false,
                });
            }
        }
    }

    shards
}
