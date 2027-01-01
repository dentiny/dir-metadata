use std::collections::VecDeque;
use std::time::SystemTime;

use futures::TryStreamExt;
use opendal::{Entry, Lister, Operator};
use tokio::sync::OwnedSemaphorePermit;

use crate::backend::EntryFilter;
use crate::{DirMetadata, Result};

pub(super) fn passes_filter(filter: &EntryFilter, url: &str, base_len: usize) -> bool {
    let rel = &url[base_len..];
    for (idx, _) in rel.match_indices('/') {
        if idx > 0 && !filter(&url[..base_len + idx]) {
            return false;
        }
    }
    filter(url)
}

#[derive(Clone, Copy)]
pub(super) struct EntryInfo {
    pub(super) size: u64,
    pub(super) last_modified: Option<SystemTime>,
}

impl EntryInfo {
    pub(super) fn add_to(self, meta: &mut DirMetadata) {
        meta.add_file_with_times(self.size, self.last_modified, self.last_modified);
    }
}

/// Services like S3 report size and last-modified time when listing;
/// others only report them on stat. Returns `Ok(None)` if the object
/// disappeared between listing and `stat`.
pub(super) async fn entry_info(operator: &Operator, entry: &Entry) -> Result<Option<EntryInfo>> {
    let owned;
    let meta = if entry.metadata().is_file() {
        entry.metadata()
    } else {
        match operator.stat(entry.path()).await {
            Ok(meta) => {
                owned = meta;
                &owned
            }
            Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        }
    };
    Ok(Some(EntryInfo {
        size: meta.content_length(),
        last_modified: meta.last_modified().map(SystemTime::from),
    }))
}

/// Returns whether `dir_path` is equal to or nested under `prefix`.
fn is_under_prefix(dir_path: &str, prefix: &str) -> bool {
    dir_path == prefix
        || dir_path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Returns whether `dir_path` is strictly nested below `parent_rel`.
fn is_strict_descendant(dir_path: &str, parent_rel: &str) -> bool {
    if parent_rel.is_empty() {
        !dir_path.is_empty()
    } else {
        dir_path
            .strip_prefix(parent_rel)
            .is_some_and(|rest| rest.starts_with('/'))
    }
}

/// Iterates strict ancestor prefixes of `dir_path` beneath `parent_rel`,
/// e.g. for `parent_rel = "a"` and `dir_path = "a/b/c"`, yields `"a/b"`, `"a/b/c"`.
fn ancestor_prefixes_below<'a>(
    dir_path: &'a str,
    parent_rel: &str,
) -> impl Iterator<Item = &'a str> {
    let start = if parent_rel.is_empty() {
        0
    } else {
        parent_rel.len() + 1
    };
    dir_path[start..]
        .match_indices('/')
        .map(move |(idx, _)| &dir_path[..start + idx])
        .chain(std::iter::once(dir_path))
}

/// Depth of a relative directory path beneath `root`: `""` is depth 0,
/// `"a"` is depth 1, `"a/b"` is depth 2, etc.
pub(super) fn path_depth(path: &str) -> usize {
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        0
    } else {
        trimmed.bytes().filter(|&b| b == b'/').count() + 1
    }
}

/// Truncates `path` to at most `max_depth` segments beneath `root`.
/// `max_depth = Some(0)` returns `""`; `None` returns `path` unchanged.
pub(super) fn clamp_path_depth(path: &str, max_depth: Option<usize>) -> &str {
    let Some(limit) = max_depth else {
        return path;
    };
    if limit == 0 || path.is_empty() {
        return "";
    }
    let mut slashes = 0usize;
    for (idx, b) in path.bytes().enumerate() {
        if b == b'/' {
            slashes += 1;
            if slashes == limit {
                return &path[..idx];
            }
        }
    }
    path
}

/// Maximum completed directories accumulated per spawned shard poll before
/// yielding them back to the coordinator for `on_dir` emission. Amortizes
/// `tokio::task::JoinSet` spawn overhead across hundreds of directories while
/// keeping per-task memory bounded.
const SHARD_POLL_BATCH_DIRS: usize = 256;

/// Outcome of advancing a [`ShardStream`] by one batch.
pub(super) enum ShardBatchOutcome {
    /// Filled the per-poll directory batch; keep polling.
    More,
    /// Only a live, accepted entry can trigger a split. Moving the entry
    /// avoids copying a path for every object or retaining a stale EOF cursor.
    SplitCheck(Entry),
    /// Shard reached EOF and drained all completed directories.
    Done,
}

/// Batch of completed directories plus the next coordinator action produced by
/// one spawned [`poll_shard`] step.
pub(super) struct ShardBatch {
    pub(super) dirs: Vec<(String, DirMetadata)>,
    pub(super) outcome: ShardBatchOutcome,
}

/// Upper key bound for a [`ShardStream`].
///
/// `Exclusive` is used for directory-prefix bounds (`replace_trailing_slash_with_zero`),
/// while `Inclusive` is used for lexicographic range-split boundaries `B` so that
/// `(lo, B]` and `(B, hi]` form an exact partition without dropping a direct file
/// named literally `B`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum EndBound {
    Exclusive(String),
    Inclusive(String),
}

impl EndBound {
    pub(super) fn as_str(&self) -> &str {
        match self {
            Self::Exclusive(s) | Self::Inclusive(s) => s.as_str(),
        }
    }

    pub(super) fn is_past(&self, path: &str) -> bool {
        match self {
            Self::Exclusive(e) => path >= e.as_str(),
            Self::Inclusive(e) => path > e.as_str(),
        }
    }

    pub(super) fn contains(&self, path: &str) -> bool {
        !self.is_past(path)
    }

    /// Returns whether keys strictly greater than `start_after` can lie within
    /// this bound.
    pub(super) fn has_keys_after(&self, start_after: &str) -> bool {
        start_after < self.as_str()
    }

    pub(super) fn min_with_exclusive(bound: Option<&Self>, excl: &str) -> Self {
        match bound {
            Some(b) if b.as_str() < excl => b.clone(),
            _ => Self::Exclusive(excl.to_owned()),
        }
    }

    pub(super) fn min_with_inclusive(bound: Option<&Self>, incl: &str) -> Self {
        match bound {
            Some(b) if b.as_str() < incl => b.clone(),
            Some(Self::Exclusive(e)) if e.as_str() == incl => Self::Exclusive(e.clone()),
            _ => Self::Inclusive(incl.to_owned()),
        }
    }
}

/// Specification for one recursive `ListObjectsV2` shard stream.
pub(super) struct ShardSpec {
    pub(super) parent_idx: usize,
    pub(super) parent_rel: String,
    pub(super) list_prefix: String,
    pub(super) start_after: Option<String>,
    pub(super) use_server_start_after: bool,
    pub(super) end_bound: Option<EndBound>,
    pub(super) initial_dir_rel: Option<String>,
    /// Whether direct files of `parent_rel` should be accumulated into
    /// `completed_top_meta`. `false` when `parent_idx` was already shallow-listed;
    /// `true` for lexicographic range shards of a dynamically promoted directory.
    pub(super) include_parent_files: bool,
}

/// Streaming state for a single prefix shard or coalesced lexicographic range
/// shard beneath an expanded ancestor directory.
///
/// Exploits lexicographical ordering of object storage listings (e.g. S3
/// `ListObjectsV2`) to emit completed directories bottom-up as soon as the
/// listing moves past their prefix, keeping memory O(directory depth).
pub(super) struct ShardStream {
    operator: Operator,
    root_url: String,
    root_prefix: String,
    pub(super) parent_idx: usize,
    pub(super) parent_rel: String,
    pub(super) list_prefix: String,
    start_after: Option<String>,
    use_server_start_after: bool,
    pub(super) end_bound: Option<EndBound>,
    pub(super) include_parent_files: bool,
    /// Opened on the first [`next_batch`](Self::next_batch) call.
    lister: Option<Lister>,
    filter: Option<EntryFilter>,
    /// Maximum directory depth relative to `root` to track on `stack` and emit.
    /// Deeper objects still contribute to the nearest tracked ancestor.
    max_depth: Option<usize>,
    /// Active nested `(key, meta)` stack strictly beneath `parent_rel`; each
    /// entry is a strict prefix of the next.
    stack: Vec<(String, DirMetadata)>,
    /// Completed directories popped from `stack` and ready to emit bottom-up.
    ready: VecDeque<(String, DirMetadata)>,
    /// Completed subtrees and files without a tracked ancestor. Once the
    /// stack drains, this is the entire remaining contribution to the parent.
    pub(super) completed_top_meta: DirMetadata,
    entries_since_split: usize,
    split_check_entries: usize,
    /// Avoid repeating an over-budget probe for the same directory.
    pub(super) probed_dir_op: Option<String>,
    eof: bool,
}

impl ShardStream {
    pub(super) fn new(
        operator: Operator,
        root_url: String,
        root_prefix: String,
        spec: ShardSpec,
        filter: Option<EntryFilter>,
        max_depth: Option<usize>,
        split_check_entries: usize,
    ) -> Self {
        let mut stack = Vec::new();
        if let Some(dir_rel) = spec.initial_dir_rel {
            if !dir_rel.is_empty() && max_depth.is_none_or(|d| path_depth(&dir_rel) <= d) {
                stack.push((dir_rel, DirMetadata::default()));
            }
        }
        Self {
            operator,
            root_url,
            root_prefix,
            parent_idx: spec.parent_idx,
            parent_rel: spec.parent_rel,
            list_prefix: spec.list_prefix,
            start_after: spec.start_after,
            use_server_start_after: spec.use_server_start_after,
            end_bound: spec.end_bound,
            include_parent_files: spec.include_parent_files,
            lister: None,
            filter,
            max_depth,
            stack,
            ready: VecDeque::new(),
            completed_top_meta: DirMetadata::default(),
            entries_since_split: 0,
            split_check_entries,
            probed_dir_op: None,
            eof: false,
        }
    }

    pub(super) fn promote_front(&mut self, expected: &str) -> DirMetadata {
        if self.stack.is_empty() {
            // Below max_depth the completed metadata already rolls up to the parent.
            return DirMetadata::default();
        }
        let (rel, meta) = self.stack.remove(0);
        debug_assert_eq!(rel, expected);
        meta
    }

    fn pop_top(&mut self) {
        if let Some((key, meta)) = self.stack.pop() {
            if let Some((_, parent_meta)) = self.stack.last_mut() {
                *parent_meta += &meta;
            } else {
                self.completed_top_meta += &meta;
            }
            self.ready.push_back((key, meta));
        }
    }

    fn advance_stack(&mut self, dir_path: &str) {
        let clamped = clamp_path_depth(dir_path, self.max_depth);
        if !is_strict_descendant(clamped, &self.parent_rel) {
            while !self.stack.is_empty() {
                self.pop_top();
            }
            return;
        }
        while let Some((top_key, _)) = self.stack.last() {
            if is_under_prefix(clamped, top_key) {
                break;
            }
            self.pop_top();
        }
        let existing = self.stack.len();
        for prefix in ancestor_prefixes_below(clamped, &self.parent_rel).skip(existing) {
            self.stack.push((prefix.to_owned(), DirMetadata::default()));
        }
    }

    async fn next_batch(&mut self, max_dirs: usize) -> Result<ShardBatch> {
        let mut dirs = Vec::new();
        loop {
            while dirs.len() < max_dirs {
                let Some(done) = self.ready.pop_front() else {
                    break;
                };
                dirs.push(done);
            }
            if dirs.len() >= max_dirs {
                return Ok(ShardBatch {
                    dirs,
                    outcome: ShardBatchOutcome::More,
                });
            }
            if self.eof {
                return Ok(ShardBatch {
                    dirs,
                    outcome: ShardBatchOutcome::Done,
                });
            }
            let lister = match &mut self.lister {
                Some(lister) => lister,
                None => {
                    let mut req = self.operator.lister_with(&self.list_prefix).recursive(true);
                    if self.use_server_start_after {
                        if let Some(sa) = &self.start_after {
                            req = req.start_after(sa);
                        }
                    }
                    self.lister.insert(req.await?)
                }
            };
            match lister.try_next().await? {
                Some(entry) => {
                    if let Some(end) = &self.end_bound {
                        if end.is_past(entry.path()) {
                            self.eof = true;
                            while !self.stack.is_empty() {
                                self.pop_top();
                            }
                            continue;
                        }
                    }
                    if let Some(sa) = &self.start_after {
                        if entry.path() <= sa.as_str() {
                            continue;
                        }
                    }

                    if self.split_check_entries != 0 {
                        self.entries_since_split = self.entries_since_split.saturating_add(1);
                    }
                    let Some(rel) = entry
                        .path()
                        .strip_prefix(&self.root_prefix)
                        .map(|r| r.trim_start_matches('/'))
                        .filter(|r| !r.is_empty())
                    else {
                        continue;
                    };

                    if let Some(filter) = &self.filter {
                        let url =
                            format!("{}/{}", self.root_url, entry.path().trim_end_matches('/'));
                        let base_len = self.root_url.len()
                            + if self.root_prefix.is_empty() {
                                0
                            } else {
                                1 + self.root_prefix.trim_end_matches('/').len()
                            };
                        if !passes_filter(filter, &url, base_len) {
                            continue;
                        }
                    }

                    let is_dir = entry.metadata().is_dir();
                    let dir_path = if is_dir {
                        rel.trim_end_matches('/')
                    } else {
                        rel.rsplit_once('/').map_or("", |(d, _)| d)
                    };
                    let is_parent_file =
                        !is_dir && self.include_parent_files && dir_path == self.parent_rel;
                    if !is_parent_file && !is_strict_descendant(dir_path, &self.parent_rel) {
                        continue;
                    }
                    self.advance_stack(dir_path);
                    if !is_dir {
                        let Some(info) = entry_info(&self.operator, &entry).await? else {
                            continue;
                        };
                        if let Some((_, top_meta)) = self.stack.last_mut() {
                            info.add_to(top_meta);
                        } else {
                            info.add_to(&mut self.completed_top_meta);
                        }
                    }
                    if self.split_check_entries != 0
                        && self.entries_since_split >= self.split_check_entries
                    {
                        self.entries_since_split = 0;
                        return Ok(ShardBatch {
                            dirs,
                            outcome: ShardBatchOutcome::SplitCheck(entry),
                        });
                    }
                }
                None => {
                    self.eof = true;
                    while !self.stack.is_empty() {
                        self.pop_top();
                    }
                }
            }
        }
    }
}

pub(super) async fn poll_shard(
    mut shard: ShardStream,
    permit: OwnedSemaphorePermit,
) -> Result<(ShardStream, OwnedSemaphorePermit, ShardBatch)> {
    let batch = shard.next_batch(SHARD_POLL_BATCH_DIRS).await?;
    Ok((shard, permit, batch))
}
