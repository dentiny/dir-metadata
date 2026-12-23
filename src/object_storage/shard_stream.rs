use std::collections::VecDeque;
use std::time::SystemTime;

use futures::TryStreamExt;
use opendal::{Entry, Lister, Operator};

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

/// Iterates ancestor prefixes of `dir_path`, e.g. `"a/b/c"` yields `"a"`,
/// `"a/b"`, `"a/b/c"`.
fn ancestor_prefixes(dir_path: &str) -> impl Iterator<Item = &str> {
    dir_path
        .match_indices('/')
        .map(|(idx, _)| &dir_path[..idx])
        .chain((!dir_path.is_empty()).then_some(dir_path))
}

/// Streaming state for a single top-level shard prefix.
///
/// Exploits lexicographical ordering of object storage listings (e.g. S3
/// `ListObjectsV2`) to emit completed directories bottom-up as soon as the
/// listing moves past their prefix, keeping memory O(directory depth).
pub(super) struct ShardStream {
    operator: Operator,
    root_url: String,
    root_prefix: String,
    shard_prefix: String,
    /// Opened on the first [`next_completed`](Self::next_completed) call.
    lister: Option<Lister>,
    filter: Option<EntryFilter>,
    /// Active nested `(key, meta)` stack; each entry is a strict prefix of the
    /// next.
    stack: Vec<(String, DirMetadata)>,
    /// Completed directories popped from `stack` and ready to emit bottom-up.
    ready: VecDeque<(String, DirMetadata)>,
    /// Total metadata across all objects in this shard, rolled into root once
    /// the shard completes.
    pub(super) shard_total: DirMetadata,
    eof: bool,
}

impl ShardStream {
    pub(super) fn new(
        operator: Operator,
        root_url: String,
        root_prefix: String,
        shard_prefix: String,
        shard_key: String,
        filter: Option<EntryFilter>,
    ) -> Self {
        let mut stack = Vec::new();
        if !shard_key.is_empty() {
            stack.push((shard_key, DirMetadata::default()));
        }
        Self {
            operator,
            root_url,
            root_prefix,
            shard_prefix,
            lister: None,
            filter,
            stack,
            ready: VecDeque::new(),
            shard_total: DirMetadata::default(),
            eof: false,
        }
    }

    fn pop_top(&mut self) {
        if let Some((key, meta)) = self.stack.pop() {
            if let Some((_, parent_meta)) = self.stack.last_mut() {
                *parent_meta += &meta;
            }
            self.ready.push_back((key, meta));
        }
    }

    fn advance_stack(&mut self, dir_path: &str) {
        while let Some((top_key, _)) = self.stack.last() {
            if is_under_prefix(dir_path, top_key) {
                break;
            }
            self.pop_top();
        }
        let existing = self.stack.len();
        for prefix in ancestor_prefixes(dir_path).skip(existing) {
            self.stack.push((prefix.to_owned(), DirMetadata::default()));
        }
    }

    async fn next_completed(&mut self) -> Result<Option<(String, DirMetadata)>> {
        loop {
            if let Some(done) = self.ready.pop_front() {
                return Ok(Some(done));
            }
            if self.eof {
                return Ok(None);
            }
            let lister = match &mut self.lister {
                Some(lister) => lister,
                None => self.lister.insert(
                    self.operator
                        .lister_with(&self.shard_prefix)
                        .recursive(true)
                        .await?,
                ),
            };
            match lister.try_next().await? {
                Some(entry) => {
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

                    if entry.metadata().is_dir() {
                        let dir_path = rel.trim_end_matches('/');
                        if !dir_path.is_empty() {
                            self.advance_stack(dir_path);
                        }
                        continue;
                    }

                    let dir_path = rel.rsplit_once('/').map_or("", |(d, _)| d);
                    self.advance_stack(dir_path);

                    let Some(info) = entry_info(&self.operator, &entry).await? else {
                        continue;
                    };
                    info.add_to(&mut self.shard_total);
                    if let Some((_, top_meta)) = self.stack.last_mut() {
                        info.add_to(top_meta);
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
) -> Result<(ShardStream, Option<(String, DirMetadata)>)> {
    let item = shard.next_completed().await?;
    Ok((shard, item))
}
