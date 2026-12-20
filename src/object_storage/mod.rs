use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures::TryStreamExt;
use futures::stream::{FuturesUnordered, StreamExt};
use opendal::Operator;

use crate::backend::EntryFilter;
use crate::{Backend, DirCache, DirMetadata, Error, Listing, Result};

mod shard_stream;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timestamp_layer;

use shard_stream::{ShardStream, entry_info};

/// Maximum prefix depth to shallow-expand during adaptive flat shard discovery.
const MAX_SHARD_DISCOVERY_DEPTH: usize = 3;

struct ExpandedDir {
    key: String,
    parent: Option<usize>,
    meta: DirMetadata,
    remaining_children: usize,
}

struct FrontierShard {
    url: String,
    key: String,
    parent: usize,
    depth: usize,
}

enum TaskKind {
    Expand {
        url: String,
        key: String,
        parent: usize,
        depth: usize,
    },
    Shard {
        parent: usize,
        shard: ShardStream,
    },
}

enum TaskOutput {
    Expanded {
        key: String,
        parent: usize,
        depth: usize,
        listing: Listing,
    },
    ShardItem {
        parent: usize,
        shard: ShardStream,
        item: Option<(String, DirMetadata)>,
    },
}

async fn run_task(backend: &ObjectStorageBackend, task: TaskKind) -> Result<TaskOutput> {
    match task {
        TaskKind::Expand {
            url,
            key,
            parent,
            depth,
        } => {
            let listing = backend.list_dir(&url).await?;
            Ok(TaskOutput::Expanded {
                key,
                parent,
                depth,
                listing,
            })
        }
        TaskKind::Shard { parent, mut shard } => {
            let item = shard.next_completed().await?;
            Ok(TaskOutput::ShardItem {
                parent,
                shard,
                item,
            })
        }
    }
}

async fn finish_parent_chain<F, Fut>(
    nodes: &mut [ExpandedDir],
    mut idx: usize,
    on_dir: &mut F,
) -> Result<()>
where
    F: FnMut(String, DirMetadata) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    loop {
        nodes[idx].remaining_children -= 1;
        if nodes[idx].remaining_children > 0 {
            return Ok(());
        }
        let Some(parent) = nodes[idx].parent else {
            return Ok(());
        };
        let key = std::mem::take(&mut nodes[idx].key);
        let done_meta = std::mem::take(&mut nodes[idx].meta);
        nodes[parent].meta += &done_meta;
        on_dir(key, done_meta).await?;
        idx = parent;
    }
}

fn push_subdirs(
    subdirs: Vec<String>,
    parent_key: &str,
    parent: usize,
    depth: usize,
    pending_shards: &mut VecDeque<FrontierShard>,
) -> usize {
    let mut count = 0;
    for sub_url in subdirs {
        let Some(name) = sub_url.rsplit('/').next().filter(|s| !s.is_empty()) else {
            continue;
        };
        let key = if parent_key.is_empty() {
            name.to_owned()
        } else {
            format!("{parent_key}/{name}")
        };
        pending_shards.push_back(FrontierShard {
            url: sub_url,
            key,
            parent,
            depth,
        });
        count += 1;
    }
    count
}

/// Strategy used by [`ObjectStorageBackend`] when scanning a directory tree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ListingMode {
    /// Adaptive flat listing (default): shallow-lists `root` and adaptively
    /// expands prefixes up to 3 levels deep when fewer than `4 * concurrency`
    /// shards exist, then streams each shard concurrently with
    /// `recursive(true)` (`ListObjectsV2` without a delimiter). Minimizes LIST
    /// requests while avoiding single-prefix stalls on skewed buckets.
    #[default]
    Flat,
    /// Parallel hierarchical traversal through the directory worker pool: lists
    /// one `/`-delimited prefix at a time across up to `max_concurrent_lists`
    /// concurrent workers. Avoids single-stream stalls when a few deep
    /// sub-prefixes hold millions of objects.
    Hierarchical,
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
}

impl fmt::Debug for ObjectStorageBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorageBackend")
            .field("root", &self.root)
            .field("has_custom_filter", &self.filter.is_some())
            .field("listing_mode", &self.listing_mode)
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

    /// Returns the configured [`ListingMode`].
    pub fn listing_mode(&self) -> ListingMode {
        self.listing_mode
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
}

impl Backend for ObjectStorageBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let operator_dir = self.operator_dir(dir)?;
        let mut lister = self.operator.lister(&operator_dir).await?;
        let mut listing = Listing::default();
        while let Some(entry) = lister.try_next().await? {
            // OpenDAL may list the directory itself, or its zero-byte marker
            // object.
            if entry.path() == operator_dir {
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
            } else {
                entry_info(&self.operator, &entry)
                    .await?
                    .add_to(&mut listing.files);
            }
        }
        Ok(listing)
    }

    /// Streams directory metadata according to [`listing_mode`](Self::listing_mode):
    /// - [`ListingMode::Flat`] (default): shallow non-recursive listing of
    ///   `root` to discover top-level shards, then concurrent `recursive(true)`
    ///   `ListObjectsV2` streams emitting directories bottom-up with an O(depth)
    ///   prefix stack per active shard.
    /// - [`ListingMode::Hierarchical`]: parallel `/`-delimited directory
    ///   traversal via [`walk_tree_stream`](crate::scan::walk_tree_stream)
    ///   across up to `max_concurrent_lists` concurrent workers.
    async fn scan_tree_stream<F, Fut>(
        &self,
        root: &str,
        max_concurrent_lists: usize,
        cache: Option<&dyn DirCache>,
        mut on_dir: F,
    ) -> Result<DirMetadata>
    where
        F: FnMut(String, DirMetadata) -> Fut + Send,
        Fut: Future<Output = Result<()>> + Send,
    {
        if self.listing_mode == ListingMode::Hierarchical {
            return crate::scan::walk_tree_stream(self, root, max_concurrent_lists, cache, on_dir)
                .await;
        }

        let root_prefix = self.operator_dir(root)?.trim_start_matches('/').to_owned();
        let top = self.list_dir(root).await?;
        let mut pending_shards = VecDeque::with_capacity(top.subdirs.len());
        let top_children = push_subdirs(top.subdirs, "", 0, 1, &mut pending_shards);
        let mut nodes = vec![ExpandedDir {
            key: String::new(),
            parent: None,
            meta: top.files,
            remaining_children: top_children,
        }];

        let max_conc = max_concurrent_lists.max(1);
        let target_shards = (max_conc * 4).max(16);
        let max_discovery_lists = (max_conc * 4).max(64);
        let mut discovery_lists = 0usize;
        let mut in_flight = FuturesUnordered::new();

        loop {
            while in_flight.len() < max_conc {
                let Some(shard) = pending_shards.pop_front() else {
                    break;
                };
                let should_expand = shard.depth < MAX_SHARD_DISCOVERY_DEPTH
                    && discovery_lists < max_discovery_lists
                    && (pending_shards.len() + in_flight.len() + 1) < target_shards;
                if should_expand {
                    discovery_lists += 1;
                    in_flight.push(run_task(
                        self,
                        TaskKind::Expand {
                            url: shard.url,
                            key: shard.key,
                            parent: shard.parent,
                            depth: shard.depth,
                        },
                    ));
                } else {
                    let shard_prefix = self.operator_dir(&shard.url)?;
                    in_flight.push(run_task(
                        self,
                        TaskKind::Shard {
                            parent: shard.parent,
                            shard: ShardStream::new(
                                self.operator.clone(),
                                self.root.clone(),
                                root_prefix.clone(),
                                shard_prefix,
                                shard.key,
                                self.filter.clone(),
                            ),
                        },
                    ));
                }
            }

            let Some(res) = in_flight.next().await else {
                break;
            };
            match res? {
                TaskOutput::Expanded {
                    key,
                    parent,
                    depth,
                    listing,
                } => {
                    let node_idx = nodes.len();
                    let child_count = push_subdirs(
                        listing.subdirs,
                        &key,
                        node_idx,
                        depth + 1,
                        &mut pending_shards,
                    );
                    if child_count == 0 {
                        nodes[parent].meta += &listing.files;
                        on_dir(key, listing.files).await?;
                        finish_parent_chain(&mut nodes, parent, &mut on_dir).await?;
                    } else {
                        nodes.push(ExpandedDir {
                            key,
                            parent: Some(parent),
                            meta: listing.files,
                            remaining_children: child_count,
                        });
                    }
                }
                TaskOutput::ShardItem {
                    parent,
                    shard,
                    item,
                } => match item {
                    Some((key, meta)) => {
                        on_dir(key, meta).await?;
                        in_flight.push(run_task(self, TaskKind::Shard { parent, shard }));
                    }
                    None => {
                        nodes[parent].meta += &shard.shard_total;
                        finish_parent_chain(&mut nodes, parent, &mut on_dir).await?;
                    }
                },
            }
        }

        let root_meta = std::mem::take(&mut nodes[0].meta);
        on_dir(String::new(), root_meta.clone()).await?;
        Ok(root_meta)
    }
}
