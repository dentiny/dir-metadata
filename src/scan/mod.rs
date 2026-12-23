use std::collections::HashMap;
use std::future::Future;

use futures::stream::{FuturesUnordered, StreamExt};

use crate::{Backend, DirCache, DirMetadata, Listing, ListingCache, Result};

mod slab;
#[cfg(test)]
mod tests;

use slab::WalkState;

/// A reasonable `max_concurrent_lists` for [`scan`](fn@scan).
pub const DEFAULT_MAX_CONCURRENT_LISTS: usize = 64;

/// Recursively lists `root` and returns the metadata of every directory under
/// it, including `root` itself. Keys are `/`-separated paths relative to
/// `root`, e.g. `a/b`, and `""` for `root`.
///
/// Sibling directories are listed concurrently, with at most
/// `max_concurrent_lists` [`Backend::list_dir`] calls in flight at once; `0`
/// is treated as `1`.
pub async fn scan(
    backend: &impl Backend,
    root: &str,
    max_concurrent_lists: usize,
) -> Result<HashMap<String, DirMetadata>> {
    backend.scan_tree(root, max_concurrent_lists.max(1)).await
}

/// Like [`scan`], but uses `cache` to skip listing directories whose
/// current `modified_at` matches the cached entry.
///
/// See [`DirCache`] for details and POSIX `mtime` caveats.
pub async fn scan_with_cache(
    backend: &impl Backend,
    root: &str,
    max_concurrent_lists: usize,
    cache: &impl DirCache,
) -> Result<HashMap<String, DirMetadata>> {
    backend
        .scan_tree_with_cache(root, max_concurrent_lists.max(1), Some(cache))
        .await
}

/// Streams each directory's final [`DirMetadata`] to `on_dir` as soon as its
/// subtree completes, freeing completed nodes immediately so memory stays
/// bounded by the active frontier rather than the total number of directories.
///
/// Directories are emitted in bottom-up order (children before parents). If
/// `on_dir` returns an error (e.g. via [`Error::callback`](crate::Error::callback)),
/// traversal stops early and that error is returned. Returns the root
/// directory's final [`DirMetadata`].
pub async fn scan_stream<B, F, Fut>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    cache: Option<&dyn DirCache>,
    on_dir: F,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
{
    backend
        .scan_tree_stream(root, max_concurrent_lists.max(1), cache, on_dir)
        .await
}

/// Like [`scan_stream`], but reuses each directory's previous [`Listing`] from
/// `listings` when its current `modified_at` is unchanged, instead of listing
/// it again. Every subdirectory is still visited, so entries added anywhere in
/// the tree are picked up.
///
/// `on_listing` receives the listing of every directory, reused or fresh, as
/// soon as it is known. Whatever it returns is held until the directory's
/// subtree completes and then passed to `on_dir` with the directory's final
/// [`DirMetadata`], so callers can persist each listing alongside its stats as
/// the [`ListingCache`] of the next scan.
///
/// Always walks the tree one directory at a time with [`Backend::list_dir`],
/// ignoring any [`Backend::scan_tree_stream`] override. See [`ListingCache`]
/// for POSIX `mtime` caveats.
pub async fn scan_stream_with_listings<B, F, Fut, L, T>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    listings: &dyn ListingCache,
    on_dir: F,
    on_listing: L,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata, T) -> Fut + Send,
    Fut: Future<Output = Result<()>> + Send,
    L: FnMut(&str, &Listing) -> T + Send,
    T: Default + Send,
{
    walk_tree(
        backend,
        root,
        max_concurrent_lists,
        Reuse::Listings(listings),
        on_dir,
        on_listing,
    )
    .await
}

enum VisitOutcome {
    Cached(DirMetadata),
    Listed(Listing),
    Vanished,
}

/// What a walk reuses from a previous scan.
#[derive(Clone, Copy)]
enum Reuse<'a> {
    Nothing,
    /// Whole subtrees whose root `modified_at` is unchanged.
    Subtrees(&'a dyn DirCache),
    /// Direct listings of directories whose `modified_at` is unchanged.
    Listings(&'a dyn ListingCache),
}

/// Generic bounded-concurrency iterative tree walker that streams completed
/// directories bottom-up and frees nodes as soon as their subtrees finish.
pub(crate) async fn walk_tree_stream<B, F, Fut>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    cache: Option<&dyn DirCache>,
    mut on_dir: F,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let reuse = cache.map_or(Reuse::Nothing, Reuse::Subtrees);
    walk_tree(
        backend,
        root,
        max_concurrent_lists,
        reuse,
        |key, meta, ()| on_dir(key, meta),
        |_, _| {},
    )
    .await
}

async fn walk_tree<B, F, Fut, L, T>(
    backend: &B,
    root: &str,
    max_concurrent_lists: usize,
    reuse: Reuse<'_>,
    mut on_dir: F,
    mut on_listing: L,
) -> Result<DirMetadata>
where
    B: Backend,
    F: FnMut(String, DirMetadata, T) -> Fut,
    Fut: Future<Output = Result<()>>,
    L: FnMut(&str, &Listing) -> T,
    T: Default,
{
    let max_conc = max_concurrent_lists.max(1);
    let subtree_cache = match reuse {
        Reuse::Subtrees(cache) => Some(cache),
        _ => None,
    };
    let mut state = WalkState::new(root.to_owned());
    let mut in_flight = FuturesUnordered::new();

    loop {
        while in_flight.len() < max_conc {
            let Some(dir) = state.stack.pop() else {
                break;
            };
            in_flight.push(async move {
                let is_root = dir.is_root();
                let visit = async {
                    match reuse {
                        Reuse::Subtrees(cache) => {
                            if let Some(cached) = cache.get(&dir.key)
                                && cached.modified_at.is_some()
                                && backend.dir_modified_at(&dir.path).await? == cached.modified_at
                            {
                                return Result::Ok(VisitOutcome::Cached(cached));
                            }
                        }
                        Reuse::Listings(listings) => {
                            if let Some(cached) = listings.get(&dir.key)
                                && cached.modified_at.is_some()
                                && backend.dir_modified_at(&dir.path).await? == cached.modified_at
                            {
                                return Result::Ok(VisitOutcome::Listed(cached));
                            }
                        }
                        Reuse::Nothing => {}
                    }
                    let listing = backend.list_dir(&dir.path).await?;
                    Result::Ok(VisitOutcome::Listed(listing))
                }
                .await;
                match visit {
                    Ok(outcome) => Result::Ok((dir, outcome)),
                    Err(err) if !is_root && err.is_vanished() => {
                        Result::Ok((dir, VisitOutcome::Vanished))
                    }
                    Err(err) => Err(err),
                }
            });
        }
        let Some(res) = in_flight.next().await else {
            break;
        };
        let (dir, outcome) = res?;
        match outcome {
            VisitOutcome::Cached(cached) => {
                state
                    .record_cached(dir, cached, subtree_cache, &mut on_dir)
                    .await?;
            }
            VisitOutcome::Listed(listing) => {
                let attached = on_listing(&dir.key, &listing);
                state
                    .record_listing(dir, listing, attached, &mut on_dir)
                    .await?;
            }
            VisitOutcome::Vanished => {
                state.record_vanished(dir, &mut on_dir).await?;
            }
        }
    }

    Ok(state.root_meta.unwrap_or_default())
}
