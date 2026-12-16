use std::collections::HashMap;
use std::hash::BuildHasher;

use crate::{DirMetadata, Listing};

/// Lazily produced `(key, metadata)` entries returned by
/// [`DirCache::descendants`].
pub type Descendants<'a> = Box<dyn Iterator<Item = (String, DirMetadata)> + Send + 'a>;

/// Cache of previously scanned directory metadata used for
/// `modified_at`-based incremental subtree pruning.
///
/// When a directory's current `modified_at` matches the cached entry's
/// `modified_at`, [`scan_with_cache`](crate::scan_with_cache) skips
/// listing that directory and its entire subtree, reusing the cached metadata
/// instead.
///
/// On POSIX filesystems a directory's `mtime` only changes when direct entries
/// are added, removed, or renamed; modifying existing file contents or nested
/// subdirectories does not update ancestor `mtime`. Additionally, cross-directory
/// hard-link deduplication only spans directories actually listed in the current
/// run. Only enable this optimization when those heuristics are acceptable (for
/// example, append-only or immutable dataset/checkpoint trees). Otherwise,
/// [`ListingCache`] still visits every directory and never misses entries
/// added deep in an unchanged subtree.
pub trait DirCache: Sync {
    /// Returns the previously cached metadata for `key` (a `/`-separated path
    /// relative to the scan root, or `""` for the root itself).
    fn get(&self, key: &str) -> Option<DirMetadata>;

    /// Returns cached descendant entries strictly under `prefix` (or all
    /// non-root entries when `prefix` is `""`).
    ///
    /// Called when `prefix` hits the cache so that the returned map or stream
    /// still includes its cached descendants. Entries are pulled one at a time
    /// and passed on before the next is requested, so implementations backed by
    /// a database can stream rows instead of loading the whole subtree.
    /// Implementations should yield entries in bottom-up order (children before
    /// parents) to preserve [`scan_stream`](crate::scan_stream)'s ordering
    /// guarantee.
    fn descendants<'a>(&'a self, _prefix: &'a str) -> Descendants<'a> {
        Box::new(std::iter::empty())
    }
}

impl<T: DirCache + ?Sized> DirCache for &T {
    fn get(&self, key: &str) -> Option<DirMetadata> {
        (**self).get(key)
    }

    fn descendants<'a>(&'a self, prefix: &'a str) -> Descendants<'a> {
        (**self).descendants(prefix)
    }
}

impl<S: BuildHasher + Sync> DirCache for HashMap<String, DirMetadata, S> {
    fn get(&self, key: &str) -> Option<DirMetadata> {
        self.get(key).cloned()
    }

    fn descendants<'a>(&'a self, prefix: &'a str) -> Descendants<'a> {
        let mut entries: Vec<(&String, &DirMetadata)> = self
            .iter()
            .filter(|(k, _)| {
                if prefix.is_empty() {
                    !k.is_empty()
                } else {
                    k.strip_prefix(prefix)
                        .is_some_and(|rest| rest.starts_with('/'))
                }
            })
            .collect();
        // Sort longest paths first so children always precede their parents.
        entries.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(b.0)));
        Box::new(entries.into_iter().map(|(k, v)| (k.clone(), v.clone())))
    }
}

/// Cache of each directory's previous [`Listing`], used by
/// [`scan_stream_with_listings`](crate::scan_stream_with_listings) for
/// per-directory incremental scans.
///
/// When a directory's current `modified_at` matches its cached listing's
/// `modified_at`, its direct entries have not been added, removed, or renamed,
/// so the scan reuses the cached listing instead of calling
/// [`Backend::list_dir`](crate::Backend::list_dir), and still descends into
/// every subdirectory. This costs one `modified_at` query per directory instead
/// of one per file, and unlike [`DirCache`] it never skips a subtree.
///
/// On POSIX filesystems, rewriting an existing file in place does not update
/// its directory's `mtime`, so the file's cached size and timestamp go stale.
/// Unless files are write-once, leave out listings of recently modified
/// directories (e.g. by `files.latest_file_modified_at`) and periodically run a
/// full scan. Hard links in reused directories are not deduplicated against the
/// directories listed in the current run.
pub trait ListingCache: Sync {
    /// Returns the previously cached listing for `key` (a `/`-separated path
    /// relative to the scan root, or `""` for the root itself).
    fn get(&self, key: &str) -> Option<Listing>;
}

impl<T: ListingCache + ?Sized> ListingCache for &T {
    fn get(&self, key: &str) -> Option<Listing> {
        (**self).get(key)
    }
}

impl<S: BuildHasher + Sync> ListingCache for HashMap<String, Listing, S> {
    fn get(&self, key: &str) -> Option<Listing> {
        self.get(key).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{expected, meta};

    #[test]
    fn hashmap_descendants_are_ordered_bottom_up() {
        let cache = expected(&[
            ("", meta(10, 4)),
            ("a", meta(8, 3)),
            ("a/b", meta(5, 2)),
            ("a/b/c", meta(3, 1)),
            ("a/d", meta(2, 1)),
            ("other", meta(1, 1)),
        ]);

        let under_root: Vec<String> = cache.descendants("").map(|(k, _)| k).collect();
        let pos = |k: &str| under_root.iter().position(|x| x == k).unwrap();
        more_asserts::assert_lt!(pos("a/b/c"), pos("a/b"));
        more_asserts::assert_lt!(pos("a/b"), pos("a"));
        more_asserts::assert_lt!(pos("a/d"), pos("a"));
        assert!(!under_root.iter().any(|k| k.is_empty()));

        let under_a: Vec<String> = cache.descendants("a").map(|(k, _)| k).collect();
        assert_eq!(under_a, vec!["a/b/c", "a/b", "a/d"]);
    }
}
