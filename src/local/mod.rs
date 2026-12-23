use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use crate::backend::EntryFilter;
use crate::error::{io_error, is_vanished_io_error, path_to_string};
use crate::{Backend, Listing, Result};

#[cfg(test)]
mod tests;

/// Lists a local filesystem.
///
/// By default, skips hidden entries (names starting with `.`, along with
/// everything under a hidden directory); use [`with_filter`](Self::with_filter)
/// to customize which entries are included. Symlinks (never followed),
/// anything that is neither a regular file nor a directory, and entries that
/// disappear concurrently during a scan (`ENOENT` / NFS `ESTALE`) are always
/// skipped. A file with several hard links is counted once, under the first of
/// its paths that gets listed.
#[derive(Default)]
pub struct LocalBackend {
    /// Every file with several hard links counted so far, keyed by `(dev, ino)`.
    seen_files: Arc<Mutex<HashSet<(u64, u64)>>>,
    /// Optional predicate deciding whether to include a directory entry.
    /// `None` uses the default filter (skip names starting with `.`).
    filter: Option<EntryFilter>,
}

impl fmt::Debug for LocalBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalBackend")
            .field("has_custom_filter", &self.filter.is_some())
            .finish_non_exhaustive()
    }
}

impl LocalBackend {
    /// Creates a backend. Hard links are deduplicated across all
    /// directories listed by the same backend, so use a fresh one per
    /// scan.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a custom predicate deciding whether a directory entry should be
    /// included (`true` = include, `false` = skip), receiving the entry's full
    /// path.
    ///
    /// Replaces the default filter (which skips entries whose name starts with
    /// `.`). Symlinks and special files are always skipped regardless of the
    /// filter.
    pub fn with_filter(mut self, filter: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(filter));
        self
    }
}

fn list_dir_sync(
    dir: &str,
    seen_files: &Mutex<HashSet<(u64, u64)>>,
    filter: Option<&EntryFilter>,
) -> Result<Listing> {
    let dir_meta = fs::metadata(dir).map_err(|e| io_error(dir, e))?;
    let mut listing = Listing {
        created_at: dir_meta.created().ok(),
        modified_at: dir_meta.modified().ok(),
        ..Default::default()
    };
    let mut hardlinked = Vec::new();

    for entry in fs::read_dir(dir).map_err(|e| io_error(dir, e))? {
        let entry = entry.map_err(|e| io_error(dir, e))?;
        let path = match filter {
            Some(f) => {
                let path = entry.path();
                if !path.to_str().is_some_and(|s| f(s)) {
                    continue;
                }
                Some(path)
            }
            None => {
                if entry.file_name().as_encoded_bytes().starts_with(b".") {
                    continue;
                }
                None
            }
        };
        // `DirEntry::file_type` uses `d_type` when available (no extra syscall)
        // and never follows symlinks.
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(e) if is_vanished_io_error(&e) => continue,
            Err(e) => {
                return Err(io_error(path.unwrap_or_else(|| entry.path()), e));
            }
        };
        if file_type.is_dir() {
            let path = path.unwrap_or_else(|| entry.path());
            listing.subdirs.push(path_to_string(path)?);
        } else if file_type.is_file() {
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                Err(e) if is_vanished_io_error(&e) => continue,
                Err(e) => {
                    return Err(io_error(path.unwrap_or_else(|| entry.path()), e));
                }
            };
            let modified_at = meta.modified().ok();
            if meta.nlink() > 1 {
                hardlinked.push(((meta.dev(), meta.ino()), meta.len(), modified_at));
            } else {
                listing
                    .files
                    .add_file_with_times(meta.len(), None, modified_at);
            }
        }
    }

    if !hardlinked.is_empty() {
        let mut seen = seen_files.lock().unwrap();
        for (id, len, modified_at) in hardlinked {
            if seen.insert(id) {
                listing.files.add_file_with_times(len, None, modified_at);
            }
        }
    }
    Ok(listing)
}

impl Backend for LocalBackend {
    async fn dir_modified_at(&self, dir: &str) -> Result<Option<SystemTime>> {
        let dir = dir.to_owned();
        tokio::task::spawn_blocking(move || {
            let meta = fs::metadata(&dir).map_err(|e| io_error(dir, e))?;
            Ok(meta.modified().ok())
        })
        .await
        .expect("blocking task panicked")
    }

    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let dir = dir.to_owned();
        let seen_files = Arc::clone(&self.seen_files);
        let filter = self.filter.clone();
        tokio::task::spawn_blocking(move || list_dir_sync(&dir, &seen_files, filter.as_ref()))
            .await
            .expect("blocking task panicked")
    }
}
