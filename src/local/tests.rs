use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;

use tempfile::TempDir;

use super::*;
use crate::test_utils::expected;
use crate::{DEFAULT_MAX_CONCURRENT_LISTS, DirMetadata, Error, scan, scan_with_cache};

fn dir_meta(root: &Path, dir_rel: &str, file_rels: &[&str]) -> DirMetadata {
    let dir_path = if dir_rel.is_empty() {
        root.to_path_buf()
    } else {
        root.join(dir_rel)
    };
    let m = fs::metadata(&dir_path).unwrap();
    let mut meta = DirMetadata::default();
    for rel in file_rels {
        let fm = fs::metadata(root.join(rel)).unwrap();
        meta.add_file_with_times(fm.len(), None, fm.modified().ok());
    }
    meta.created_at = m.created().ok();
    meta.modified_at = m.modified().ok();
    meta
}

fn tree(files: &[(&str, usize)]) -> TempDir {
    let tmp = TempDir::new().unwrap();
    for (rel, size) in files {
        let path = tmp.path().join(rel);
        if rel.ends_with('/') {
            fs::create_dir_all(path).unwrap();
        } else {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, vec![0u8; *size]).unwrap();
        }
    }
    tmp
}

async fn run(root: &Path) -> HashMap<String, DirMetadata> {
    scan(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn nested_files_skipping_hidden_entries_and_symlinks() {
    let tmp = tree(&[
        ("a/b/c.txt", 100),
        ("a/d.txt", 20),
        ("e.txt", 3),
        ("empty/", 0),
        ("a/.hidden", 1000),
        (".env", 10),
        (".git/objects/blob", 100),
    ]);
    let root = tmp.path();
    symlink(root.join("a/d.txt"), root.join("file_link")).unwrap();
    symlink(root.join("a"), root.join("dir_link")).unwrap();
    symlink(root.join("missing"), root.join("dangling")).unwrap();

    let dirs = run(root).await;
    assert_eq!(
        dirs,
        expected(&[
            ("", dir_meta(root, "", &["a/b/c.txt", "a/d.txt", "e.txt"])),
            ("a", dir_meta(root, "a", &["a/b/c.txt", "a/d.txt"])),
            ("a/b", dir_meta(root, "a/b", &["a/b/c.txt"])),
            ("empty", dir_meta(root, "empty", &[])),
        ])
    );
    assert!(dirs[""].modified_at.is_some());
    assert!(dirs[""].oldest_file_modified_at.is_some());
    assert!(dirs[""].latest_file_modified_at.is_some());
    assert_eq!(dirs[""].p100(), Some(100));
    assert_eq!(dirs["empty"].size_percentiles(), None);
    assert_eq!(dirs["empty"].oldest_file_modified_at, None);
    assert_eq!(dirs["empty"].latest_file_modified_at, None);
}

#[tokio::test]
async fn hard_links_are_counted_once() {
    let tmp = tree(&[("a/file", 7), ("b/", 0)]);
    let root = tmp.path();
    fs::hard_link(root.join("a/file"), root.join("b/link")).unwrap();
    fs::hard_link(root.join("a/file"), root.join("b/link2")).unwrap();
    assert_eq!(run(root).await[""], dir_meta(root, "", &["a/file"]));
}

#[tokio::test]
async fn scan_with_cache_reuses_unchanged_dirs_and_detects_new_entries() {
    let tmp = tree(&[("a/x.txt", 10), ("b/y.txt", 20)]);
    let root = tmp.path();

    let first = run(root).await;
    // Second run with no changes reuses the cached root directly.
    let cached = scan_with_cache(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        &first,
    )
    .await
    .unwrap();
    assert_eq!(cached, first);

    // Sleep briefly so filesystem mtime advances on coarse-grained clocks,
    // then add a new file under `root` and `b/`.
    std::thread::sleep(std::time::Duration::from_millis(20));
    fs::write(root.join("top.txt"), vec![0u8; 5]).unwrap();
    fs::write(root.join("b/z.txt"), vec![0u8; 30]).unwrap();

    let updated = scan_with_cache(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
        &first,
    )
    .await
    .unwrap();
    assert_eq!(
        updated,
        expected(&[
            (
                "",
                dir_meta(root, "", &["a/x.txt", "b/y.txt", "top.txt", "b/z.txt"])
            ),
            ("a", dir_meta(root, "a", &["a/x.txt"])),
            ("b", dir_meta(root, "b", &["b/y.txt", "b/z.txt"])),
        ])
    );
}

#[tokio::test]
async fn custom_filter_can_include_hidden_and_exclude_specific_paths() {
    let tmp = tree(&[
        (".hidden/f.txt", 12),
        ("a/b.txt", 20),
        ("internal.duckdb", 999),
        ("a/internal.duckdb", 5),
    ]);
    let root = tmp.path().to_path_buf();
    let excluded = root.join("internal.duckdb").to_str().unwrap().to_owned();
    let backend = LocalBackend::new().with_filter(move |path| path != excluded);

    let dirs = scan(
        &backend,
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await
    .unwrap();
    assert_eq!(
        dirs,
        expected(&[
            (
                "",
                dir_meta(
                    &root,
                    "",
                    &[".hidden/f.txt", "a/b.txt", "a/internal.duckdb"]
                )
            ),
            (".hidden", dir_meta(&root, ".hidden", &[".hidden/f.txt"])),
            ("a", dir_meta(&root, "a", &["a/b.txt", "a/internal.duckdb"])),
        ])
    );
}

#[tokio::test]
async fn missing_root_is_an_error() {
    let tmp = TempDir::new().unwrap();
    let missing = tmp.path().join("missing");
    let err = scan(
        &LocalBackend::new(),
        missing.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Io { path, .. } if path == missing));
}

#[tokio::test]
async fn size_percentiles_roll_up_across_nested_dirs() {
    let tmp = tree(&[
        ("f1", 10),
        ("a/f2", 20),
        ("a/f3", 30),
        ("a/b/f4", 40),
        ("a/b/f5", 50),
        ("a/b/f6", 60),
        ("a/b/f7", 70),
        ("a/b/f8", 80),
        ("a/b/f9", 90),
        ("a/b/f10", 100),
        ("empty/", 0),
    ]);
    let dirs = run(tmp.path()).await;

    assert_eq!(
        dirs[""].size_percentiles(),
        Some(crate::SizePercentiles {
            p50: 50,
            p75: 80,
            p90: 90,
            p99: 100,
            p100: 100,
        })
    );
    assert_eq!(
        dirs["a/b"].size_percentiles(),
        Some(crate::SizePercentiles {
            p50: 70,
            p75: 90,
            p90: 100,
            p99: 100,
            p100: 100,
        })
    );
    assert_eq!(dirs["empty"].size_percentiles(), None);
}

#[tokio::test]
async fn file_modified_at_range_rolls_up_across_nested_dirs() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("a/b")).unwrap();

    fs::write(root.join("a/b/old.txt"), b"1").unwrap();
    let old_mtime = fs::metadata(root.join("a/b/old.txt"))
        .unwrap()
        .modified()
        .unwrap();

    std::thread::sleep(std::time::Duration::from_millis(20));
    fs::write(root.join("a/mid.txt"), b"22").unwrap();
    let mid_mtime = fs::metadata(root.join("a/mid.txt"))
        .unwrap()
        .modified()
        .unwrap();

    std::thread::sleep(std::time::Duration::from_millis(20));
    fs::write(root.join("new.txt"), b"333").unwrap();
    let new_mtime = fs::metadata(root.join("new.txt"))
        .unwrap()
        .modified()
        .unwrap();

    let dirs = run(root).await;
    assert_eq!(dirs["a/b"].oldest_file_modified_at, Some(old_mtime));
    assert_eq!(dirs["a/b"].latest_file_modified_at, Some(old_mtime));
    assert_eq!(dirs["a"].oldest_file_modified_at, Some(old_mtime));
    assert_eq!(dirs["a"].latest_file_modified_at, Some(mid_mtime));
    assert_eq!(dirs[""].oldest_file_modified_at, Some(old_mtime));
    assert_eq!(dirs[""].latest_file_modified_at, Some(new_mtime));
}

#[tokio::test]
async fn subdir_removed_between_parent_list_and_visit_is_skipped() {
    let tmp = tree(&[("keep/a.txt", 10), ("vanish/b.txt", 20)]);
    let root = tmp.path().to_path_buf();
    let vanish_path = root.join("vanish");

    struct DeletingWrapper {
        inner: LocalBackend,
        root: String,
        target: std::path::PathBuf,
    }

    impl Backend for DeletingWrapper {
        async fn list_dir(&self, dir: &str) -> Result<Listing> {
            let listing = self.inner.list_dir(dir).await?;
            if dir == self.root {
                let _ = fs::remove_dir_all(&self.target);
            }
            Ok(listing)
        }
    }

    let backend = DeletingWrapper {
        inner: LocalBackend::new(),
        root: root.to_str().unwrap().to_owned(),
        target: vanish_path,
    };

    let dirs = scan(&backend, root.to_str().unwrap(), 1).await.unwrap();
    assert!(dirs.contains_key(""));
    assert!(dirs.contains_key("keep"));
    assert!(!dirs.contains_key("vanish"));
    assert_eq!(dirs[""].total_size, 10);
    assert_eq!(dirs[""].file_count, 1);
}

#[tokio::test]
async fn concurrent_file_and_dir_deletions_do_not_fail_scan() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    for d in 0..20 {
        let dir = root.join(format!("d{d}"));
        fs::create_dir_all(&dir).unwrap();
        for f in 0..50 {
            fs::write(dir.join(format!("f{f}.bin")), b"hello").unwrap();
        }
    }

    let deleter_root = root.clone();
    let deleter = std::thread::spawn(move || {
        for d in 0..20 {
            let dir = deleter_root.join(format!("d{d}"));
            if d % 2 == 0 {
                for f in 0..50 {
                    let _ = fs::remove_file(dir.join(format!("f{f}.bin")));
                }
            } else {
                let _ = fs::remove_dir_all(&dir);
            }
        }
    });

    let result = scan(
        &LocalBackend::new(),
        root.to_str().unwrap(),
        DEFAULT_MAX_CONCURRENT_LISTS,
    )
    .await;
    deleter.join().unwrap();
    let dirs = result.unwrap();
    assert!(dirs.contains_key(""));
}
