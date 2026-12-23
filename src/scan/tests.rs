use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use super::*;
use crate::Listing;
use crate::test_utils::{expected, meta, meta_with_times, ts};

struct FakeBackend(HashMap<&'static str, Listing>);

impl Backend for FakeBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        Ok(self.0[dir].clone())
    }
}

fn listing(subdirs: &[&str], files: DirMetadata) -> Listing {
    Listing {
        subdirs: subdirs.iter().map(|s| (*s).to_owned()).collect(),
        files,
        ..Default::default()
    }
}

#[tokio::test]
async fn nested_dirs_roll_up_to_all_ancestors() {
    let backend = FakeBackend(HashMap::from([
        ("/data", listing(&["/data/a", "/data/empty"], meta(1, 2))),
        ("/data/a", listing(&["/data/a/b", "/data/a/c"], meta(3, 1))),
        ("/data/a/b", listing(&[], meta(120, 2))),
        ("/data/a/c", listing(&[], meta(7, 1))),
        ("/data/empty", listing(&[], meta(0, 0))),
    ]));
    assert_eq!(
        scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta(131, 6)),
            ("a", meta(130, 4)),
            ("a/b", meta(120, 2)),
            ("a/c", meta(7, 1)),
            ("empty", meta(0, 0)),
        ])
    );
}

#[derive(Default)]
struct CountingBackend {
    subdirs: usize,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
}

impl Backend for CountingBackend {
    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(n, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let subdirs = if dir == "/" {
            (0..self.subdirs).map(|i| format!("/{i}")).collect()
        } else {
            Vec::new()
        };
        Ok(Listing {
            subdirs,
            files: meta(1, 1),
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn lists_at_most_max_concurrent_dirs_at_once() {
    for (limit, want) in [(3, 3), (1, 1), (0, 1)] {
        let backend = CountingBackend {
            subdirs: 10,
            ..Default::default()
        };
        let dirs = scan(&backend, "/", limit).await.unwrap();
        assert_eq!(dirs[""], meta(11, 11));
        assert_eq!(backend.peak_in_flight.load(Ordering::SeqCst), want);
    }
}

#[test]
fn scan_is_send() {
    fn assert_send(_: impl Send) {}
    assert_send(scan(&CountingBackend::default(), "/", 1));
}

#[tokio::test]
async fn timestamps_roll_up_from_descendants() {
    let backend = FakeBackend(HashMap::from([
        (
            "/data",
            listing(
                &["/data/a", "/data/empty"],
                meta_with_times(1, 1, Some(50), Some(60)),
            ),
        ),
        (
            "/data/a",
            listing(&["/data/a/b"], meta_with_times(2, 1, Some(30), Some(70))),
        ),
        (
            "/data/a/b",
            listing(&[], meta_with_times(3, 1, Some(10), Some(100))),
        ),
        ("/data/empty", listing(&[], meta(0, 0))),
    ]));

    assert_eq!(
        scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta_with_times(6, 3, Some(10), Some(100))),
            ("a", meta_with_times(5, 2, Some(10), Some(100))),
            ("a/b", meta_with_times(3, 1, Some(10), Some(100))),
            ("empty", meta(0, 0)),
        ])
    );
}

#[tokio::test]
async fn own_dir_timestamps_take_precedence_over_descendants() {
    let backend = FakeBackend(HashMap::from([
        (
            "/data",
            Listing {
                subdirs: vec!["/data/a".to_owned()],
                files: meta_with_times(1, 1, Some(1), Some(999)),
                created_at: Some(ts(50)),
                modified_at: Some(ts(60)),
            },
        ),
        (
            "/data/a",
            Listing {
                subdirs: vec!["/data/a/b".to_owned()],
                files: meta_with_times(2, 1, Some(2), Some(888)),
                created_at: Some(ts(70)),
                modified_at: Some(ts(80)),
            },
        ),
        (
            "/data/a/b",
            Listing {
                subdirs: Vec::new(),
                files: meta_with_times(3, 1, Some(3), Some(777)),
                created_at: Some(ts(90)),
                modified_at: Some(ts(100)),
            },
        ),
    ]));

    assert_eq!(
        scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta_with_times(6, 3, Some(50), Some(60))),
            ("a", meta_with_times(5, 2, Some(70), Some(80))),
            ("a/b", meta_with_times(3, 1, Some(90), Some(100))),
        ])
    );
}

struct TrackingBackend {
    entries: HashMap<&'static str, Listing>,
    listed: std::sync::Mutex<Vec<String>>,
}

impl TrackingBackend {
    fn new(entries: HashMap<&'static str, Listing>) -> Self {
        Self {
            entries,
            listed: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn take_listed(&self) -> Vec<String> {
        let mut v = std::mem::take(&mut *self.listed.lock().unwrap());
        v.sort();
        v
    }
}

impl Backend for TrackingBackend {
    async fn dir_modified_at(&self, dir: &str) -> Result<Option<SystemTime>> {
        Ok(self.entries[dir].modified_at)
    }

    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        self.listed.lock().unwrap().push(dir.to_owned());
        Ok(self.entries[dir].clone())
    }
}

#[tokio::test]
async fn cache_prunes_unchanged_subtrees_and_rescans_changed_ones() {
    let entries = HashMap::from([
        (
            "/data",
            Listing {
                subdirs: vec!["/data/a".to_owned(), "/data/c".to_owned()],
                files: meta(1, 1),
                created_at: Some(ts(10)),
                modified_at: Some(ts(100)),
            },
        ),
        (
            "/data/a",
            Listing {
                subdirs: vec!["/data/a/b".to_owned()],
                files: meta(2, 1),
                created_at: Some(ts(20)),
                modified_at: Some(ts(200)),
            },
        ),
        (
            "/data/a/b",
            Listing {
                subdirs: Vec::new(),
                files: meta(30, 1),
                created_at: Some(ts(30)),
                modified_at: Some(ts(300)),
            },
        ),
        (
            "/data/c",
            Listing {
                subdirs: Vec::new(),
                files: meta(4, 1),
                created_at: Some(ts(40)),
                modified_at: Some(ts(400)),
            },
        ),
    ]);
    let initial = TrackingBackend::new(entries.clone());

    let first = scan(&initial, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    assert_eq!(
        initial.take_listed(),
        vec!["/data", "/data/a", "/data/a/b", "/data/c"]
    );

    // Unchanged tree: root hits cache immediately, zero list_dir calls.
    let cached_all = scan_with_cache(&initial, "/data", DEFAULT_MAX_CONCURRENT_LISTS, &first)
        .await
        .unwrap();
    assert_eq!(cached_all, first);
    assert!(initial.take_listed().is_empty());

    // Mutate `/data` and `/data/c`, leaving `/data/a` (and `/data/a/b`) unchanged.
    let mut updated_entries = entries;
    updated_entries.get_mut("/data").unwrap().modified_at = Some(ts(101));
    let c = updated_entries.get_mut("/data/c").unwrap();
    c.files = meta(44, 2);
    c.modified_at = Some(ts(401));
    let updated = TrackingBackend::new(updated_entries);

    let second = scan_with_cache(&updated, "/data", DEFAULT_MAX_CONCURRENT_LISTS, &first)
        .await
        .unwrap();
    // Only `/data` and `/data/c` were listed; `/data/a` and `/data/a/b` were pruned.
    assert_eq!(updated.take_listed(), vec!["/data", "/data/c"]);
    assert_eq!(
        second,
        expected(&[
            ("", meta_with_times(77, 5, Some(10), Some(101))),
            ("a", meta_with_times(32, 2, Some(20), Some(200))),
            ("a/b", meta_with_times(30, 1, Some(30), Some(300))),
            ("c", meta_with_times(44, 2, Some(40), Some(401))),
        ])
    );
}

async fn scan_listings(
    backend: &impl Backend,
    listings: &HashMap<String, Listing>,
) -> (HashMap<String, DirMetadata>, HashMap<String, Listing>) {
    let mut dirs = HashMap::new();
    let mut next_listings = HashMap::new();
    scan_stream_with_listings(
        backend,
        "/data",
        DEFAULT_MAX_CONCURRENT_LISTS,
        listings,
        |key: String, meta, listing| {
            next_listings.insert(key.clone(), listing);
            dirs.insert(key, meta);
            std::future::ready(Ok(()))
        },
        |_, listing| listing.clone(),
    )
    .await
    .unwrap();
    (dirs, next_listings)
}

#[tokio::test]
async fn listing_cache_skips_unchanged_dirs_but_still_visits_their_subdirs() {
    let dir = |subdirs: &[&str], files, mtime| Listing {
        modified_at: Some(ts(mtime)),
        ..listing(subdirs, files)
    };
    let entries = HashMap::from([
        ("/data", dir(&["/data/a", "/data/c"], meta(1, 1), 100)),
        ("/data/a", dir(&["/data/a/b"], meta(2, 1), 200)),
        ("/data/a/b", dir(&[], meta(30, 1), 300)),
        ("/data/c", dir(&[], meta(4, 1), 400)),
    ]);
    let initial = TrackingBackend::new(entries.clone());

    let (first, listings) = scan_listings(&initial, &HashMap::new()).await;
    assert_eq!(
        initial.take_listed(),
        vec!["/data", "/data/a", "/data/a/b", "/data/c"]
    );

    let (unchanged, reused) = scan_listings(&initial, &listings).await;
    assert_eq!(unchanged, first);
    assert_eq!(reused.len(), listings.len());
    assert!(initial.take_listed().is_empty());

    // A file added deep under `/data/a` leaves the `mtime` of `/data` and
    // `/data/a` unchanged.
    let mut updated_entries = entries;
    updated_entries.insert("/data/a/b", dir(&[], meta(330, 2), 301));
    let updated = TrackingBackend::new(updated_entries);

    let (second, _) = scan_listings(&updated, &listings).await;
    assert_eq!(updated.take_listed(), vec!["/data/a/b"]);
    assert_eq!(second[""], meta_with_times(337, 5, None, Some(100)));
    assert_eq!(second["a"], meta_with_times(332, 3, None, Some(200)));
    assert_eq!(second["a/b"], meta_with_times(330, 2, None, Some(301)));
}

#[tokio::test]
async fn scan_stream_emits_bottom_up_and_returns_root_meta() {
    let backend = FakeBackend(HashMap::from([
        ("/data", listing(&["/data/a", "/data/empty"], meta(1, 2))),
        ("/data/a", listing(&["/data/a/b", "/data/a/c"], meta(3, 1))),
        ("/data/a/b", listing(&[], meta(120, 2))),
        ("/data/a/c", listing(&[], meta(7, 1))),
        ("/data/empty", listing(&[], meta(0, 0))),
    ]));

    let mut order = Vec::new();
    let mut seen = HashMap::new();
    let root_meta = scan_stream(&backend, "/data", 1, None, |key, m| {
        order.push(key.clone());
        seen.insert(key, m);
        std::future::ready(Ok(()))
    })
    .await
    .unwrap();

    assert_eq!(root_meta, meta(131, 6));
    assert_eq!(
        seen,
        expected(&[
            ("", meta(131, 6)),
            ("a", meta(130, 4)),
            ("a/b", meta(120, 2)),
            ("a/c", meta(7, 1)),
            ("empty", meta(0, 0)),
        ])
    );
    // Children are emitted before their parents; root is always last.
    let pos = |k: &str| order.iter().position(|x| x == k).unwrap();
    more_asserts::assert_lt!(pos("a/b"), pos("a"));
    more_asserts::assert_lt!(pos("a/c"), pos("a"));
    more_asserts::assert_lt!(pos("a"), pos(""));
    more_asserts::assert_lt!(pos("empty"), pos(""));
}

#[tokio::test]
async fn scan_stream_stops_early_on_callback_error() {
    let backend = TrackingBackend::new(HashMap::from([
        ("/data", listing(&["/data/a", "/data/b"], meta(1, 1))),
        ("/data/a", listing(&[], meta(2, 1))),
        ("/data/b", listing(&["/data/b/c"], meta(3, 1))),
        ("/data/b/c", listing(&[], meta(4, 1))),
    ]));

    let err = scan_stream(&backend, "/data", 1, None, |key, _| {
        let res = if key == "a" {
            Err(crate::Error::callback("stop"))
        } else {
            Ok(())
        };
        std::future::ready(res)
    })
    .await
    .unwrap_err();

    assert!(matches!(err, crate::Error::Callback(_)));
    // Traversal stopped after `"a"` without listing `/data/b` or `/data/b/c`.
    assert_eq!(backend.take_listed(), vec!["/data", "/data/a"]);
}

#[test]
fn scan_stream_is_send() {
    fn assert_send(_: impl Send) {}
    assert_send(scan_stream(
        &CountingBackend::default(),
        "/",
        1,
        None,
        |_, _| std::future::ready(Ok(())),
    ));
}

#[tokio::test]
async fn cache_preserves_size_percentiles_when_pruning_subtrees() {
    use crate::test_utils::meta_from_sizes;

    let entries = HashMap::from([
        (
            "/data",
            Listing {
                subdirs: vec!["/data/a".to_owned(), "/data/b".to_owned()],
                files: meta_from_sizes(&[10]),
                created_at: Some(ts(1)),
                modified_at: Some(ts(100)),
            },
        ),
        (
            "/data/a",
            Listing {
                subdirs: Vec::new(),
                files: meta_from_sizes(&[20, 30, 40, 50]),
                created_at: Some(ts(2)),
                modified_at: Some(ts(200)),
            },
        ),
        (
            "/data/b",
            Listing {
                subdirs: Vec::new(),
                files: meta_from_sizes(&[60, 70, 80, 90, 100]),
                created_at: Some(ts(3)),
                modified_at: Some(ts(300)),
            },
        ),
    ]);

    let initial = TrackingBackend::new(entries.clone());
    let first = scan(&initial, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();

    // Mutate `/data` and `/data/b` while keeping `/data/a` cached.
    let mut updated_entries = entries;
    updated_entries.get_mut("/data").unwrap().modified_at = Some(ts(101));
    let b = updated_entries.get_mut("/data/b").unwrap();
    b.files = meta_from_sizes(&[60, 70, 80, 90, 200]);
    b.modified_at = Some(ts(301));
    let updated = TrackingBackend::new(updated_entries);

    let second = scan_with_cache(&updated, "/data", DEFAULT_MAX_CONCURRENT_LISTS, &first)
        .await
        .unwrap();
    assert_eq!(updated.take_listed(), vec!["/data", "/data/b"]);
    assert_eq!(
        second["a"].size_percentiles(),
        first["a"].size_percentiles()
    );
    assert_eq!(
        second[""].size_percentiles(),
        Some(crate::SizePercentiles {
            p50: 50,
            p75: 80,
            p90: 90,
            p99: 200,
            p100: 200,
        })
    );
}

struct FallibleBackend {
    entries: HashMap<&'static str, std::result::Result<Listing, fn() -> std::io::Error>>,
    mtime_errors: HashMap<&'static str, fn() -> std::io::Error>,
}

impl Backend for FallibleBackend {
    async fn dir_modified_at(&self, dir: &str) -> Result<Option<SystemTime>> {
        if let Some(mk_err) = self.mtime_errors.get(dir) {
            return Err(crate::Error::Io {
                path: dir.into(),
                source: mk_err(),
            });
        }
        match self.entries.get(dir) {
            Some(Ok(listing)) => Ok(listing.modified_at),
            Some(Err(mk_err)) => Err(crate::Error::Io {
                path: dir.into(),
                source: mk_err(),
            }),
            None => Err(crate::Error::Io {
                path: dir.into(),
                source: std::io::Error::from(std::io::ErrorKind::NotFound),
            }),
        }
    }

    async fn list_dir(&self, dir: &str) -> Result<Listing> {
        match self.entries.get(dir) {
            Some(Ok(listing)) => Ok(listing.clone()),
            Some(Err(mk_err)) => Err(crate::Error::Io {
                path: dir.into(),
                source: mk_err(),
            }),
            None => Err(crate::Error::Io {
                path: dir.into(),
                source: std::io::Error::from(std::io::ErrorKind::NotFound),
            }),
        }
    }
}

fn not_found_err() -> std::io::Error {
    std::io::Error::from(std::io::ErrorKind::NotFound)
}

fn stale_err() -> std::io::Error {
    #[cfg(target_os = "linux")]
    let raw = 116;
    #[cfg(not(target_os = "linux"))]
    let raw = 70;
    std::io::Error::from_raw_os_error(raw)
}

fn permission_denied_err() -> std::io::Error {
    std::io::Error::from(std::io::ErrorKind::PermissionDenied)
}

#[tokio::test]
async fn vanished_subdirs_are_skipped_without_failing_scan() {
    let backend = FallibleBackend {
        entries: HashMap::from([
            (
                "/data",
                Ok(listing(
                    &["/data/a", "/data/gone", "/data/stale"],
                    meta(10, 1),
                )),
            ),
            ("/data/a", Ok(listing(&[], meta(20, 2)))),
            ("/data/gone", Err(not_found_err as fn() -> std::io::Error)),
            ("/data/stale", Err(stale_err as fn() -> std::io::Error)),
        ]),
        mtime_errors: HashMap::new(),
    };

    let dirs = scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    assert_eq!(dirs, expected(&[("", meta(30, 3)), ("a", meta(20, 2))]));
}

#[tokio::test]
async fn vanished_only_child_propagates_completion_up_ancestor_chain() {
    let backend = FallibleBackend {
        entries: HashMap::from([
            ("/data", Ok(listing(&["/data/a"], meta(1, 1)))),
            ("/data/a", Ok(listing(&["/data/a/b"], meta(2, 1)))),
            ("/data/a/b", Err(not_found_err as fn() -> std::io::Error)),
        ]),
        mtime_errors: HashMap::new(),
    };

    let mut order = Vec::new();
    let root_meta = scan_stream(&backend, "/data", 1, None, |key, _| {
        order.push(key);
        std::future::ready(Ok(()))
    })
    .await
    .unwrap();
    assert_eq!(root_meta, meta(3, 2));
    assert_eq!(order, vec!["a", ""]);
}

#[tokio::test]
async fn vanished_cached_subdir_is_skipped_in_listing_cache_scan() {
    let dir = |subdirs: &[&str], files, mtime| Listing {
        modified_at: Some(ts(mtime)),
        ..listing(subdirs, files)
    };
    let initial = TrackingBackend::new(HashMap::from([
        ("/data", dir(&["/data/a", "/data/gone"], meta(1, 1), 100)),
        ("/data/a", dir(&[], meta(2, 1), 200)),
        ("/data/gone", dir(&[], meta(30, 1), 300)),
    ]));
    let (_, prev_listings) = scan_listings(&initial, &HashMap::new()).await;

    // `/data` still hits its cached listing, so `/data/gone` is queued, then
    // fails `dir_modified_at` with `NotFound` because it was deleted.
    let updated = FallibleBackend {
        entries: HashMap::from([
            (
                "/data",
                Ok(dir(&["/data/a", "/data/gone"], meta(1, 1), 100)),
            ),
            ("/data/a", Ok(dir(&[], meta(2, 1), 200))),
        ]),
        mtime_errors: HashMap::from([("/data/gone", not_found_err as fn() -> std::io::Error)]),
    };

    let (dirs, next_listings) = scan_listings(&updated, &prev_listings).await;
    assert_eq!(
        dirs,
        expected(&[
            ("", meta_with_times(3, 2, None, Some(100))),
            ("a", meta_with_times(2, 1, None, Some(200))),
        ])
    );
    assert!(!next_listings.contains_key("gone"));
}

#[tokio::test]
async fn non_vanished_subdir_error_still_fails_scan() {
    let backend = FallibleBackend {
        entries: HashMap::from([
            ("/data", Ok(listing(&["/data/denied"], meta(1, 1)))),
            (
                "/data/denied",
                Err(permission_denied_err as fn() -> std::io::Error),
            ),
        ]),
        mtime_errors: HashMap::new(),
    };

    let err = scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::Error::Io { ref source, .. }
            if source.kind() == std::io::ErrorKind::PermissionDenied
    ));
}

#[tokio::test]
async fn vanished_root_still_fails_scan() {
    let backend = FallibleBackend {
        entries: HashMap::from([("/data", Err(not_found_err as fn() -> std::io::Error))]),
        mtime_errors: HashMap::new(),
    };

    let err = scan(&backend, "/data", DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::Error::Io { ref source, .. }
            if source.kind() == std::io::ErrorKind::NotFound
    ));
}
