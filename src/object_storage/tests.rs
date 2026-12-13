use std::collections::HashMap;

use opendal::Operator;
use opendal::raw::Timestamp;
use opendal::services::Memory;

use super::timestamp_layer::TimestampLayer;
use super::*;
use crate::test_utils::{expected, meta_from_sizes, meta_from_sizes_with_times};
use crate::{DEFAULT_MAX_CONCURRENT_LISTS, scan, scan_stream};

async fn backend(objects: &[(&str, usize)]) -> ObjectStorageBackend {
    let op = Operator::new(Memory::default()).unwrap();
    for (path, size) in objects {
        op.write(path, vec![0u8; *size]).await.unwrap();
    }
    ObjectStorageBackend::new(op)
}

#[tokio::test]
async fn nested_objects_roll_up() {
    let b = backend(&[
        ("a/b/c.parquet", 100),
        ("a/d.parquet", 20),
        ("e.parquet", 3),
        ("foo/x", 1),
        ("foobar/y", 2),
    ])
    .await;
    assert_eq!(
        scan(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta_from_sizes(&[100, 20, 3, 1, 2])),
            ("a", meta_from_sizes(&[100, 20])),
            ("a/b", meta_from_sizes(&[100])),
            ("foo", meta_from_sizes(&[1])),
            ("foobar", meta_from_sizes(&[2])),
        ])
    );
}

#[tokio::test]
async fn sub_prefix_as_root() {
    let b = backend(&[("warehouse/t1/f", 7), ("warehouse/f", 1), ("other/f", 1000)]).await;
    let root = format!("{}/warehouse/", b.root());
    assert_eq!(
        scan(&b, &root, DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta_from_sizes(&[7, 1])),
            ("t1", meta_from_sizes(&[7]))
        ])
    );
}

#[tokio::test]
async fn path_outside_root_is_an_error() {
    let b = backend(&[]).await;
    let outside = format!("{}2/a", b.root());
    let err = scan(&b, &outside, DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));
}

#[tokio::test]
async fn aggregates_earliest_created_and_latest_modified() {
    let objects = [
        ("top.txt", 3usize, 50i64),
        ("a/b/c.parquet", 100, 10),
        ("a/b/d.parquet", 20, 40),
        ("a/e.parquet", 5, 90),
        ("other/f.parquet", 7, 120),
    ];
    let times: HashMap<String, Timestamp> = objects
        .iter()
        .map(|(p, _, s)| ((*p).to_owned(), Timestamp::from_second(*s).unwrap()))
        .collect();

    let op = Operator::new(Memory::default())
        .unwrap()
        .layer(TimestampLayer::new(times));
    for (path, size, _) in objects {
        op.write(path, vec![0u8; size]).await.unwrap();
    }
    let b = ObjectStorageBackend::new(op);

    assert_eq!(
        scan(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            (
                "",
                meta_from_sizes_with_times(&[3, 100, 20, 5, 7], Some(10), Some(120))
            ),
            (
                "a",
                meta_from_sizes_with_times(&[100, 20, 5], Some(10), Some(90))
            ),
            (
                "a/b",
                meta_from_sizes_with_times(&[100, 20], Some(10), Some(40))
            ),
            (
                "other",
                meta_from_sizes_with_times(&[7], Some(120), Some(120))
            ),
        ])
    );
}

#[tokio::test]
async fn scan_stream_emits_bottom_up_and_handles_shared_prefix_siblings() {
    let b = backend(&[
        ("a/b-2/f", 1),
        ("a/b/c/f", 10),
        ("a/b/f", 2),
        ("a/b0/f", 3),
        ("a/foo/x", 4),
        ("a/foobar/y", 5),
        ("top", 6),
    ])
    .await;

    let mut order = Vec::new();
    let mut seen = HashMap::new();
    let root_meta = scan_stream(&b, b.root(), 2, None, |key, m| {
        order.push(key.clone());
        seen.insert(key, m);
        std::future::ready(Ok(()))
    })
    .await
    .unwrap();

    assert_eq!(root_meta, meta_from_sizes(&[1, 10, 2, 3, 4, 5, 6]));
    assert_eq!(
        seen,
        expected(&[
            ("", meta_from_sizes(&[1, 10, 2, 3, 4, 5, 6])),
            ("a", meta_from_sizes(&[1, 10, 2, 3, 4, 5])),
            ("a/b-2", meta_from_sizes(&[1])),
            ("a/b", meta_from_sizes(&[10, 2])),
            ("a/b/c", meta_from_sizes(&[10])),
            ("a/b0", meta_from_sizes(&[3])),
            ("a/foo", meta_from_sizes(&[4])),
            ("a/foobar", meta_from_sizes(&[5])),
        ])
    );

    let pos = |k: &str| order.iter().position(|x| x == k).unwrap();
    more_asserts::assert_lt!(pos("a/b/c"), pos("a/b"));
    more_asserts::assert_lt!(pos("a/b"), pos("a"));
    more_asserts::assert_lt!(pos("a/b-2"), pos("a"));
    more_asserts::assert_lt!(pos("a/b0"), pos("a"));
    more_asserts::assert_lt!(pos("a/foo"), pos("a"));
    more_asserts::assert_lt!(pos("a/foobar"), pos("a"));
    more_asserts::assert_lt!(pos("a"), pos(""));
}

#[tokio::test]
async fn custom_filter_excludes_matching_objects_and_prefixes() {
    let b = backend(&[
        ("a/keep.parquet", 100),
        ("a/skip.tmp", 999),
        ("a/skip_dir/nested.parquet", 400),
        ("skip_dir/x.parquet", 500),
        ("top.tmp", 888),
        ("top.parquet", 7),
    ])
    .await
    .with_filter(|url| !url.ends_with(".tmp") && !url.ends_with("/skip_dir"));

    assert_eq!(
        scan(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
            .await
            .unwrap(),
        expected(&[
            ("", meta_from_sizes(&[100, 7])),
            ("a", meta_from_sizes(&[100]))
        ])
    );
}

#[tokio::test]
async fn scan_stream_stops_early_on_callback_error() {
    let b = backend(&[("a/b/f", 10), ("c/f", 20)]).await;
    let err = scan_stream(&b, b.root(), 1, None, |key, _| {
        let res = if key == "a/b" {
            Err(Error::callback("stop"))
        } else {
            Ok(())
        };
        std::future::ready(res)
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Callback(_)));
}

#[tokio::test]
async fn size_percentiles_roll_up_across_prefixes() {
    let b = backend(&[
        ("top", 10),
        ("a/f2", 20),
        ("a/f3", 30),
        ("a/b/f4", 40),
        ("a/b/f5", 50),
        ("a/b/f6", 60),
        ("a/b/f7", 70),
        ("a/b/f8", 80),
        ("a/b/f9", 90),
        ("a/b/f10", 100),
    ])
    .await;

    let dirs = scan(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();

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
        dirs["a"].size_percentiles(),
        Some(crate::SizePercentiles {
            p50: 60,
            p75: 80,
            p90: 100,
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
}

#[tokio::test]
async fn default_listing_mode_is_flat_and_can_switch_to_hierarchical() {
    let b = backend(&[]).await;
    assert_eq!(b.listing_mode(), ListingMode::Flat);
    let h = b.with_listing_mode(ListingMode::Hierarchical);
    assert_eq!(h.listing_mode(), ListingMode::Hierarchical);
}

#[tokio::test]
async fn hierarchical_mode_matches_flat_across_nested_prefixes_and_sub_root() {
    let b = backend(&[
        ("warehouse/a/b/c.parquet", 100),
        ("warehouse/a/d.parquet", 20),
        ("warehouse/e.parquet", 3),
        ("warehouse/foo/x", 1),
        ("warehouse/foobar/y", 2),
        ("other/z", 999),
    ])
    .await;

    let flat_root = scan(&b, b.root(), DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    let hier = b.clone().with_listing_mode(ListingMode::Hierarchical);
    let hier_root = scan(&hier, hier.root(), DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    assert_eq!(hier_root, flat_root);

    let sub = format!("{}/warehouse/", b.root());
    let flat_sub = scan(&b, &sub, DEFAULT_MAX_CONCURRENT_LISTS).await.unwrap();
    let hier_sub = scan(&hier, &sub, DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    assert_eq!(hier_sub, flat_sub);
}

#[tokio::test]
async fn hierarchical_mode_streams_bottom_up_with_timestamps_and_filter() {
    let objects = [
        ("top.txt", 3usize, 50i64),
        ("top.tmp", 999, 1),
        ("a/b/c.parquet", 100, 10),
        ("a/b/d.parquet", 20, 40),
        ("a/skip_dir/nested.parquet", 400, 5),
        ("a/e.parquet", 5, 90),
        ("other/f.parquet", 7, 120),
    ];
    let times: HashMap<String, Timestamp> = objects
        .iter()
        .map(|(p, _, s)| ((*p).to_owned(), Timestamp::from_second(*s).unwrap()))
        .collect();

    let op = Operator::new(Memory::default())
        .unwrap()
        .layer(TimestampLayer::new(times));
    for (path, size, _) in objects {
        op.write(path, vec![0u8; size]).await.unwrap();
    }
    let flat = ObjectStorageBackend::new(op)
        .with_filter(|url| !url.ends_with(".tmp") && !url.ends_with("/skip_dir"));
    let hier = flat.clone().with_listing_mode(ListingMode::Hierarchical);

    let flat_res = scan(&flat, flat.root(), 2).await.unwrap();

    let mut order = Vec::new();
    let mut seen = HashMap::new();
    let root_meta = scan_stream(&hier, hier.root(), 2, None, |key, m| {
        order.push(key.clone());
        seen.insert(key, m);
        std::future::ready(Ok(()))
    })
    .await
    .unwrap();

    assert_eq!(seen, flat_res);
    assert_eq!(root_meta, flat_res[""]);

    let pos = |k: &str| order.iter().position(|x| x == k).unwrap();
    more_asserts::assert_lt!(pos("a/b"), pos("a"));
    more_asserts::assert_lt!(pos("a"), pos(""));
    more_asserts::assert_lt!(pos("other"), pos(""));
}

#[tokio::test]
async fn hierarchical_mode_errors_on_path_outside_root_and_callback_error() {
    let b = backend(&[("a/b/f", 10), ("c/f", 20)])
        .await
        .with_listing_mode(ListingMode::Hierarchical);

    let outside = format!("{}2/a", b.root());
    let err = scan(&b, &outside, DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::PathOutsideRoot { path, .. } if path == outside));

    let err = scan_stream(&b, b.root(), 1, None, |key, _| {
        let res = if key == "a/b" {
            Err(Error::callback("stop"))
        } else {
            Ok(())
        };
        std::future::ready(res)
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Callback(_)));
}
