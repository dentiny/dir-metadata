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
        scan(&b, &root, DEFAULT_MAX_CONCURRENT_LISTS).await.unwrap(),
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
async fn hierarchical_mode_matches_flat_with_filter_and_streaming() {
    let b = backend(&[
        ("warehouse/a/b/c.parquet", 100),
        ("warehouse/a/skip.tmp", 999),
        ("warehouse/a/skip_dir/nested.parquet", 400),
        ("warehouse/d.parquet", 20),
        ("other/z", 999),
    ])
    .await
    .with_filter(|url| !url.ends_with(".tmp") && !url.ends_with("/skip_dir"));

    assert_eq!(b.listing_mode(), ListingMode::Flat);
    let hier = b.clone().with_listing_mode(ListingMode::Hierarchical);
    assert_eq!(hier.listing_mode(), ListingMode::Hierarchical);

    let sub = format!("{}/warehouse/", b.root());
    let flat_res = scan(&b, &sub, DEFAULT_MAX_CONCURRENT_LISTS).await.unwrap();

    let mut order = Vec::new();
    let mut seen = HashMap::new();
    let root_meta = scan_stream(&hier, &sub, 2, None, |key, m| {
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
}

#[test]
fn trailing_slash_boundary_strictly_separates_siblings() {
    let mut prefixes = ["zw/a!/", "zw/a-b/", "zw/a/", "zw/a0/", "zw/a00/", "zw/b/"];
    prefixes.sort_unstable();
    for pair in prefixes.windows(2) {
        let (prev, next) = (pair[0], pair[1]);
        let boundary = replace_trailing_slash_with_zero(prev);
        let sample_prev_key = format!("{prev}file.bin");
        let sample_next_key = format!("{next}file.bin");
        assert!(sample_prev_key < boundary);
        assert!(boundary.as_str() < next);
        assert!(sample_next_key > boundary);
    }
}

#[tokio::test]
async fn hybrid_mode_matches_flat_with_filter_and_range_coalescing() {
    let mut objects: Vec<(String, usize)> = vec![
        ("warehouse/root.bin".into(), 7),
        ("warehouse/zw/direct_a.bin".into(), 11),
        ("warehouse/zw/direct_m.bin".into(), 13),
        ("warehouse/zw/direct_z.bin".into(), 17),
        ("warehouse/zw/skip.tmp".into(), 999),
        ("warehouse/zw/skip_dir/nested.bin".into(), 400),
        ("warehouse/zw/a-b/x.bin".into(), 19),
        ("warehouse/zw/a/y.bin".into(), 23),
        ("warehouse/zw/a0/z.bin".into(), 29),
        ("warehouse/zw/deep/l2/l3/l4/leaf.bin".into(), 31),
        ("warehouse/single/only.bin".into(), 37),
        ("other/z".into(), 999),
    ];
    for i in 0..90usize {
        objects.push((format!("warehouse/zw/run_{i:03}/step_0/frame.png"), 10 + i));
        objects.push((format!("warehouse/zw/run_{i:03}/step_1/frame.png"), 20 + i));
    }
    let obj_refs: Vec<(&str, usize)> = objects.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&obj_refs)
        .await
        .with_filter(|url| !url.ends_with(".tmp") && !url.ends_with("/skip_dir"));
    let sub = format!("{}/warehouse/", base.root());

    let flat_res = scan(&base, &sub, DEFAULT_MAX_CONCURRENT_LISTS)
        .await
        .unwrap();
    let hier_res = scan(
        &base.clone().with_listing_mode(ListingMode::Hierarchical),
        &sub,
        8,
    )
    .await
    .unwrap();
    let hybrid_res = scan(
        &base.clone().with_listing_mode(ListingMode::Hybrid),
        &sub,
        8,
    )
    .await
    .unwrap();

    assert_eq!(flat_res, hier_res);
    assert_eq!(flat_res, hybrid_res);

    // Exercise range coalescing (start_after + end_exclusive) end-to-end.
    let mut order = Vec::new();
    let mut range_out = HashMap::new();
    let config = ShardPlanConfig {
        max_expand_depth: 2,
        max_expand_children_per_dir: 10,
        max_total_expand_calls: 64,
        coalesce_ranges: true,
        dynamic_tail_split: true,
        dynamic_split_min_entries: 8,
        force_range_coalescing: true,
        force_dynamic_tail_split: true,
        max_probe_entries_override: None,
    };
    let root_meta = base
        .scan_sharded(&sub, 4, config, |key, meta| {
            order.push(key.clone());
            assert!(range_out.insert(key, meta).is_none(), "duplicate dir");
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

    assert_eq!(range_out, flat_res);
    assert_eq!(root_meta, flat_res[""]);
    assert_eq!(order.last().map(String::as_str), Some(""));
}

#[tokio::test]
async fn hybrid_handles_empty_bucket_and_root_files_only() {
    let empty = backend(&[]).await.with_listing_mode(ListingMode::Hybrid);
    assert_eq!(
        scan(&empty, empty.root(), 4).await.unwrap(),
        expected(&[("", meta_from_sizes(&[]))])
    );

    let flat = backend(&[("a.bin", 12), ("b.bin", 30)])
        .await
        .with_listing_mode(ListingMode::Hybrid);
    assert_eq!(
        scan(&flat, flat.root(), 4).await.unwrap(),
        expected(&[("", meta_from_sizes(&[12, 30]))])
    );
}

#[tokio::test]
async fn shared_concurrency_limiter_works_across_modes() {
    let limiter = Arc::new(Semaphore::new(2));
    for mode in [
        ListingMode::Flat,
        ListingMode::Hierarchical,
        ListingMode::Hybrid,
    ] {
        let b1 = backend(&[("a/1", 10), ("b/2", 20)])
            .await
            .with_listing_mode(mode)
            .with_concurrency_limiter(Arc::clone(&limiter));
        let b2 = backend(&[("c/3", 30), ("d/4", 40)])
            .await
            .with_listing_mode(mode)
            .with_concurrency_limiter(Arc::clone(&limiter));
        let (r1, r2) = tokio::try_join!(scan(&b1, b1.root(), 4), scan(&b2, b2.root(), 4)).unwrap();
        assert_eq!(r1[""].total_size, 30);
        assert_eq!(r2[""].total_size, 70);
    }
    assert_eq!(limiter.available_permits(), 2);
}

fn assert_bottom_up_order(order: &[String]) {
    let pos: HashMap<&str, usize> = order
        .iter()
        .enumerate()
        .map(|(i, k)| (k.as_str(), i))
        .collect();
    for key in order {
        if key.is_empty() {
            continue;
        }
        let parent = key.rsplit_once('/').map_or("", |(p, _)| p);
        assert!(
            pos[key.as_str()] < pos[parent],
            "expected child '{key}' before parent '{parent}'"
        );
    }
    assert_eq!(order.last().map(String::as_str), Some(""));
}

/// Asserts two directory metadata maps match exactly on all deterministic
/// fields and exact KLL sketches (<= 200 items), and match on KLL weight and
/// min/max bounds when a directory exceeds KLL's exact capacity (k = 200,
/// where parallel merge order can compact different random samples).
fn assert_dir_maps_match(
    actual: &HashMap<String, DirMetadata>,
    expected: &HashMap<String, DirMetadata>,
) {
    assert_eq!(actual.len(), expected.len(), "directory count mismatch");
    for (key, exp) in expected {
        let act = actual
            .get(key)
            .unwrap_or_else(|| panic!("missing dir '{key}'"));
        assert_eq!(
            act.total_size, exp.total_size,
            "total_size mismatch at '{key}'"
        );
        assert_eq!(
            act.file_count, exp.file_count,
            "file_count mismatch at '{key}'"
        );
        assert_eq!(
            act.created_at, exp.created_at,
            "created_at mismatch at '{key}'"
        );
        assert_eq!(
            act.modified_at, exp.modified_at,
            "modified_at mismatch at '{key}'"
        );
        assert_eq!(
            act.oldest_file_modified_at, exp.oldest_file_modified_at,
            "oldest_file_modified_at mismatch at '{key}'"
        );
        assert_eq!(
            act.latest_file_modified_at, exp.latest_file_modified_at,
            "latest_file_modified_at mismatch at '{key}'"
        );
        if exp.file_count <= 200 {
            assert_eq!(act, exp, "metadata mismatch at '{key}'");
        } else {
            assert_eq!(
                act.size_percentiles().map(|p| p.p100),
                exp.size_percentiles().map(|p| p.p100),
                "p100 mismatch at '{key}'"
            );
        }
    }
}

#[tokio::test]
async fn dynamic_tail_split_matches_flat_on_deep_skewed_tree() {
    // One tiny sibling finishes immediately; the other branch has a
    // single-child chain (deep/only_child/...) that explodes below
    // max_expand_depth=1.
    let mut files = vec![("tiny/a.bin".to_string(), 7usize)];
    for b in 0..16usize {
        files.push((format!("deep/only_child/b_{b:02}/direct.bin"), 10 + b));
        for s in 0..4usize {
            for f in 0..5usize {
                files.push((
                    format!("deep/only_child/b_{b:02}/s_{s:02}/f_{f}.bin"),
                    b * 100 + s * 10 + f + 1,
                ));
            }
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await;
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    for force_coalesce in [false, true] {
        let mut order = Vec::new();
        let mut split_out = HashMap::new();
        let config = ShardPlanConfig {
            max_expand_depth: 1,
            max_expand_children_per_dir: 0,
            max_total_expand_calls: 1,
            coalesce_ranges: true,
            dynamic_tail_split: true,
            dynamic_split_min_entries: 4,
            force_range_coalescing: force_coalesce,
            force_dynamic_tail_split: true,
            max_probe_entries_override: None,
        };
        let root_meta = base
            .scan_sharded(&root, 8, config, |key, meta| {
                order.push(key.clone());
                assert!(
                    split_out.insert(key, meta).is_none(),
                    "duplicate dir (force_coalesce={force_coalesce})"
                );
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();

        assert_dir_maps_match(&split_out, &flat_res);
        assert_eq!(root_meta, split_out[""]);
        assert_bottom_up_order(&order);
    }
}

#[tokio::test]
async fn dynamic_tail_split_coalesced_range_and_boundary_filenames() {
    // Exercise splitting a coalesced range shard (spawning S_tail) with
    // pathological direct filenames equal to `C_end` (`sub_000`) and `D_end`
    // (`part_000`) alongside directories `sub_00/` and `part_00/`.
    let mut files = Vec::new();
    for p in 0..10usize {
        // Direct file literally named `part_{p:02}0` (= replace_trailing_slash_with_zero("part_{p:02}/")).
        files.push((format!("root_sub/part_{p:02}0"), 111 + p));
        for s in 0..8usize {
            // Direct file literally named `sub_{s:02}0` (= replace_trailing_slash_with_zero("sub_{s:02}/")).
            files.push((
                format!("root_sub/part_{p:02}/sub_{s:02}0"),
                222 + (p * 10 + s),
            ));
            for f in 0..4usize {
                files.push((
                    format!("root_sub/part_{p:02}/sub_{s:02}/item_{f}.dat"),
                    p * 100 + s * 10 + f + 1,
                ));
            }
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await;
    let sub = format!("{}/root_sub", base.root());

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &sub, 4)
        .await
        .unwrap();

    let mut order = Vec::new();
    let mut split_out = HashMap::new();
    let config = ShardPlanConfig {
        max_expand_depth: 1,
        max_expand_children_per_dir: 0,
        max_total_expand_calls: 1,
        coalesce_ranges: true,
        dynamic_tail_split: true,
        dynamic_split_min_entries: 3,
        force_range_coalescing: true,
        force_dynamic_tail_split: true,
        max_probe_entries_override: None,
    };
    let root_meta = base
        .scan_sharded(&sub, 6, config, |key, meta| {
            order.push(key.clone());
            assert!(split_out.insert(key, meta).is_none(), "duplicate dir");
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

    assert_dir_maps_match(&split_out, &flat_res);
    assert_eq!(root_meta, split_out[""]);
    assert_bottom_up_order(&order);
}

#[tokio::test]
async fn dynamic_tail_split_respects_max_depth() {
    // Deep skewed tree with max_depth=2 forces dynamic tail-splitting when
    // `shard.stack.len() <= 1` and when `shard.stack.is_empty()`.
    let mut files = vec![("small/x.bin".to_string(), 5usize)];
    for a in 0..3usize {
        for b in 0..6usize {
            for c in 0..6usize {
                for f in 0..4usize {
                    files.push((
                        format!("heavy/a_{a:02}/b_{b:02}/c_{c:02}/f_{f}.bin"),
                        a * 1000 + b * 100 + c * 10 + f + 1,
                    ));
                }
            }
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await.with_max_depth(Some(2));
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    for force_coalesce in [false, true] {
        let mut order = Vec::new();
        let mut split_out = HashMap::new();
        let config = ShardPlanConfig {
            max_expand_depth: 1,
            max_expand_children_per_dir: 0,
            max_total_expand_calls: 1,
            coalesce_ranges: true,
            dynamic_tail_split: true,
            dynamic_split_min_entries: 4,
            force_range_coalescing: force_coalesce,
            force_dynamic_tail_split: true,
            max_probe_entries_override: None,
        };
        let root_meta = base
            .scan_sharded(&root, 8, config, |key, meta| {
                order.push(key.clone());
                assert!(
                    split_out.insert(key, meta).is_none(),
                    "duplicate dir (force_coalesce={force_coalesce})"
                );
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();

        assert_dir_maps_match(&split_out, &flat_res);
        assert_eq!(root_meta, split_out[""]);
        assert_bottom_up_order(&order);
        assert!(split_out.keys().all(|k| path_depth(k) <= 2));
    }
}

#[tokio::test]
async fn dynamic_tail_split_handles_flat_leaf_and_entry_filter() {
    // Combine a wide flat leaf directory (direct files only) with a nested
    // subtree and a custom EntryFilter.
    let mut files = Vec::new();
    for i in 0..80usize {
        files.push((format!("flat_leaf/file_{i:03}.bin"), i + 1));
    }
    for s in 0..12usize {
        for f in 0..5usize {
            files.push((format!("nested/sub_{s:02}/f_{f}.bin"), s * 10 + f + 1));
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs)
        .await
        .with_filter(|url| !url.contains("sub_03") && !url.ends_with("f_2.bin"));
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    let mut order = Vec::new();
    let mut split_out = HashMap::new();
    let config = ShardPlanConfig {
        max_expand_depth: 1,
        max_expand_children_per_dir: 0,
        max_total_expand_calls: 1,
        coalesce_ranges: true,
        dynamic_tail_split: true,
        dynamic_split_min_entries: 4,
        force_range_coalescing: true,
        force_dynamic_tail_split: true,
        max_probe_entries_override: None,
    };
    let root_meta = base
        .scan_sharded(&root, 8, config, |key, meta| {
            order.push(key.clone());
            assert!(split_out.insert(key, meta).is_none(), "duplicate dir");
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

    assert_dir_maps_match(&split_out, &flat_res);
    assert_eq!(root_meta, split_out[""]);
    assert_bottom_up_order(&order);
}

#[tokio::test]
async fn filtered_tail_does_not_reopen_completed_directory() {
    let base = backend(&[("a/b/1", 1), ("a/b/2", 2), ("a/b/skip", 3)])
        .await
        .with_filter(|url| !url.ends_with("/skip"));
    let config = ShardPlanConfig {
        dynamic_tail_split: true,
        dynamic_split_min_entries: 3,
        force_dynamic_tail_split: true,
        ..ShardPlanConfig::FLAT
    };
    let mut dirs = Vec::new();
    let total = base
        .scan_sharded(base.root(), 4, config, |key, _| {
            dirs.push(key);
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();
    assert_eq!(dirs, ["a/b", "a", ""]);
    assert_eq!(total.file_count, 2);
}

#[tokio::test]
async fn slow_probe_does_not_stall_another_recursive_scan() {
    // The probe on a/ and the scan of b/ must both be polled to make progress.
    let op = Operator::new(Memory::default())
        .unwrap()
        .layer(TimestampLayer::rendezvous(("a/", false), ("b/", true)));
    for key in ["a/x/1", "a/x/2", "a/y/1", "b/1"] {
        op.write(key, "x").await.unwrap();
    }
    let permits = Arc::new(Semaphore::new(3));
    let base = ObjectStorageBackend::new(op).with_concurrency_limiter(permits.clone());
    let config = ShardPlanConfig {
        dynamic_tail_split: true,
        dynamic_split_min_entries: 2,
        force_dynamic_tail_split: true,
        ..ShardPlanConfig::FLAT
    };
    let scan = base.scan_sharded(base.root(), 3, config, |_, _| std::future::ready(Ok(())));
    let total = tokio::time::timeout(std::time::Duration::from_secs(3), scan)
        .await
        .expect("probe blocked the recursive scan")
        .unwrap();
    assert_eq!(total.file_count, 4);
    assert_eq!(permits.available_permits(), 3);
}

#[tokio::test]
async fn lexicographic_tail_split_handles_large_flat_leaf_directory() {
    // A single flat leaf directory with many direct files (including files
    // named identically to likely split boundaries like `part-1`, `part-01`)
    // triggers PromoteLex and subsequent SplitRange subdivisions.
    let mut files = vec![("tiny/x.bin".to_string(), 3usize)];
    for i in 0..250usize {
        files.push((format!("pretrain/flat_ds/part-{i:04}.parquet"), i + 10));
    }
    // Exact boundary filenames to verify inclusive/exclusive range partitioning.
    for exact in [
        "part-0", "part-1", "part-01", "part-02", "part-001", "part-002",
    ] {
        files.push((format!("pretrain/flat_ds/{exact}"), 777));
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await;
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    let mut order = Vec::new();
    let mut split_out = HashMap::new();
    let config = ShardPlanConfig {
        max_expand_depth: 1,
        max_expand_children_per_dir: 0,
        max_total_expand_calls: 1,
        coalesce_ranges: true,
        dynamic_tail_split: true,
        dynamic_split_min_entries: 5,
        force_range_coalescing: true,
        force_dynamic_tail_split: true,
        max_probe_entries_override: None,
    };
    let root_meta = base
        .scan_sharded(&root, 8, config, |key, meta| {
            order.push(key.clone());
            assert!(split_out.insert(key, meta).is_none(), "duplicate dir");
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

    assert_dir_maps_match(&split_out, &flat_res);
    assert_eq!(root_meta, split_out[""]);
    assert_bottom_up_order(&order);
}

#[tokio::test]
async fn lexicographic_tail_split_falls_back_when_probe_exceeds_budget() {
    // Wide directory whose shallow probe exceeds `max_probe_entries`, mixing
    // subdirectories, direct files, nested subtrees, and pathological boundary
    // filenames (`sub_000`, `wide0`).
    let mut files = vec![("small/a.bin".to_string(), 5usize)];
    files.push(("wide0".to_string(), 999));
    for s in 0..32usize {
        files.push((format!("wide/sub_{s:02}0"), 100 + s));
        files.push((format!("wide/direct_{s:02}.txt"), 200 + s));
        for f in 0..4usize {
            files.push((
                format!("wide/sub_{s:02}/nested_{f}/item_{f}.bin"),
                s * 10 + f + 1,
            ));
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await;
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    for force_coalesce in [false, true] {
        let mut order = Vec::new();
        let mut split_out = HashMap::new();
        let config = ShardPlanConfig {
            max_expand_depth: 1,
            max_expand_children_per_dir: 0,
            max_total_expand_calls: 1,
            coalesce_ranges: true,
            dynamic_tail_split: true,
            dynamic_split_min_entries: 4,
            force_range_coalescing: force_coalesce,
            force_dynamic_tail_split: true,
            max_probe_entries_override: Some(4),
        };
        let root_meta = base
            .scan_sharded(&root, 8, config, |key, meta| {
                order.push(key.clone());
                assert!(
                    split_out.insert(key, meta).is_none(),
                    "duplicate dir (force_coalesce={force_coalesce})"
                );
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();

        assert_dir_maps_match(&split_out, &flat_res);
        assert_eq!(root_meta, split_out[""]);
        assert_bottom_up_order(&order);
    }
}

#[tokio::test]
async fn lexicographic_tail_split_nested_with_filter_and_max_depth() {
    // Wide outer directory (exceeds probe budget -> PromoteLex) containing
    // wide inner subdirs (nested PromoteLex + PromoteDir), boundary files
    // (`chunk_030`), non-ASCII keys, an EntryFilter, and max_depth=2.
    let mut files = vec![
        ("tiny/x".to_string(), 1usize),
        ("outer/中文/文件.bin".to_string(), 42),
    ];
    for c in 0..20usize {
        files.push((format!("outer/chunk_{c:02}0"), 300 + c));
        for i in 0..12usize {
            files.push((
                format!("outer/chunk_{c:02}/leaf_{i:02}.dat"),
                c * 20 + i + 1,
            ));
        }
        for s in 0..3usize {
            files.push((
                format!("outer/chunk_{c:02}/deep_{s}/f.bin"),
                c * 100 + s + 1,
            ));
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs)
        .await
        .with_filter(|url| !url.contains("chunk_05") && !url.ends_with("leaf_03.dat"))
        .with_max_depth(Some(2));
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    let mut order = Vec::new();
    let mut split_out = HashMap::new();
    let config = ShardPlanConfig {
        max_expand_depth: 1,
        max_expand_children_per_dir: 0,
        max_total_expand_calls: 1,
        coalesce_ranges: true,
        dynamic_tail_split: true,
        dynamic_split_min_entries: 4,
        force_range_coalescing: true,
        force_dynamic_tail_split: true,
        max_probe_entries_override: Some(3),
    };
    let root_meta = base
        .scan_sharded(&root, 8, config, |key, meta| {
            order.push(key.clone());
            assert!(split_out.insert(key, meta).is_none(), "duplicate dir");
            std::future::ready(Ok(()))
        })
        .await
        .unwrap();

    assert_dir_maps_match(&split_out, &flat_res);
    assert_eq!(root_meta, split_out[""]);
    assert_bottom_up_order(&order);
    assert!(split_out.keys().all(|k| path_depth(k) <= 2));
}

#[tokio::test]
async fn phase1_overflow_at_root_and_depth1_hands_off_to_unified_splitter() {
    // Both root (depth 0) and a depth-1 directory exceed the shallow-list
    // entry budget, mixing flat direct files, subdirectories, and boundary
    // filenames (`dir_000`, `part-1`).
    let mut files = Vec::new();
    for i in 0..80usize {
        files.push((format!("part-{i:03}.parquet"), i + 1));
    }
    for exact in ["part-0", "part-1", "dir_000"] {
        files.push((exact.to_string(), 555));
    }
    for d in 0..12usize {
        for f in 0..8usize {
            files.push((format!("dir_{d:02}/item_{f:02}.bin"), d * 100 + f + 1));
        }
    }
    let refs: Vec<(&str, usize)> = files.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    let base = backend(&refs).await;
    let root = base.root().to_string();

    let flat_res = scan(&base.clone().with_listing_mode(ListingMode::Flat), &root, 4)
        .await
        .unwrap();

    // Test both bucket root (`""`) and a sub-prefix root (`dir_00/`).
    for (scan_root, expected_map) in [
        (root.clone(), flat_res),
        (
            format!("{root}/dir_00"),
            scan(
                &base.clone().with_listing_mode(ListingMode::Flat),
                &format!("{root}/dir_00"),
                4,
            )
            .await
            .unwrap(),
        ),
    ] {
        let mut order = Vec::new();
        let mut split_out = HashMap::new();
        let config = ShardPlanConfig {
            max_expand_depth: 3,
            max_expand_children_per_dir: 100,
            max_total_expand_calls: 100,
            coalesce_ranges: true,
            dynamic_tail_split: true,
            dynamic_split_min_entries: 4,
            force_range_coalescing: true,
            force_dynamic_tail_split: true,
            max_probe_entries_override: Some(3),
        };
        let root_meta = base
            .scan_sharded(&scan_root, 8, config, |key, meta| {
                order.push(key.clone());
                assert!(split_out.insert(key, meta).is_none(), "duplicate dir");
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();

        assert_dir_maps_match(&split_out, &expected_map);
        assert_eq!(root_meta, split_out[""]);
        assert_bottom_up_order(&order);
    }
}
