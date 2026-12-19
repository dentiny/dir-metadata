# dir-metadata

[![crates.io](https://img.shields.io/crates/v/dir-metadata.svg)](https://crates.io/crates/dir-metadata)
[![docs.rs](https://img.shields.io/docsrs/dir-metadata)](https://docs.rs/dir-metadata)

Recursively lists a directory, on the local filesystem or on object storage,
and reports the total size, file count, and timestamps of every directory under
it.

## Usage

```toml
[dependencies]
dir-metadata = "0.4"
```

### Local filesystem

```rust
use dir_metadata::{DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, scan};

let dirs = scan(&LocalBackend::new(), "/data", DEFAULT_MAX_CONCURRENT_LISTS).await?;
for (dir, meta) in &dirs {
    println!("{dir:?}: {} bytes in {} files", meta.total_size, meta.file_count);
}
```

### S3

Object storage goes through [OpenDAL](https://opendal.apache.org/), so add
`opendal = { version = "0.59", features = ["services-s3"] }` to build the
operator. Credentials are loaded from the usual AWS environment variables and
config files.

```rust
use opendal::{Operator, services::S3};
use dir_metadata::{ListingMode, ObjectStorageBackend, scan};

let operator = Operator::new(S3::default().bucket("my-bucket").region("us-east-1"))?;
let backend = ObjectStorageBackend::new(operator);
// `backend.root()` is `s3://my-bucket`.
let root = format!("{}/warehouse", backend.root());
let dirs = scan(&backend, &root, 16).await?;

// For buckets where a few deep sub-prefixes hold millions of objects,
// switch to parallel hierarchical directory traversal via the worker pool:
let hierarchical = backend.with_listing_mode(ListingMode::Hierarchical);
let dirs = scan(&hierarchical, &root, 64).await?;
```

## Output

`scan` returns a `HashMap<String, DirMetadata>` with an entry for every
directory, including the root. Keys are `/`-separated paths relative to the
root, with `""` for the root itself. Sizes and counts are recursive.

```text
/data
├── a.txt               3 bytes
└── logs/
    ├── b.txt         100 bytes
    └── 2026/
        └── c.txt      20 bytes
```

| Key           | `total_size` | `file_count` |
| ------------- | -----------: | -----------: |
| `""`          |          123 |            3 |
| `"logs"`      |          120 |            2 |
| `"logs/2026"` |           20 |            1 |

## What gets counted

On the local filesystem (Unix only):

- Hidden files and directories (names starting with `.`) are skipped, along
  with everything under a hidden directory.
- Symlinks are skipped and never followed. So are special files such as
  sockets and FIFOs.
- A file with several hard links is counted once. Deduplication spans
  everything listed by one `LocalBackend`, so use a fresh one per scan.

On object storage, directories are `/`-delimited prefixes and every object is
counted.

### File size distribution

`DirMetadata` tracks the recursive file size distribution internally using an
Apache DataSketches KLL sketch and exposes percentile helpers (returning `None`
for empty directories):

```rust
if let Some(p) = meta.size_percentiles() {
    println!(
        "p50={} p75={} p90={} p99={} p100={}",
        p.p50, p.p75, p.p90, p.p99, p.p100
    );
}
```

Individual helpers `meta.p50()`, `meta.p75()`, `meta.p90()`, `meta.p99()`,
`meta.p100()` (always the exact maximum), and `meta.size_quantile(rank)` are
also available.

### Timestamps

`DirMetadata` also reports optional directory-level and file-level timestamps
(`Option<SystemTime>`):

- **Local filesystem**: `created_at` and `modified_at` come from the directory's
  own filesystem metadata (`created()` is `None` if unsupported by the
  filesystem). `oldest_file_modified_at` and `latest_file_modified_at` report
  the earliest and latest modification timestamps among all files recursively
  under the directory (`None` if empty).
- **Object storage**: `created_at` / `oldest_file_modified_at` are the earliest
  `last_modified` timestamp among all objects under the prefix, and
  `modified_at` / `latest_file_modified_at` are the latest (`None` if the prefix
  has no objects or the service does not report timestamps).

## Concurrency

Sibling directories are listed concurrently, with at most
`max_concurrent_lists` listings in flight at once. Lower it if the storage
throttles requests, e.g. S3 rate limits.

## Incremental caching (`mtime` pruning)

For local filesystems / NFS where directory `mtime` changes whenever direct
entries are added or removed, pass a previous scan (or any custom
`DirCache` implementation, e.g. backed by DuckDB/SQLite) to
`scan_with_cache` to skip unchanged subtrees:

```rust
use dir_metadata::{
    DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, scan, scan_with_cache,
};

let prev = scan(&LocalBackend::new(), "/data", DEFAULT_MAX_CONCURRENT_LISTS).await?;
let next = scan_with_cache(
    &LocalBackend::new(),
    "/data",
    DEFAULT_MAX_CONCURRENT_LISTS,
    &prev,
).await?;
```

Note that POSIX directory `mtime` only updates when direct entries are added,
removed, or renamed (not when existing file contents or nested subdirectories
are modified), so use this optimization only when that heuristic fits your
workload.

### Per-directory listing cache

`scan_stream_with_listings` still visits every directory, but reuses a
directory's previous `Listing` (its direct files and subdirectories) when its
`mtime` is unchanged, so an unchanged directory costs one `stat` instead of a
`readdir` plus one `stat` per file. Files added anywhere in the tree are picked
up. `on_listing` sees each directory's listing as soon as it is known, and what
it returns reaches `on_dir` together with the directory's final metadata, so
both can be persisted in one place and passed back next time:

```rust
use std::collections::HashMap;

use dir_metadata::{
    DEFAULT_MAX_CONCURRENT_LISTS, Listing, LocalBackend, scan_stream_with_listings,
};

let mut listings: HashMap<String, Listing> = HashMap::new();
for _ in 0..2 {
    let mut next = HashMap::new();
    scan_stream_with_listings(
        &LocalBackend::new(),
        "/data",
        DEFAULT_MAX_CONCURRENT_LISTS,
        &listings,
        |dir: String, meta, listing| {
            println!("{dir:?}: {} bytes", meta.total_size);
            next.insert(dir, listing);
            async { Ok(()) }
        },
        |_, listing| listing.clone(),
    )
    .await?;
    listings = next;
}
```

Rewriting an existing file in place does not change its directory's `mtime`,
so its cached size goes stale. Unless files are write-once, drop listings of
recently modified directories before reusing them and periodically scan
without a cache.

## Streaming results

For very large directory trees where holding the entire `HashMap` in memory is
undesirable, use `scan_stream` to receive each directory's `DirMetadata`
bottom-up as soon as its subtree completes (freeing completed nodes
immediately):

```rust
use dir_metadata::{DEFAULT_MAX_CONCURRENT_LISTS, LocalBackend, scan_stream};

let root_meta = scan_stream(
    &LocalBackend::new(),
    "/data",
    DEFAULT_MAX_CONCURRENT_LISTS,
    None,
    |dir, meta| async move {
        println!("{dir:?}: {} bytes", meta.total_size);
        Ok(())
    },
).await?;
```

## Other storages

Implement the `Backend` trait, which lists one directory at a time, and pass
it to `scan`.

## License

MIT
