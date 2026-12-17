use std::ops::AddAssign;
use std::time::SystemTime;

use datasketches::common::SearchCriteria;
use datasketches::kll::KllSketch;

use crate::{Error, Result};

/// File size percentiles (in bytes) for a directory's recursive contents.
///
/// Computed from an internal mergeable KLL sketch (Apache DataSketches).
/// `p100` is always the exact maximum file size observed; intermediate
/// percentiles are exact for small directories and tightly approximated for
/// large ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SizePercentiles {
    /// Median (50th percentile) file size in bytes.
    pub p50: u64,
    /// 75th percentile file size in bytes.
    pub p75: u64,
    /// 90th percentile file size in bytes.
    pub p90: u64,
    /// 99th percentile file size in bytes.
    pub p99: u64,
    /// Maximum (100th percentile, exact) file size in bytes.
    pub p100: u64,
}

/// Aggregated metadata of a directory, covering all files under it
/// recursively.
#[derive(Debug, Clone, Default)]
pub struct DirMetadata {
    /// Total size of all files under the directory, in bytes.
    pub total_size: u64,
    /// Number of files under the directory.
    pub file_count: u64,
    /// Creation timestamp of the directory, if available.
    ///
    /// On local filesystems this is the directory's own creation time. On
    /// object storage this is the earliest timestamp among all objects under
    /// the directory.
    pub created_at: Option<SystemTime>,
    /// Last modification timestamp of the directory, if available.
    ///
    /// On local filesystems this is the directory's last modification time. On
    /// object storage this is the latest modification timestamp among all
    /// objects under the directory.
    pub modified_at: Option<SystemTime>,
    /// Earliest last-modification timestamp among all files under the
    /// directory recursively, if available.
    pub oldest_file_modified_at: Option<SystemTime>,
    /// Latest last-modification timestamp among all files under the
    /// directory recursively, if available.
    pub latest_file_modified_at: Option<SystemTime>,
    /// Internal KLL sketch tracking the recursive file size distribution.
    /// Lazily allocated on the first recorded file so empty directories incur
    /// no heap allocation. Items are `i64` because datasketches can only
    /// serialize `i64` integer sketches; sizes are clamped to `i64::MAX`.
    size_sketch: Option<KllSketch<i64>>,
}

fn sketch_item(size: u64) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

fn file_size(item: i64) -> u64 {
    u64::try_from(item).unwrap_or(0)
}

impl PartialEq for DirMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.total_size == other.total_size
            && self.file_count == other.file_count
            && self.created_at == other.created_at
            && self.modified_at == other.modified_at
            && self.oldest_file_modified_at == other.oldest_file_modified_at
            && self.latest_file_modified_at == other.latest_file_modified_at
            && self.size_percentiles() == other.size_percentiles()
    }
}

impl Eq for DirMetadata {}

fn merge_opt(
    a: Option<SystemTime>,
    b: Option<SystemTime>,
    f: fn(SystemTime, SystemTime) -> SystemTime,
) -> Option<SystemTime> {
    match (a, b) {
        (Some(x), Some(y)) => Some(f(x, y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

impl DirMetadata {
    /// Records a single file of `size` bytes, updating `total_size`,
    /// `file_count`, and the internal file size distribution.
    pub fn add_file(&mut self, size: u64) {
        self.total_size += size;
        self.file_count += 1;
        self.size_sketch
            .get_or_insert_with(KllSketch::default)
            .update(sketch_item(size));
    }

    /// Records a single file with optional creation and modification
    /// timestamps, updating `total_size`, `file_count`, the file size
    /// distribution, `created_at` (earliest), `modified_at` (latest),
    /// `oldest_file_modified_at` (earliest), and `latest_file_modified_at`
    /// (latest).
    pub fn add_file_with_times(
        &mut self,
        size: u64,
        created_at: Option<SystemTime>,
        modified_at: Option<SystemTime>,
    ) {
        self.add_file(size);
        self.created_at = merge_opt(self.created_at, created_at, Ord::min);
        self.modified_at = merge_opt(self.modified_at, modified_at, Ord::max);
        self.oldest_file_modified_at =
            merge_opt(self.oldest_file_modified_at, modified_at, Ord::min);
        self.latest_file_modified_at =
            merge_opt(self.latest_file_modified_at, modified_at, Ord::max);
    }

    /// Serializes the internal file size distribution, or returns `None` if
    /// no files were recorded. Restore it with
    /// [`set_size_sketch_bytes`](Self::set_size_sketch_bytes), e.g. to persist
    /// a [`ListingCache`](crate::ListingCache) between scans.
    pub fn size_sketch_bytes(&self) -> Option<Vec<u8>> {
        self.size_sketch.as_ref().map(KllSketch::serialize)
    }

    /// Replaces the internal file size distribution with one serialized by
    /// [`size_sketch_bytes`](Self::size_sketch_bytes). Other fields are left
    /// unchanged.
    pub fn set_size_sketch_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let sketch =
            KllSketch::deserialize(bytes).map_err(|e| Error::InvalidSizeSketch(e.into()))?;
        self.size_sketch = Some(sketch);
        Ok(())
    }

    /// Returns P50, P75, P90, P99, and P100 file sizes (in bytes) across all
    /// files under this directory, or `None` if no files were recorded.
    pub fn size_percentiles(&self) -> Option<SizePercentiles> {
        let sketch = self.size_sketch.as_ref()?;
        let qs = sketch
            .quantiles(&[0.50, 0.75, 0.90, 0.99, 1.0], SearchCriteria::Inclusive)
            .expect("valid quantile ranks")?;
        Some(SizePercentiles {
            p50: file_size(qs[0]),
            p75: file_size(qs[1]),
            p90: file_size(qs[2]),
            p99: file_size(qs[3]),
            p100: file_size(qs[4]),
        })
    }

    /// Returns the file size (in bytes) at the given normalized `rank` in
    /// `0.0..=1.0`, or `None` if no files were recorded or `rank` is invalid.
    pub fn size_quantile(&self, rank: f64) -> Option<u64> {
        let sketch = self.size_sketch.as_ref()?;
        sketch
            .quantile(rank, SearchCriteria::Inclusive)
            .ok()
            .flatten()
            .map(file_size)
    }

    /// Returns the 50th percentile (median) file size in bytes, if any files
    /// were recorded.
    pub fn p50(&self) -> Option<u64> {
        self.size_quantile(0.50)
    }

    /// Returns the 75th percentile file size in bytes, if any files were
    /// recorded.
    pub fn p75(&self) -> Option<u64> {
        self.size_quantile(0.75)
    }

    /// Returns the 90th percentile file size in bytes, if any files were
    /// recorded.
    pub fn p90(&self) -> Option<u64> {
        self.size_quantile(0.90)
    }

    /// Returns the 99th percentile file size in bytes, if any files were
    /// recorded.
    pub fn p99(&self) -> Option<u64> {
        self.size_quantile(0.99)
    }

    /// Returns the 100th percentile (exact maximum) file size in bytes, if any
    /// files were recorded.
    pub fn p100(&self) -> Option<u64> {
        self.size_sketch
            .as_ref()?
            .max_item()
            .copied()
            .map(file_size)
    }
}

impl AddAssign<&Self> for DirMetadata {
    fn add_assign(&mut self, rhs: &Self) {
        self.total_size += rhs.total_size;
        self.file_count += rhs.file_count;
        self.created_at = merge_opt(self.created_at, rhs.created_at, Ord::min);
        self.modified_at = merge_opt(self.modified_at, rhs.modified_at, Ord::max);
        self.oldest_file_modified_at = merge_opt(
            self.oldest_file_modified_at,
            rhs.oldest_file_modified_at,
            Ord::min,
        );
        self.latest_file_modified_at = merge_opt(
            self.latest_file_modified_at,
            rhs.latest_file_modified_at,
            Ord::max,
        );
        if let Some(rhs_sketch) = &rhs.size_sketch {
            match &mut self.size_sketch {
                Some(lhs_sketch) => lhs_sketch.merge(rhs_sketch),
                None => self.size_sketch = Some(rhs_sketch.clone()),
            }
        }
    }
}

impl AddAssign for DirMetadata {
    fn add_assign(&mut self, rhs: Self) {
        self.total_size += rhs.total_size;
        self.file_count += rhs.file_count;
        self.created_at = merge_opt(self.created_at, rhs.created_at, Ord::min);
        self.modified_at = merge_opt(self.modified_at, rhs.modified_at, Ord::max);
        self.oldest_file_modified_at = merge_opt(
            self.oldest_file_modified_at,
            rhs.oldest_file_modified_at,
            Ord::min,
        );
        self.latest_file_modified_at = merge_opt(
            self.latest_file_modified_at,
            rhs.latest_file_modified_at,
            Ord::max,
        );
        if let Some(rhs_sketch) = rhs.size_sketch {
            match &mut self.size_sketch {
                Some(lhs_sketch) => lhs_sketch.merge(&rhs_sketch),
                None => self.size_sketch = Some(rhs_sketch),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::ts;

    #[test]
    fn add_file_with_times_tracks_min_created_and_max_modified() {
        let mut m = DirMetadata::default();
        m.add_file_with_times(10, Some(ts(200)), Some(ts(300)));
        m.add_file_with_times(5, Some(ts(100)), Some(ts(250)));
        m.add_file_with_times(1, Some(ts(150)), Some(ts(400)));
        m.add_file_with_times(2, None, None);

        assert_eq!(m.total_size, 18);
        assert_eq!(m.file_count, 4);
        assert_eq!(m.created_at, Some(ts(100)));
        assert_eq!(m.modified_at, Some(ts(400)));
        assert_eq!(m.oldest_file_modified_at, Some(ts(250)));
        assert_eq!(m.latest_file_modified_at, Some(ts(400)));
        assert_eq!(m.p100(), Some(10));
    }

    #[test]
    fn add_assign_merges_timestamps() {
        let mut a = DirMetadata {
            total_size: 10,
            file_count: 1,
            created_at: Some(ts(200)),
            modified_at: Some(ts(300)),
            oldest_file_modified_at: Some(ts(250)),
            latest_file_modified_at: Some(ts(300)),
            size_sketch: None,
        };
        let b = DirMetadata {
            total_size: 20,
            file_count: 2,
            created_at: Some(ts(100)),
            modified_at: Some(ts(500)),
            oldest_file_modified_at: Some(ts(150)),
            latest_file_modified_at: Some(ts(450)),
            size_sketch: None,
        };
        a += b.clone();
        assert_eq!(a.total_size, 30);
        assert_eq!(a.file_count, 3);
        assert_eq!(a.created_at, Some(ts(100)));
        assert_eq!(a.modified_at, Some(ts(500)));
        assert_eq!(a.oldest_file_modified_at, Some(ts(150)));
        assert_eq!(a.latest_file_modified_at, Some(ts(450)));

        // Merging None does not clobber existing timestamps.
        a += DirMetadata::default();
        assert_eq!(a.created_at, Some(ts(100)));
        assert_eq!(a.modified_at, Some(ts(500)));
        assert_eq!(a.oldest_file_modified_at, Some(ts(150)));
        assert_eq!(a.latest_file_modified_at, Some(ts(450)));

        // Merging Some into None populates timestamps.
        let mut empty = DirMetadata::default();
        empty += b;
        assert_eq!(empty.created_at, Some(ts(100)));
        assert_eq!(empty.modified_at, Some(ts(500)));
        assert_eq!(empty.oldest_file_modified_at, Some(ts(150)));
        assert_eq!(empty.latest_file_modified_at, Some(ts(450)));
    }

    #[test]
    fn size_sketch_bytes_round_trip() {
        let mut m = DirMetadata::default();
        assert_eq!(m.size_sketch_bytes(), None);
        for size in 1..=1000 {
            m.add_file(size);
        }
        let bytes = m.size_sketch_bytes().unwrap();

        let mut restored = DirMetadata {
            total_size: m.total_size,
            file_count: m.file_count,
            ..DirMetadata::default()
        };
        restored.set_size_sketch_bytes(&bytes).unwrap();
        assert_eq!(restored, m);

        assert!(matches!(
            restored.set_size_sketch_bytes(&[1, 2, 3]),
            Err(Error::InvalidSizeSketch(_))
        ));
        assert_eq!(restored, m);
    }

    #[test]
    fn empty_metadata_has_no_percentiles() {
        let m = DirMetadata::default();
        assert_eq!(m.size_percentiles(), None);
        assert_eq!(m.p50(), None);
        assert_eq!(m.p75(), None);
        assert_eq!(m.p90(), None);
        assert_eq!(m.p99(), None);
        assert_eq!(m.p100(), None);
        assert_eq!(m.size_quantile(0.5), None);
    }

    #[test]
    fn exact_percentiles_for_small_dir_and_merge() {
        let mut a = DirMetadata::default();
        for s in 1..=50 {
            a.add_file(s);
        }
        let mut b = DirMetadata::default();
        for s in 51..=100 {
            b.add_file(s);
        }
        a += b;

        let p = a.size_percentiles().unwrap();
        assert_eq!(
            p,
            SizePercentiles {
                p50: 50,
                p75: 75,
                p90: 90,
                p99: 99,
                p100: 100,
            }
        );
        assert_eq!(a.p50(), Some(50));
        assert_eq!(a.p75(), Some(75));
        assert_eq!(a.p90(), Some(90));
        assert_eq!(a.p99(), Some(99));
        assert_eq!(a.p100(), Some(100));
        assert_eq!(a.size_quantile(-0.1), None);
        assert_eq!(a.size_quantile(1.1), None);
        assert_eq!(a.size_quantile(f64::NAN), None);
    }

    #[test]
    fn large_stream_approximates_percentiles_and_keeps_exact_p100() {
        let mut m = DirMetadata::default();
        for s in 1..=10_000u64 {
            m.add_file(s);
        }
        let p = m.size_percentiles().unwrap();
        assert!((4_700..=5_300).contains(&p.p50), "p50={}", p.p50);
        assert!((7_200..=7_800).contains(&p.p75), "p75={}", p.p75);
        assert!((8_700..=9_300).contains(&p.p90), "p90={}", p.p90);
        assert!((9_600..=10_000).contains(&p.p99), "p99={}", p.p99);
        assert_eq!(p.p100, 10_000);
    }

    #[test]
    fn merging_multiple_large_sketches_preserves_distribution() {
        let mut root = DirMetadata::default();
        for chunk in 0..5u64 {
            let mut sub = DirMetadata::default();
            for offset in 1..=2_000u64 {
                sub.add_file(chunk * 2_000 + offset);
            }
            root += sub;
        }

        assert_eq!(root.file_count, 10_000);
        let p = root.size_percentiles().unwrap();
        assert!((4_700..=5_300).contains(&p.p50), "p50={}", p.p50);
        assert!((7_200..=7_800).contains(&p.p75), "p75={}", p.p75);
        assert!((8_700..=9_300).contains(&p.p90), "p90={}", p.p90);
        assert!((9_600..=10_000).contains(&p.p99), "p99={}", p.p99);
        assert_eq!(p.p100, 10_000);
    }
}
