use std::path::PathBuf;

/// Result type of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors that can occur while listing a directory.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Failed to access a path on the local filesystem.
    #[error("I/O error at {}: {source}", path.display())]
    Io {
        /// Path that failed to be accessed.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A local path isn't valid UTF-8, so it can't be a key of the result.
    #[error("path is not valid UTF-8: {}", path.display())]
    NonUtf8Path {
        /// The offending path.
        path: PathBuf,
    },
    /// Failed to access object storage. OpenDAL errors already carry the
    /// path.
    #[error(transparent)]
    Opendal(#[from] opendal::Error),
    /// A path passed to an object storage backend isn't under its operator's
    /// root.
    #[error("{path} is not under the operator root {root}")]
    PathOutsideRoot {
        /// The offending path.
        path: String,
        /// The operator's root, e.g. `s3://bucket`.
        root: String,
    },
    /// Bytes passed to
    /// [`DirMetadata::set_size_sketch_bytes`](crate::DirMetadata::set_size_sketch_bytes)
    /// are not a serialized file size sketch.
    #[error("invalid file size sketch: {0}")]
    InvalidSizeSketch(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Traversal was stopped by an error returned from a streaming callback.
    #[error("callback error: {0}")]
    Callback(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// Wraps an arbitrary error returned from a
    /// [`scan_stream`](crate::scan_stream) callback.
    pub fn callback(err: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Callback(err.into())
    }

    /// Returns `true` when the error indicates that a path disappeared
    /// concurrently during a scan (POSIX `ENOENT` / NFS `ESTALE`, or object
    /// storage `NotFound`).
    pub(crate) fn is_vanished(&self) -> bool {
        match self {
            Self::Io { source, .. } => is_vanished_io_error(source),
            Self::Opendal(err) => err.kind() == opendal::ErrorKind::NotFound,
            _ => false,
        }
    }
}

/// Returns `true` when an I/O error means the entry disappeared concurrently
/// (`ENOENT` or NFS `ESTALE`).
pub(crate) fn is_vanished_io_error(err: &std::io::Error) -> bool {
    if err.kind() == std::io::ErrorKind::NotFound {
        return true;
    }
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "riscv64",
            target_arch = "powerpc64",
            target_arch = "s390x",
            target_arch = "x86",
        )
    ))]
    if err.raw_os_error() == Some(116) {
        return true;
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly",
    ))]
    if err.raw_os_error() == Some(70) {
        return true;
    }
    false
}

/// Wraps an I/O error with the path that failed.
pub(crate) fn io_error(path: impl Into<PathBuf>, source: std::io::Error) -> Error {
    Error::Io {
        path: path.into(),
        source,
    }
}

/// Converts a local path into a result key, failing if it isn't UTF-8.
pub(crate) fn path_to_string(path: PathBuf) -> Result<String> {
    path.into_os_string()
        .into_string()
        .map_err(|path| Error::NonUtf8Path { path: path.into() })
}
