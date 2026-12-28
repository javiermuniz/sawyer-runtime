//! Typed error boundaries for repository storage, framing codecs, and projections.
use std::path::{Path, PathBuf};

/// Failure during read-only streaming projection of a framed session image.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProjectionError {
    #[error("invalid projection: {0}")]
    Invalid(String),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Custom(String),
}

impl From<String> for ProjectionError {
    fn from(message: String) -> Self {
        Self::Custom(message)
    }
}

impl From<&str> for ProjectionError {
    fn from(message: &str) -> Self {
        Self::Custom(message.to_owned())
    }
}

/// Failure while encoding, decoding, or checking a framed session file.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("allocation error: {0}")]
    Allocation(String),
    #[error("{0}")]
    Format(String),
    #[error("{0}")]
    Checksum(&'static str),
    #[error("{0}")]
    Truncated(&'static str),
    #[error("{0}")]
    Overflow(&'static str),
    #[error("{0}")]
    Profile(String),
    #[error(transparent)]
    Checkpoint(#[from] crate::protocol::Error),
    #[error(transparent)]
    Projection(#[from] ProjectionError),
}

impl CodecError {
    pub fn format(message: impl Into<String>) -> Self {
        Self::Format(message.into())
    }

    pub fn profile(message: impl Into<String>) -> Self {
        Self::Profile(message.into())
    }
}

impl From<String> for CodecError {
    fn from(message: String) -> Self {
        Self::Format(message)
    }
}

impl From<&str> for CodecError {
    fn from(message: &str) -> Self {
        Self::Format(message.to_owned())
    }
}

impl From<CodecError> for crate::protocol::Error {
    fn from(error: CodecError) -> Self {
        Self::Operation(error.to_string())
    }
}

/// Failure at the repository backend or storage boundary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RepositoryError {
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("{path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("I/O error: {0}")]
    UnscopedIo(#[from] std::io::Error),
    #[error("{path}: {message}")]
    PathMessage { path: PathBuf, message: String },
    #[error("{0}")]
    Profile(String),
    #[error("{0}")]
    Storage(String),
    #[error("{0}")]
    Other(String),
}

impl RepositoryError {
    pub fn io(path: &Path, source: std::io::Error) -> Self {
        Self::Io {
            path: path.to_path_buf(),
            source,
        }
    }

    pub fn path_message(path: &Path, message: impl Into<String>) -> Self {
        Self::PathMessage {
            path: path.to_path_buf(),
            message: message.into(),
        }
    }

    pub fn profile(message: impl Into<String>) -> Self {
        Self::Profile(message.into())
    }

    pub fn storage(message: impl Into<String>) -> Self {
        Self::Storage(message.into())
    }
}

impl From<String> for RepositoryError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for RepositoryError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<RepositoryError> for crate::protocol::Error {
    fn from(error: RepositoryError) -> Self {
        Self::Storage(error.to_string())
    }
}
