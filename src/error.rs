use std::fmt;

use tokio::sync::Semaphore;

#[derive(Debug)]
pub enum Error {
    InvalidLimit { field: &'static str, value: usize },
    InvalidRoot,
    ExistingObject { path: String, reason: String },
    InvalidConfig(&'static str),
    UnsupportedEntry(String),
    Storage(opendal::Error),
    ConsumerClosed,
    Unsupported(String),
    Report(std::io::Error),
    Task(tokio::task::JoinError),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub(crate) fn is_tolerable(&self) -> bool {
        match self {
            Self::UnsupportedEntry(_) => true,
            Self::Storage(error) => matches!(
                error.kind(),
                opendal::ErrorKind::PermissionDenied | opendal::ErrorKind::NotFound
            ),
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimit { field, value } => {
                write!(
                    f,
                    "{field} must be in 1..={}, got {value}",
                    Semaphore::MAX_PERMITS
                )
            }
            Self::InvalidConfig(field) => write!(f, "invalid transfer configuration: {field}"),
            Self::ExistingObject { path, reason } => {
                write!(f, "could not verify existing object {path}: {reason}")
            }
            Self::InvalidRoot => write!(f, "operators must be rooted at the bucket root (/)"),
            Self::UnsupportedEntry(path) => write!(f, "unknown entry type: {path}"),
            Self::Storage(error) => write!(f, "storage operation failed: {error}"),
            Self::Unsupported(reason) => write!(f, "unsupported copy: {reason}"),
            Self::Report(error) => write!(f, "transfer report failed: {error}"),
            Self::Task(error) => write!(f, "transfer task failed: {error}"),
            Self::ConsumerClosed => {
                write!(f, "object queue receiver closed before listing completed")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::Task(error) => Some(error),
            Self::Report(error) => Some(error),
            _ => None,
        }
    }
}

impl From<opendal::Error> for Error {
    fn from(error: opendal::Error) -> Self {
        Self::Storage(error)
    }
}
