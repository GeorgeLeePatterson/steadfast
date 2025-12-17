use std::error::Error as StdError;
use std::io::{self, Error as IoError};

use tracing::{Span, error};

pub const MAX_RETRIES_MESSAGE: &str = "max retries exceeded";

pub fn reqwest_to_io_error(
    ident: String,
    source: String,
    span: Span,
) -> impl FnMut(reqwest::Error) -> IoError {
    move |err| {
        span.in_scope(|| {
            error!(
                source,
                error = ?err,
                error_display = %err,
                err_source = ?err.source(),
                "{ident} http stream error details"
            );
        });

        if err.is_body() {
            IoError::new(io::ErrorKind::InvalidData, err)
        } else if err.is_request() {
            IoError::new(io::ErrorKind::ConnectionRefused, err)
        } else if err.is_decode() {
            IoError::new(io::ErrorKind::Interrupted, err)
        } else {
            IoError::other(err)
        }
    }
}

/// Helper to standardize max retries io errors
pub fn max_retries_error<E>(error: Option<E>) -> io::Error
where
    E: Into<Box<dyn StdError + Send + Sync>>,
    E: std::fmt::Display,
{
    if let Some(e) = error {
        io::Error::new(io::ErrorKind::BrokenPipe, format!("{MAX_RETRIES_MESSAGE} | {e}"))
    } else {
        io::Error::new(io::ErrorKind::BrokenPipe, MAX_RETRIES_MESSAGE)
    }
}

/// Check whether the error is a max retry error
pub fn downcast_max_retries(error: &(dyn StdError + 'static)) -> bool {
    error.downcast_ref::<IoError>().is_some_and(io_max_retries)
}

/// Check whether the error is a max retry error
pub fn io_max_retries(error: &IoError) -> bool {
    (error.kind() == io::ErrorKind::BrokenPipe && error.to_string().contains(MAX_RETRIES_MESSAGE))
        || error.get_ref().is_some_and(|e| downcast_max_retries(e))
}

/// Check whether the error is a cancellation error
pub fn downcast_cancelled(error: &(dyn StdError + 'static)) -> bool {
    error
        .downcast_ref::<tokio::task::JoinError>()
        .is_some_and(tokio::task::JoinError::is_cancelled)
        || error.downcast_ref::<IoError>().is_some_and(io_cancelled)
}

/// Check whether the error is a cancellation error
pub fn io_cancelled(error: &IoError) -> bool {
    error.get_ref().is_some_and(|e| downcast_cancelled(e))
        || error.kind() == io::ErrorKind::UnexpectedEof
}
