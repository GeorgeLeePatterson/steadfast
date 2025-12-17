use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::ready;
use pin_project::pin_project;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, ReadBuf};
use tracing::*;

use crate::AsyncBufferWithOffset;

/// Trait for adding retry capability to any `AsyncBufRead + AsyncSeek` reader
pub trait AsyncRetryable: AsyncBufRead + AsyncSeek {
    /// Wrap this reader in a Retryable for transparent retry on network errors
    fn retryable(self, ident: String) -> Retryable<Self>
    where
        Self: Sized,
    {
        Retryable::new(self, ident)
    }
}

// Blanket implementation for all types that implement AsyncBufRead + AsyncSeek
impl<T> AsyncRetryable for T where T: AsyncBufRead + AsyncSeek {}

/// A predicate function that determines if an error should trigger a retry
pub type RetryPredicate = Box<dyn Fn(&io::Error) -> bool + Send + Sync>;

/// Default retry predicate that retries on common network errors
pub fn default_retry_predicate(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::TimedOut
            | io::ErrorKind::Interrupted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

/// State machine for managing retry recovery
#[derive(Debug)]
enum RecoveryState {
    /// No recovery in progress
    Idle,
    /// An error occurred that needs retry on next operation
    PendingRetry { error: io::Error },
    /// Completing any existing seek before recovery
    CompletingExistingSeek { error: io::Error },
    /// Starting recovery seek to saved position
    StartingRecoverySeek,
    /// Completing recovery seek
    CompletingRecoverySeek,
}

/// A wrapper that adds transparent retry capability to any `AsyncBufRead` + `AsyncSeek`
/// reader
#[pin_project(PinnedDrop)]
pub struct Retryable<R> {
    #[pin]
    inner:            Option<R>,
    recovery_state:   RecoveryState,
    current_position: u64,
    retry_predicate:  RetryPredicate,
    max_retries:      u8,
    current_retries:  u8,
    ident:            String,
}

impl<R: AsyncBufRead + AsyncSeek + Unpin> AsyncBufferWithOffset for Retryable<R> {
    fn cursor(&self) -> u64 { self.current_position }
}

impl<R> Retryable<R>
where
    R: AsyncBufRead + AsyncSeek,
{
    /// Create a new Retryable with default retry predicate
    pub fn new(inner: R, ident: String) -> Self {
        Self {
            inner: Some(inner),
            recovery_state: RecoveryState::Idle,
            current_position: 0,
            retry_predicate: Box::new(default_retry_predicate),
            max_retries: 3,
            current_retries: 0,
            ident,
        }
    }

    /// Provide a different retry predicate than the default
    #[must_use]
    pub fn with_retry_predicate(mut self, predicate: RetryPredicate) -> Self {
        self.retry_predicate = predicate;
        self
    }

    /// Set the maximum number of retries
    #[must_use]
    pub fn with_max_retries(mut self, max_retries: u8) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Process recovery state machine
    fn poll_recovery(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut this = self.project();

        loop {
            match &mut this.recovery_state {
                RecoveryState::Idle => {
                    return Poll::Ready(Ok(()));
                }
                RecoveryState::PendingRetry { .. } => {
                    // Move from PendingRetry to CompletingExistingSeek
                    if let RecoveryState::PendingRetry { error } =
                        std::mem::replace(this.recovery_state, RecoveryState::Idle)
                    {
                        *this.recovery_state = RecoveryState::CompletingExistingSeek { error };
                    }
                    // Continue to handle CompletingExistingSeek
                }
                RecoveryState::CompletingExistingSeek { error } => {
                    // First check if we should retry
                    let error_kind = error.kind();

                    let should_retry = (this.retry_predicate)(error);
                    let limit_reached = *this.current_retries >= *this.max_retries;

                    if !should_retry || limit_reached {
                        let msg = if limit_reached {
                            format!("Max retries ({}) exceeded: {error:?}", this.max_retries)
                        } else {
                            format!("Non-retryable error: {error:?}")
                        };
                        debug!("{} error not retryable: {msg}", this.ident);
                        *this.recovery_state = RecoveryState::Idle;
                        return Poll::Ready(Err(io::Error::new(error_kind, msg)));
                    }

                    *this.current_retries += 1;
                    warn!(
                        "{} retrying ({}/{}) from position {} due to error: {error:?}",
                        this.ident, this.current_retries, this.max_retries, this.current_position,
                    );

                    // Try to complete any existing seek
                    if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                        match inner.poll_complete(cx) {
                            Poll::Ready(_) => {
                                // Don't care if it succeeded or failed, move to recovery
                                *this.recovery_state = RecoveryState::StartingRecoverySeek;
                            }
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                }
                RecoveryState::StartingRecoverySeek => {
                    if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                        match inner.start_seek(SeekFrom::Start(*this.current_position)) {
                            Ok(()) => {
                                *this.recovery_state = RecoveryState::CompletingRecoverySeek;
                            }
                            Err(seek_error) => {
                                error!(
                                    "{} failed to start recovery seek: {}",
                                    this.ident, seek_error
                                );
                                *this.recovery_state = RecoveryState::Idle;
                                return Poll::Ready(Err(seek_error));
                            }
                        }
                    }
                }
                RecoveryState::CompletingRecoverySeek => {
                    if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                        match inner.poll_complete(cx) {
                            Poll::Ready(Ok(pos)) => {
                                debug!("{} recovery seek completed at position {pos}", this.ident);
                                *this.current_position = pos;
                                *this.recovery_state = RecoveryState::Idle;
                                return Poll::Ready(Ok(()));
                            }
                            Poll::Ready(Err(seek_error)) => {
                                error!("{} recovery seek failed: {seek_error:?}", this.ident);
                                *this.recovery_state = RecoveryState::Idle;
                                return Poll::Ready(Err(seek_error));
                            }
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                }
            }
        }
    }

    /// Start recovery process for an error
    fn start_recovery(&mut self, error: io::Error) {
        // Only start recovery if we're idle - don't overwrite existing recovery
        if matches!(self.recovery_state, RecoveryState::Idle) {
            self.recovery_state = RecoveryState::PendingRetry { error };
        }
    }

    /// Reset retry counter on successful operation
    fn reset_retries(&mut self) {
        if self.current_retries > 0 {
            debug!("{} operation succeeded, resetting retry count", self.ident);
            self.current_retries = 0;
        }
    }
}

impl<R> AsyncRead for Retryable<R>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let initial_filled = buf.filled().len();

        loop {
            // First, handle any recovery in progress
            ready!(self.as_mut().poll_recovery(cx))?;

            let mut this = self.as_mut().project();

            if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                match inner.poll_read(cx, buf) {
                    Poll::Ready(Ok(())) => {
                        let bytes_read = buf.filled().len() - initial_filled;
                        if bytes_read > 0 {
                            *this.current_position += bytes_read as u64;
                            self.as_mut().get_mut().reset_retries();
                        }
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Ready(Err(error)) => {
                        self.as_mut().get_mut().start_recovery(error);
                        // Continue loop to process recovery
                    }
                    Poll::Pending => return Poll::Pending,
                }
            } else {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "No inner reader",
                )));
            }
        }
    }
}

impl<R> AsyncBufRead for Retryable<R>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    fn poll_fill_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        // Handle any recovery in progress from a previous error
        ready!(self.as_mut().poll_recovery(cx))?;

        // Try to get buffer from inner reader
        let this = self.project();

        if let Some(inner) = this.inner.as_pin_mut() {
            match ready!(inner.poll_fill_buf(cx)) {
                // Success! Return the buffer
                Ok(buf) => Poll::Ready(Ok(buf)),
                Err(error) => {
                    // Check if we should retry
                    if matches!(this.recovery_state, RecoveryState::Idle)
                        && (this.retry_predicate)(&error)
                        && *this.current_retries < *this.max_retries
                    {
                        // We CANNOT return an error here - that would bubble to GzipDecoder
                        // Set up retry and return Pending with immediate wake
                        *this.recovery_state = RecoveryState::PendingRetry {
                            error: io::Error::new(error.kind(), error.to_string()),
                        };
                        // Wake the task immediately so we retry on next poll
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        // Non-retryable error or max retries exceeded - propagate the error
                        Poll::Ready(Err(error))
                    }
                }
            }
        } else {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "No inner reader")))
        }
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        // Update position and consume from inner reader
        {
            let mut this = self.as_mut().project();
            *this.current_position += amt as u64;
            if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                inner.consume(amt);
            }
        }

        // Reset retries on successful consume (indicates successful read)
        self.get_mut().reset_retries();
    }
}

impl<R> AsyncSeek for Retryable<R>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    #[expect(clippy::cast_sign_loss)]
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let mut this = self.project();

        let new_pos = match position {
            SeekFrom::Start(pos) => pos,
            SeekFrom::Current(offset) => {
                if offset >= 0 {
                    *this.current_position + (offset as u64)
                } else {
                    this.current_position.saturating_sub(offset.unsigned_abs())
                }
            }
            SeekFrom::End(_offset) => {
                // For End seeks, we delegate and track position in poll_complete
                if let Some(inner) = this.inner.as_mut().as_pin_mut() {
                    return inner.start_seek(position);
                }
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "No inner reader available",
                ));
            }
        };

        *this.current_position = new_pos;
        if let Some(inner) = this.inner.as_mut().as_pin_mut() {
            inner.start_seek(SeekFrom::Start(new_pos))
        } else {
            Err(io::Error::new(io::ErrorKind::NotConnected, "No inner reader available"))
        }
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        // First, handle any recovery in progress
        ready!(self.as_mut().poll_recovery(cx))?;

        if let Some(inner) = self.as_mut().project().inner.as_mut().as_pin_mut() {
            match ready!(inner.poll_complete(cx)) {
                Ok(pos) => {
                    let this = self.as_mut().project();
                    *this.current_position = pos;
                    self.as_mut().get_mut().reset_retries();
                    Poll::Ready(Ok(pos))
                }
                Err(error) => {
                    self.as_mut().get_mut().start_recovery(error);
                    // Re-poll recovery
                    Poll::Pending
                }
            }
        } else {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "No inner reader")))
        }
    }
}

// TODO: Remove or keep
#[pin_project::pinned_drop]
impl<R> PinnedDrop for Retryable<R> {
    fn drop(self: Pin<&mut Self>) {
        debug!("{} Retryable dropped", self.ident);
    }
}
