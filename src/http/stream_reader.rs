use std::future::Future;
use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::{Stream, TryStreamExt, ready};
use pin_project::pin_project;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, ReadBuf};
use tracing::{Instrument, Span, debug, error, trace, trace_span, warn};

use super::helpers::RequestMetadata;
use super::options::BytesStreamOptions;
use super::reader::HttpReader;
use crate::AsyncBufferWithOffset;
use crate::http::error::reqwest_to_io_error;
use crate::stream::bytes_stream::BytesStreamReader;

pub type AsyncBytesStream =
    BytesStreamReader<Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send + 'static>>>;
pub type RecreationFut =
    Pin<Box<dyn Future<Output = io::Result<(RequestMetadata, AsyncBytesStream)>> + Send>>;

/// Create a new HTTP byte stream from the beginning
///
/// # Arguments
/// * `options` - Stream configuration
///
/// # Returns
/// * `Ok((metadata, reader))` - Stream metadata and reader positioned at start
/// * `Err(io::Error)` - If stream creation fails
async fn create_stream(
    options: Arc<BytesStreamOptions>,
) -> io::Result<(RequestMetadata, AsyncBytesStream)> {
    debug!("{} creating new stream", options.ident);

    // Create HTTP request
    let response = options
        .client
        .retry_get::<fn() -> reqwest::RequestBuilder>(options.source.as_ref(), None)
        .instrument(trace_span!("create_http_bytes_stream", source = options.source))
        .await
        .map_err(|error| {
            error!(?error, "{} failed to create HTTP stream", options.ident);
            io::Error::new(io::ErrorKind::ConnectionRefused, error)
        })?;

    // Extract metadata
    let metadata = RequestMetadata::from(&response);

    // Create the byte stream
    let stream = Box::pin(response.bytes_stream().map_err(reqwest_to_io_error(
        options.ident.clone(),
        options.source.clone(),
        Span::current(),
    ))) as Pin<Box<dyn Stream<Item = Result<Bytes, io::Error>> + Send>>;

    // Create BytesStreamReader
    let reader =
        BytesStreamReader::with_capacity(stream, options.buffer_size, options.ident.clone());

    Ok((metadata, reader))
}

/// State for managing async stream creation
enum CreationState {
    /// No creation in progress
    Idle,
    /// Creating new stream
    Creating { future: RecreationFut, target_position: u64 },
    /// Seeking in newly created stream
    Seeking {
        new_reader:      AsyncBytesStream,
        new_metadata:    RequestMetadata,
        target_position: u64,
    },
}

/// An HTTP stream reader that can restart streams for full seek support
#[pin_project(PinnedDrop)]
pub struct HttpStreamReader {
    #[pin]
    reader:           Option<AsyncBytesStream>,
    creation_state:   CreationState,
    options:          Arc<BytesStreamOptions>,
    current_position: u64,
    metadata:         Option<RequestMetadata>,
}

impl AsyncBufferWithOffset for HttpStreamReader {
    fn cursor(&self) -> u64 { self.current_position }
}

impl HttpStreamReader {
    /// Create a new [`HttpStreamReader`]
    ///
    /// # Errors
    /// - Returns an error if the HTTP request fails
    pub async fn try_new(
        source: impl Into<String>,
        client: HttpReader,
        buffer_size: usize,
        ident: String,
    ) -> io::Result<Self> {
        let options =
            Arc::new(BytesStreamOptions { source: source.into(), client, buffer_size, ident });

        // Create initial stream
        let (metadata, reader) = create_stream(Arc::clone(&options)).await?;

        Ok(Self {
            reader: Some(reader),
            creation_state: CreationState::Idle,
            options,
            current_position: 0,
            metadata: Some(metadata),
        })
    }

    /// Get the stream metadata
    pub fn metadata(&self) -> Option<&RequestMetadata> { self.metadata.as_ref() }
}

impl HttpStreamReader {
    /// Process any ongoing stream creation/seeking
    fn poll_creation(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut this = self.project();

        loop {
            match &mut this.creation_state {
                CreationState::Idle => return Poll::Ready(Ok(())),
                CreationState::Creating { future, target_position } => {
                    let pos = *target_position;
                    match ready!(future.as_mut().poll(cx)) {
                        Ok((metadata, mut new_reader)) => {
                            debug!("{} stream created, seeking to {pos}", this.options.ident);

                            if pos > 0 {
                                // Start seek in the new reader
                                Pin::new(&mut new_reader).start_seek(SeekFrom::Start(pos))?;
                                *this.creation_state = CreationState::Seeking {
                                    new_reader,
                                    new_metadata: metadata,
                                    target_position: pos,
                                };
                            } else {
                                // No seek needed, replace the reader
                                *this.metadata = Some(metadata);
                                this.reader.set(Some(new_reader));
                                *this.current_position = 0;
                                *this.creation_state = CreationState::Idle;
                                return Poll::Ready(Ok(()));
                            }
                        }
                        Err(e) => {
                            *this.creation_state = CreationState::Idle;
                            return Poll::Ready(Err(e));
                        }
                    }
                }
                CreationState::Seeking { new_reader, target_position, .. } => {
                    let target_pos = *target_position;
                    match ready!(Pin::new(&mut *new_reader).poll_complete(cx)) {
                        Ok(pos) => {
                            debug!("{} seek completed at position {pos}", this.options.ident);
                            // Move the values out by replacing the state
                            let CreationState::Seeking { new_reader, new_metadata, .. } =
                                std::mem::replace(this.creation_state, CreationState::Idle)
                            else {
                                unreachable!("Just checked we're in Seeking state");
                            };

                            *this.metadata = Some(new_metadata);
                            this.reader.set(Some(new_reader));
                            *this.current_position = target_pos;
                            return Poll::Ready(Ok(()));
                        }
                        Err(e) => {
                            *this.creation_state = CreationState::Idle;
                            return Poll::Ready(Err(e));
                        }
                    }
                }
            }
        }
    }
}

impl AsyncRead for HttpStreamReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let initial_filled = buf.filled().len();

        // First, complete any ongoing creation/seeking
        ready!(self.as_mut().poll_creation(cx))?;

        let mut this = self.project();

        if let Some(reader) = this.reader.as_mut().as_pin_mut() {
            match ready!(reader.poll_read(cx, buf)) {
                Ok(()) => {
                    let bytes_read = buf.filled().len() - initial_filled;
                    *this.current_position += bytes_read as u64;
                    Poll::Ready(Ok(()))
                }
                Err(e) => Poll::Ready(Err(e)),
            }
        } else {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "No stream available")))
        }
    }
}

impl AsyncBufRead for HttpStreamReader {
    fn poll_fill_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        // First, complete any ongoing creation/seeking
        ready!(self.as_mut().poll_creation(cx))?;

        let this = self.project();

        if let Some(reader) = this.reader.as_pin_mut() {
            reader.poll_fill_buf(cx)
        } else {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::NotConnected, "No stream available")))
        }
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let mut this = self.project();
        *this.current_position += amt as u64;

        if let Some(reader) = this.reader.as_mut().as_pin_mut() {
            reader.consume(amt);
        }
    }
}

impl AsyncSeek for HttpStreamReader {
    #[expect(clippy::cast_sign_loss)]
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let target_pos = match position {
            SeekFrom::Start(pos) => pos,
            SeekFrom::Current(offset) => {
                if offset >= 0 {
                    self.current_position + (offset as u64)
                } else {
                    self.current_position.saturating_sub(offset.unsigned_abs())
                }
            }
            SeekFrom::End(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "End seek not supported for HTTP streams",
                ));
            }
        };

        let mut this = self.project();
        let cur_pos = *this.current_position;

        // Check if we can delegate to existing reader for forward seeks
        if let Some(reader) = this.reader.as_mut().as_pin_mut()
            && target_pos >= cur_pos
        {
            // Forward seek - delegate to BytesStreamReader
            debug!("{} delegating forward seek to BytesStreamReader", this.options.ident);
            return reader.start_seek(SeekFrom::Start(target_pos));
        }

        // Backward seek or no current reader - need to restart stream
        warn!("{} backward seek from {cur_pos} to {target_pos} - restarting", this.options.ident);

        let options = Arc::clone(this.options);
        let future = Box::pin(create_stream(options));
        *this.creation_state = CreationState::Creating { future, target_position: target_pos };

        Ok(())
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        // First check if we have a creation in progress
        if !matches!(self.creation_state, CreationState::Idle) {
            ready!(self.as_mut().poll_creation(cx))?;
            return Poll::Ready(Ok(self.current_position));
        }

        // Otherwise delegate to the reader
        let mut this = self.project();
        if let Some(reader) = this.reader.as_mut().as_pin_mut() {
            match ready!(reader.poll_complete(cx)) {
                Ok(pos) => {
                    *this.current_position = pos;
                    Poll::Ready(Ok(pos))
                }
                Err(e) => Poll::Ready(Err(e)),
            }
        } else {
            Poll::Ready(Ok(*this.current_position))
        }
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for HttpStreamReader {
    fn drop(self: Pin<&mut Self>) {
        trace!("{} HttpStreamReader dropped", self.options.ident);
    }
}
