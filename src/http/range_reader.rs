use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Poll};

use bytes::{Buf, BytesMut};
use futures_util::{Future, Stream, ready};
use pin_project::pin_project;
use reqwest::{Response, header};
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, ReadBuf};
use tracing::{debug, error, trace, warn};

use super::error::max_retries_error;
use super::reader::HttpReader;
use crate::AsyncBufferWithOffset;
use crate::backoff::{Backoff, calculate_backoff};

type RequestFuture = Pin<Box<dyn Future<Output = Result<Response, reqwest::Error>> + Send>>;

pub const DEFAULT_HTTP_CHUNK_SIZE: u64 = 32 * 1024 * 1024; // 32MB
pub const MAX_AGGRESSIVE_RETRY_ATTEMPTS: u8 = 8;

fn default_chunk_size() -> u64 { DEFAULT_HTTP_CHUNK_SIZE }

pub(super) enum ChunkState {
    Initialized,
    Idle,
    RequestInProgress {
        start:   u64,
        end:     u64,
        retries: u8,
    },
    ResponseInProgress {
        start:        u64,
        end:          u64,
        retries:      u8,
        bytes_stream: Pin<Box<dyn Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>,
    },
    Backoff {
        start:   u64,
        end:     u64,
        retries: u8,
        reset:   Pin<Box<dyn Future<Output = HttpReader> + Send>>,
    },
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct RangeOptions {
    #[cfg_attr(feature = "serde", serde(default = "default_chunk_size"))]
    pub chunk_size:          u64,
    #[cfg_attr(feature = "serde", serde(default))]
    pub validate_etag:       bool,
    #[cfg_attr(feature = "serde", serde(default))]
    pub initial_retry_delay: u16,
}

impl Default for RangeOptions {
    fn default() -> Self {
        Self {
            chunk_size:          DEFAULT_HTTP_CHUNK_SIZE,
            validate_etag:       false,
            initial_retry_delay: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Metadata {
    pub total_size: u64,
    pub etag:       Option<String>,
}

#[pin_project(PinnedDrop)]
pub struct RangeReader {
    pub cursor:      u64,
    chunk_state:     ChunkState,
    buffer:          BytesMut,
    metadata:        Metadata,
    ident:           String,
    url:             Arc<str>,
    options:         RangeOptions,
    #[pin]
    current_request: Option<RequestFuture>,
    position:        u64,
    client:          HttpReader,
    is_broken:       bool,
    shutdown:        Option<Arc<AtomicBool>>,
}

impl AsyncBufferWithOffset for RangeReader {
    fn cursor(&self) -> u64 { self.cursor }
}

impl RangeReader {
    pub fn new(
        ident: &str,
        client: &HttpReader,
        url: Arc<str>,
        options: RangeOptions,
        metadata: Metadata,
    ) -> Self {
        #[expect(clippy::cast_possible_truncation)]
        let chunk_size = options.chunk_size.max(DEFAULT_HTTP_CHUNK_SIZE) as usize;

        Self {
            ident: ident.to_string(),
            client: client.clone(),
            url,
            buffer: BytesMut::with_capacity(chunk_size),
            cursor: 0,
            position: 0,
            options,
            metadata,
            chunk_state: ChunkState::Initialized,
            current_request: None,
            is_broken: false,
            shutdown: None,
        }
    }

    #[must_use]
    pub fn with_shutdown_check(mut self, shutdown: Arc<AtomicBool>) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    // TODO: Remove
    pub fn debug_state(&self, msg: &str, boundary: Option<(u64, u64)>) {
        let i = &self.ident;
        let total = self.metadata.total_size;
        let buffer = self.buffer.len();
        let source = self.url.as_ref();
        let state = &self.chunk_state;
        let retries = match self.chunk_state {
            ChunkState::RequestInProgress { retries, .. }
            | ChunkState::ResponseInProgress { retries, .. }
            | ChunkState::Backoff { retries, .. } => Some(retries),
            _ => None,
        };
        let (cursor, pos) = (self.cursor, self.position);
        debug!(
            source,
            state = tracing::field::debug(state),
            cursor,
            pos,
            buffer,
            total,
            ?retries,
            ?boundary,
            "{i} {msg}"
        );
    }
}

impl RangeReader {
    fn boundary(&self) -> Option<(u64, u64)> {
        match self.chunk_state {
            ChunkState::RequestInProgress { start, end, .. }
            | ChunkState::ResponseInProgress { start, end, .. }
            | ChunkState::Backoff { start, end, .. } => Some((start, end)),
            _ => None,
        }
    }

    fn start_chunk_request(&mut self) {
        self.debug_state("starting chunk request", None);

        if self.current_request.is_some() || self.cursor >= self.metadata.total_size {
            return;
        }

        let start = self.cursor;
        let end = (start + self.options.chunk_size - 1).min(self.metadata.total_size - 1);
        self.current_request = Some(self.build_chunk_request(start, end));
        self.chunk_state = ChunkState::RequestInProgress { start, end, retries: 0 };
    }

    fn build_chunk_request(&self, start: u64, end: u64) -> RequestFuture {
        self.debug_state("building new chunk request", Some((start, end)));

        // TODO: Use HttpReader's retry_get?
        let mut request = self
            .client
            .get(self.url.as_ref())
            .header(header::RANGE, format!("bytes={start}-{end}"));
        if self.options.validate_etag
            && let Some(ref etag) = self.metadata.etag
        {
            request = request.header(header::IF_MATCH, etag);
        }
        let url = Arc::clone(&self.url);
        Box::pin(async move {
            request
                .send()
                .await
                .inspect_err(|error| error!(source = %url, ?error, "[RangeReader] request fail"))?
                .error_for_status()
                .inspect_err(|error| error!(source = %url, ?error, "[RangeReader] response fail"))
        })
    }

    fn retry_request(&mut self, start: u64, end: u64, retries: u8) {
        self.debug_state(&format!("retry ({retries}) request"), Some((start, end)));
        let chunk_start = start + self.position; // Skip consumed bytes
        debug!(source = %self.url, "{} retrying request @ {chunk_start}", self.ident);

        if chunk_start >= end {
            // Chunk fully consumed—move to next
            debug!(source = %self.url, "{} chunk fully consumed, restarting", self.ident);
            self.chunk_state = ChunkState::Idle;
            self.position = 0;
            self.start_chunk_request();
        } else {
            let start = chunk_start;
            let end = (start + self.options.chunk_size - 1).min(self.metadata.total_size - 1);

            // Validate cursor alignment
            if start < self.cursor {
                error!(
                    source = %self.url,
                    start, end, cursor = self.cursor, position = self.position,
                    "{} retry overlap detected", self.ident
                );
            }

            debug!(source = %self.url, retries, "{} retry chunk {start}-{end}", self.ident);

            // Reset chunk position after resetting start
            self.position = 0;
            self.current_request = Some(self.build_chunk_request(start, end));
            self.chunk_state = ChunkState::RequestInProgress { start, end, retries };
        }
    }

    fn handle_chunk_error(&mut self, error: &reqwest::Error) -> io::Result<()> {
        let ident = &self.ident;
        error!(source = %self.url, ?error, "{ident} chunk error");

        let (ChunkState::RequestInProgress { start, end, retries }
        | ChunkState::ResponseInProgress { start, end, retries, .. }) = self.chunk_state
        else {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "Invalid state"));
        };

        self.debug_state(&format!("handling chunk error (retries={retries})"), Some((start, end)));

        if retries >= MAX_AGGRESSIVE_RETRY_ATTEMPTS {
            let error = format!("max retries reached: {error:?}");
            error!(source = %self.url, ?error, retries, "{ident} max retries: {start}-{end}");
            self.is_broken = true;
            return Err(max_retries_error(Some(error)));
        }

        // backoff with jitter
        let retries = retries + 1;
        let version = if retries > 1 { Backoff::Slow } else { Backoff::Default };
        let initial = (retries == 1 && self.options.initial_retry_delay > 0)
            .then_some(self.options.initial_retry_delay);
        let backoff = calculate_backoff(retries, Some(version), None, initial);

        warn!(source = %self.url, ?error, ?backoff, retries, "{ident} chunk {start}-{end} backoff");

        let delay = tokio::time::sleep(backoff);
        let reset = self.client.clone().reset_with_backoff(delay, retries, true);
        self.chunk_state = ChunkState::Backoff { start, end, retries, reset };

        Ok(())
    }

    fn validate_response_etag(&self, response: &Response) -> io::Result<()> {
        if !self.options.validate_etag {
            return Ok(());
        }

        if let Some(new_etag) = response.headers().get(header::ETAG) {
            let Ok(new_etag) = new_etag.to_str() else {
                return Ok(());
            };

            if let Some(ref current_etag) = self.metadata.etag
                && new_etag != current_etag
            {
                return Err(io::Error::other("ETag mismatch - file changed during download"));
            }
        }
        Ok(())
    }
}

impl AsyncRead for RangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // If the stream is broken, immediately return BrokenPipe
        if self.is_broken {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream encountered an error and cannot be recovered",
            )));
        }

        loop {
            if self.shutdown.as_ref().is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire))
            {
                return Poll::Ready(Ok(()));
            }

            if !self.buffer.is_empty() {
                let n = std::cmp::min(buf.remaining(), self.buffer.len());
                buf.put_slice(&self.buffer[..n]);
                self.buffer.advance(n);
                return Poll::Ready(Ok(()));
            }

            if self.cursor >= self.metadata.total_size {
                self.chunk_state = ChunkState::Finished;
                debug!("{} finished - current={}", self.ident, self.cursor);
                return Poll::Ready(Ok(()));
            }

            match self.chunk_state {
                ChunkState::Finished => return Poll::Ready(Ok(())),
                ChunkState::Idle | ChunkState::Initialized => self.start_chunk_request(),
                ChunkState::RequestInProgress { .. } => {
                    let mut this = self.as_mut().project();

                    match this.current_request.as_mut().as_pin_mut() {
                        Some(request) => {
                            let response = match ready!(request.poll(cx)) {
                                Ok(response) => response,
                                Err(e) => {
                                    self.handle_chunk_error(&e)?;
                                    continue;
                                }
                            };

                            self.validate_response_etag(&response)?;

                            let ChunkState::RequestInProgress { start, end, retries } =
                                self.chunk_state
                            else {
                                unreachable!()
                            };

                            self.chunk_state = ChunkState::ResponseInProgress {
                                start,
                                end,
                                retries,
                                bytes_stream: Box::pin(response.bytes_stream()),
                            };
                            self.current_request = None;
                        }
                        None => {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::BrokenPipe,
                                "RangeReader: request missing",
                            )));
                        }
                    }
                }
                ChunkState::ResponseInProgress { ref mut bytes_stream, end, .. } => {
                    match ready!(bytes_stream.as_mut().poll_next(cx)) {
                        Some(Ok(bytes)) => self.buffer.extend_from_slice(&bytes),
                        Some(Err(e)) => self.handle_chunk_error(&e)?,
                        None => {
                            if self.cursor < end {
                                warn!(
                                    source = %self.url,
                                    cursor = self.cursor, end,
                                    "{} chunk incomplete", self.ident
                                );
                            }
                            self.chunk_state = ChunkState::Idle;
                        }
                    }
                }
                ChunkState::Backoff { retries, .. } => {
                    debug!(source = %self.url, retries, "{} waiting backoff", self.ident);
                    let ChunkState::Backoff { start, end, retries, ref mut reset } =
                        self.chunk_state
                    else {
                        unreachable!()
                    };

                    self.client = ready!(reset.as_mut().poll(cx));
                    debug!(source = %self.url, "{} backoff done: chunk {start}-{end}", self.ident);

                    self.retry_request(start, end, retries);
                }
            }
        }
    }
}

impl AsyncBufRead for RangeReader {
    fn poll_fill_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        if self.buffer.is_empty() {
            // Create empty ReadBuf since poll_read will fill our internal buffer
            ready!(self.as_mut().poll_read(cx, &mut ReadBuf::new(&mut [])))?;
        }

        let this = self.project();
        Poll::Ready(Ok(&this.buffer[..]))
    }

    fn consume(mut self: Pin<&mut Self>, amount: usize) {
        // Update position BEFORE advancing buffer
        self.cursor += amount as u64;
        let chunk_size =
            self.boundary().map_or(self.options.chunk_size, |(start, end)| end - start + 1);
        self.position = (self.position + amount as u64).min(chunk_size);
        self.buffer.advance(amount);

        // Reset chunk_consumed when chunk completes
        match self.chunk_state {
            ChunkState::ResponseInProgress { end, .. } if self.cursor >= end => {
                self.position = 0;
            }
            ChunkState::Idle => self.position = 0,
            _ => {}
        }
    }
}

impl AsyncSeek for RangeReader {
    #[expect(clippy::cast_sign_loss)]
    #[expect(clippy::cast_possible_wrap)]
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let total_size = self.metadata.total_size;
        let new_pos = match position {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(offset) => (self.cursor as i64 + offset).max(0) as u64,
            SeekFrom::End(offset) => (total_size as i64 + offset).max(0) as u64,
        };

        if new_pos > total_size {
            return Err(io::Error::new(io::ErrorKind::NotSeekable, "Seek beyond end"));
        }

        self.buffer.clear();
        self.chunk_state = ChunkState::Idle;
        self.position = 0;
        self.cursor = new_pos;

        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.cursor))
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for RangeReader {
    fn drop(self: Pin<&mut Self>) {
        trace!("{} dropped", self.ident);
    }
}

impl std::fmt::Debug for ChunkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ChunkState::Initialized => write!(f, "Initialized"),
            ChunkState::Idle => write!(f, "Idle"),
            ChunkState::RequestInProgress { start, end, retries } => {
                write!(f, "RequestInProgress {{ start: {start}, end: {end}, retries: {retries} }}")
            }
            ChunkState::ResponseInProgress { start, end, retries, .. } => {
                write!(f, "ResponseInProgress {{ start: {start}, end: {end}, retries: {retries} }}")
            }
            ChunkState::Backoff { start, end, retries, .. } => {
                write!(f, "Backoff {{ start: {start}, end: {end}, retries: {retries} }}")
            }
            ChunkState::Finished => write!(f, "Finished"),
        }
    }
}
