use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use futures_util::Stream;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, ReadBuf};
use tracing::trace;

use crate::AsyncBufferWithOffset;

/// A wrapper around a [`Stream`] of byte chunks that provides impls for [`AsyncRead`] and
/// [`AsyncBufRead`]
#[pin_project::pin_project(PinnedDrop)]
pub struct BytesStreamReader<S> {
    ident:     String,
    #[pin]
    inner:     S,
    buffer:    BytesMut,
    cursor:    u64,
    position:  u64, // Actual stream position
    is_broken: bool,
}

impl<S> AsyncBufferWithOffset for BytesStreamReader<S>
where
    S: Stream<Item = Result<Bytes, io::Error>> + Send + Unpin,
{
    fn cursor(&self) -> u64 { self.cursor }
}

impl<S> BytesStreamReader<S> {
    pub fn new(stream: S, ident: String) -> Self {
        Self::with_capacity(stream, 8 * 1024, ident) // Default 8KB buffer like tokio's BufReader
    }

    pub fn with_capacity(stream: S, capacity: usize, ident: String) -> Self {
        Self {
            ident,
            inner: stream,
            buffer: BytesMut::with_capacity(capacity),
            cursor: 0,
            position: 0,
            is_broken: false,
        }
    }
}

impl<S> AsyncRead for BytesStreamReader<S>
where
    S: Stream<Item = Result<Bytes, io::Error>> + Send + Unpin,
{
    #[expect(clippy::cast_possible_truncation)]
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
            // Handle buffer first
            if !self.buffer.is_empty() {
                if self.position < self.cursor {
                    let to_skip = (self.cursor - self.position).min(self.buffer.len() as u64);
                    self.buffer.advance(to_skip as usize);
                    self.position += to_skip;
                    continue;
                }
                let n = std::cmp::min(buf.remaining(), self.buffer.len());
                buf.put_slice(&self.buffer[..n]);
                self.buffer.advance(n);
                self.position += n as u64;
                self.cursor += n as u64;
                return Poll::Ready(Ok(()));
            }

            // Poll the stream
            match self.as_mut().project().inner.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(chunk))) => {
                    self.buffer.extend_from_slice(&chunk);
                    let chunk_len = chunk.len() as u64;
                    if self.position < self.cursor {
                        let to_skip = (self.cursor - self.position).min(chunk_len);
                        self.buffer.advance(to_skip as usize);
                        self.position += to_skip;
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    self.is_broken = true;
                    return Poll::Ready(Err(e));
                }
                Poll::Ready(None) => {
                    if buf.remaining() > 0 {
                        buf.set_filled(0);
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S> AsyncBufRead for BytesStreamReader<S>
where
    S: Stream<Item = Result<Bytes, io::Error>> + Send + Unpin,
{
    fn poll_fill_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        // If the stream is broken, immediately return BrokenPipe
        if self.is_broken {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream encountered an error and cannot be recovered",
            )));
        }

        // Return current buffer if not empty
        if !self.buffer.is_empty() {
            return Poll::Ready(Ok(&self.project().buffer[..]));
        }

        // Buffer is empty, try to get more data
        match self.as_mut().project().inner.poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                self.buffer.extend_from_slice(&chunk);
                Poll::Ready(Ok(&self.project().buffer[..]))
            }
            Poll::Ready(Some(Err(e))) => {
                self.is_broken = true;
                Poll::Ready(Err(e))
            }
            Poll::Ready(None) => {
                trace!("{} EOF received", self.ident);
                Poll::Ready(Ok(&[]))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn consume(mut self: Pin<&mut Self>, amount: usize) {
        self.cursor += amount as u64;
        self.position += amount as u64;
        self.buffer.advance(amount);
    }
}

impl<S> AsyncSeek for BytesStreamReader<S>
where
    S: Stream<Item = Result<Bytes, io::Error>> + Send + Unpin,
{
    #[expect(clippy::cast_possible_wrap)]
    #[expect(clippy::cast_sign_loss)]
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let new_pos = match position {
            SeekFrom::Start(offset) => {
                // Allow seeking from start if it's forward (like seeking current with positive
                // offset)
                if offset >= self.cursor {
                    offset
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "Backward seek from start not supported for streams",
                    ));
                }
            }
            SeekFrom::Current(offset) => {
                let pos = self.cursor as i64 + offset;
                if pos < 0 {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "Seek before start"));
                }
                pos as u64
            }
            SeekFrom::End(_offset) => {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "End seek not supported"));
            }
        };
        self.buffer.clear();
        self.cursor = new_pos;
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.cursor))
    }
}

#[pin_project::pinned_drop]
impl<S> PinnedDrop for BytesStreamReader<S> {
    fn drop(self: Pin<&mut Self>) {
        trace!("{} dropped", self.ident);
    }
}
