use std::pin::Pin;

use async_compression::tokio::bufread::{
    BrotliDecoder, GzipDecoder, XzDecoder, ZlibDecoder, ZstdDecoder,
};
use pin_project::pin_project;
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, BufReader};

use crate::AsyncBufferWithOffset;
use crate::retryable::{AsyncRetryable, Retryable};

fn default_multi_member() -> bool { true }

/// Compression formats supported by `async_compression`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case", tag = "type", content = "options"))]
pub enum CompressionType {
    Gzip(
        #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
        Option<CompressionSettings>,
    ),
    Brotli(
        #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
        Option<CompressionSettings>,
    ),
    Zstd(
        #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
        Option<CompressionSettings>,
    ),
    Deflate(#[serde(skip_serializing_if = "Option::is_none")] Option<CompressionSettings>),
    Xz(#[serde(skip_serializing_if = "Option::is_none")] Option<CompressionSettings>),
}

impl CompressionType {
    fn is_multiple_members(self) -> bool {
        match self {
            Self::Gzip(s) | Self::Deflate(s) | Self::Brotli(s) | Self::Zstd(s) | Self::Xz(s) => {
                s.unwrap_or_default().multiple_members
            }
        }
    }
}

/// Compression formats supported by `async_compression`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct CompressionSettings {
    #[cfg_attr(feature = "serde", serde(default = "default_multi_member"))]
    multiple_members: bool,
}

impl Default for CompressionSettings {
    fn default() -> Self { Self { multiple_members: true } }
}

macro_rules! buf {
    ($x:expr, $multi:expr) => {{
        let mut r = $x;
        r.multiple_members($multi);
        BufReader::new(r)
    }};
}

/// A compression decoder that provides `AsyncBufRead` interface over any `AsyncBufRead +
/// AsyncSeek` reader
#[pin_project]
pub struct CompressionDecoder<R>
where
    R: AsyncBufRead + AsyncSeek,
{
    #[pin]
    inner:  CompressionDecoderInner<R>,
    cursor: u64,
}

impl<R: AsyncBufRead + AsyncSeek + Unpin> AsyncBufferWithOffset for CompressionDecoder<R> {
    fn cursor(&self) -> u64 { self.cursor }
}

#[pin_project(project = CompressionDecoderInnerProj)]
enum CompressionDecoderInner<R>
where
    R: AsyncBufRead + AsyncSeek,
{
    Gzip(#[pin] BufReader<GzipDecoder<R>>),
    Brotli(#[pin] BufReader<BrotliDecoder<R>>),
    Zstd(#[pin] BufReader<ZstdDecoder<R>>),
    Deflate(#[pin] BufReader<ZlibDecoder<R>>),
    Xz(#[pin] BufReader<XzDecoder<R>>),
}

impl<R> CompressionDecoder<R>
where
    R: AsyncBufRead + AsyncSeek,
{
    /// Create a new compression decoder with the specified compression type
    pub fn new(compression: CompressionType, reader: R) -> Self {
        use {CompressionDecoderInner as CDI, CompressionType as CT};
        let multi_mem = compression.is_multiple_members();
        let inner = match compression {
            CT::Gzip(_) => CDI::Gzip(buf!(GzipDecoder::new(reader), multi_mem)),
            CT::Brotli(_) => CDI::Brotli(buf!(BrotliDecoder::new(reader), multi_mem)),
            CT::Zstd(_) => CDI::Zstd(buf!(ZstdDecoder::new(reader), multi_mem)),
            CT::Deflate(_) => CDI::Deflate(buf!(ZlibDecoder::new(reader), multi_mem)),
            CT::Xz(_) => CDI::Xz(buf!(XzDecoder::new(reader), multi_mem)),
        };

        Self { inner, cursor: 0 }
    }
}

impl<R> AsyncRead for CompressionDecoder<R>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.project().inner.project() {
            CompressionDecoderInnerProj::Gzip(decoder) => decoder.poll_read(cx, buf),
            CompressionDecoderInnerProj::Brotli(decoder) => decoder.poll_read(cx, buf),
            CompressionDecoderInnerProj::Zstd(decoder) => decoder.poll_read(cx, buf),
            CompressionDecoderInnerProj::Deflate(decoder) => decoder.poll_read(cx, buf),
            CompressionDecoderInnerProj::Xz(decoder) => decoder.poll_read(cx, buf),
        }
    }
}

impl<R> AsyncBufRead for CompressionDecoder<R>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    fn poll_fill_buf<'a>(
        self: Pin<&'a mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<&'a [u8]>> {
        match self.project().inner.project() {
            CompressionDecoderInnerProj::Gzip(decoder) => decoder.poll_fill_buf(cx),
            CompressionDecoderInnerProj::Brotli(decoder) => decoder.poll_fill_buf(cx),
            CompressionDecoderInnerProj::Zstd(decoder) => decoder.poll_fill_buf(cx),
            CompressionDecoderInnerProj::Deflate(decoder) => decoder.poll_fill_buf(cx),
            CompressionDecoderInnerProj::Xz(decoder) => decoder.poll_fill_buf(cx),
        }
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        self.as_mut().cursor += amt as u64;
        match self.project().inner.project() {
            CompressionDecoderInnerProj::Gzip(decoder) => decoder.consume(amt),
            CompressionDecoderInnerProj::Brotli(decoder) => decoder.consume(amt),
            CompressionDecoderInnerProj::Zstd(decoder) => decoder.consume(amt),
            CompressionDecoderInnerProj::Deflate(decoder) => decoder.consume(amt),
            CompressionDecoderInnerProj::Xz(decoder) => decoder.consume(amt),
        }
    }
}

impl<R> CompressionDecoder<Retryable<R>>
where
    R: AsyncBufRead + AsyncSeek + Unpin,
{
    /// Convenience constructor that creates a retryable compression decoder
    pub fn new_retryable(
        compression: CompressionType,
        reader: R,
        predicate: Option<crate::retryable::RetryPredicate>,
        max_retries: Option<u8>,
        ident: String,
    ) -> Self {
        let retryable = reader.retryable(ident);
        let retryable = if let Some(predicate) = predicate {
            retryable.with_retry_predicate(predicate)
        } else {
            retryable
        };
        let retryable =
            if let Some(max) = max_retries { retryable.with_max_retries(max) } else { retryable };
        Self::new(compression, retryable)
    }
}

// TODO: Remove
// #[pin_project::pinned_drop]
// impl<R> PinnedDrop for CompressionDecoder<R>
// where
//     R: AsyncBufRead + AsyncSeek,
// {
//     fn drop(self: Pin<&mut Self>) {}
// }
