pub mod backoff;
pub mod compression;
pub mod file;
pub mod http;
pub mod macros;
pub mod prelude;
pub mod retryable;
pub mod stream;

use std::pin::Pin;

use tokio::io::{AsyncBufRead, AsyncSeek};

/// Super-trait to enable reading current offset, `cursor`, from underlying buffer
pub trait AsyncBufferWithOffset {
    fn cursor(&self) -> u64;
}

impl AsyncBufferWithOffset for Pin<Box<dyn AsyncBufferWithOffset>> {
    fn cursor(&self) -> u64 {
        self.as_ref().cursor()
    }
}

impl AsyncBufferWithOffset for Pin<Box<dyn AsyncBufferWithOffset + Send>> {
    fn cursor(&self) -> u64 {
        self.as_ref().cursor()
    }
}

impl AsyncBufferWithOffset for Pin<Box<dyn AsyncBufferWithOffset + Send + Sync>> {
    fn cursor(&self) -> u64 {
        self.as_ref().cursor()
    }
}

/// Shared super-traits for different use cases
pub type AsyncOffsetReader = Pin<Box<dyn AsyncBufOffset + Send>>;
pub type SeekableAsyncOffsetReader = Pin<Box<dyn SeekableAsyncBufOffset + Send>>;

pub trait AsyncBufOffset: AsyncBufferWithOffset + AsyncBufRead + Send {}
pub trait SeekableAsyncBufOffset: AsyncBufferWithOffset + AsyncBufRead + AsyncSeek + Send {}

impl<T: AsyncBufferWithOffset + AsyncBufRead + Send> AsyncBufOffset for T {}
impl<T: AsyncBufferWithOffset + AsyncBufRead + AsyncSeek + Send> SeekableAsyncBufOffset for T {}

impl AsyncBufferWithOffset for AsyncOffsetReader {
    fn cursor(&self) -> u64 {
        self.as_ref().cursor()
    }
}

impl AsyncBufferWithOffset for SeekableAsyncOffsetReader {
    fn cursor(&self) -> u64 {
        self.as_ref().cursor()
    }
}
