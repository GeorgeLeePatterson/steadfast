//! File reader wrapper with the ability to cleanup the file on drop.
use std::path::PathBuf;
use std::pin::Pin;

use pin_project::pin_project;
use tokio::fs::File;
use tokio::io::BufReader;
use tracing::{debug, error};

use crate::{AsyncBufferWithOffset, delegate_asyncbufread, delegate_asyncseek};

#[pin_project(PinnedDrop)]
pub struct FileReader {
    ident:  String,
    path:   Option<PathBuf>,
    #[pin]
    file:   BufReader<File>,
    cursor: u64,
}

impl FileReader {
    pub fn new(
        path: Option<PathBuf>,
        file: BufReader<File>,
        cursor: Option<u64>,
        ident: String,
    ) -> Self {
        Self { ident, path, file, cursor: cursor.unwrap_or_default() }
    }
}

impl AsyncBufferWithOffset for FileReader {
    fn cursor(&self) -> u64 { self.cursor }
}

delegate_asyncbufread!(FileReader, file, cursor);
delegate_asyncseek!(FileReader, file, cursor);

#[pin_project::pinned_drop]
impl PinnedDrop for FileReader {
    fn drop(self: Pin<&mut Self>) {
        if let Some(path) = self.path.as_ref() {
            debug!(?path, "{} attempting to remove file", self.ident);
            if let Err(error) = std::fs::remove_file(path) {
                error!(?error, "{} failed to remove file", self.ident);
            }
        }
    }
}
