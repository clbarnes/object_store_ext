//! Sparse, sequential reading of byte ranges from an [`ObjectStore`].

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, Result};

/// Identifies a specific version of the zip file in the wrapped store,
/// so that every ranged read is made against the same object.
#[derive(Debug, Clone)]
pub(crate) struct Source {
    pub store: Arc<dyn ObjectStore>,
    pub location: Path,
    pub size: u64,
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

impl Source {
    fn options(&self, range: Range<u64>) -> GetOptions {
        GetOptions {
            if_match: self.e_tag.clone(),
            version: self.version.clone(),
            range: Some(GetRange::Bounded(range)),
            ..Default::default()
        }
    }

    /// Open a stream over the given range of the zip file.
    pub async fn stream(&self, range: Range<u64>) -> Result<BoxStream<'static, Result<Bytes>>> {
        tracing::trace!(?range, location = %self.location, "streaming range");
        Ok(self
            .store
            .get_opts(&self.location, self.options(range))
            .await?
            .into_stream())
    }

    /// Fetch the given range of the zip file into memory.
    pub async fn fetch(&self, range: Range<u64>) -> Result<Bytes> {
        tracing::trace!(?range, location = %self.location, "fetching range");
        self.store
            .get_opts(&self.location, self.options(range))
            .await?
            .bytes()
            .await
    }
}

/// Reads sequentially from `pos`, lazily issuing a single open-ended ranged request.
///
/// Like a `BufReader`, the underlying stream may fetch ahead of what has been
/// consumed; it is the consumer's job to stop reading, after which the stream
/// is dropped. If the stream ends early, a new request resumes from `pos`.
pub(crate) struct SequentialReader {
    source: Source,
    pos: u64,
    stream: Option<BoxStream<'static, Result<Bytes>>>,
    pending: Bytes,
}

impl SequentialReader {
    pub fn new(source: Source, start: u64) -> Self {
        Self {
            source,
            pos: start,
            stream: None,
            pending: Bytes::new(),
        }
    }

    /// Read into `buf`, returning the number of bytes written; 0 means EOF.
    pub async fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        while self.pending.is_empty() {
            if let Some(stream) = self.stream.as_mut() {
                match stream.next().await {
                    Some(chunk) => {
                        self.pending = chunk?;
                        continue;
                    }
                    None => self.stream = None,
                }
            }
            if self.pos >= self.source.size {
                return Ok(0);
            }
            self.stream = Some(self.source.stream(self.pos..self.source.size).await?);
        }
        let n = buf.len().min(self.pending.len());
        buf[..n].copy_from_slice(&self.pending.split_to(n));
        self.pos += n as u64;
        Ok(n)
    }
}
