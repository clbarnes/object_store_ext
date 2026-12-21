use std::{collections::HashMap, ops::Range};

use bytes::Bytes;
pub use futures::Stream;
use futures::stream::BoxStream;
use jiff::Timestamp;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;
pub type ByteIterator = Box<dyn Iterator<Item = Result<Bytes>> + Send>;
pub type MetaIterator = Box<dyn Iterator<Item = Result<ObjectMeta>> + Send>;
pub type ByteStream = BoxStream<'static, Result<Bytes>>;
pub type MetaStream = BoxStream<'static, Result<ObjectMeta>>;
pub type Attributes = HashMap<String, String>;

#[derive(Debug, Clone, Default)]
pub struct ObjectMeta {
    pub path: String,
    pub last_modified: Timestamp,
    pub size: u64,
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, Clone)]
pub enum GetRangeSpec {
    Bounded(Range<u64>),
    Offset(u64),
    Suffix(u64),
}

#[derive(Debug, Clone, Default)]
pub struct GetOptions {
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
    pub if_modified_since: Option<Timestamp>,
    pub if_unmodified_since: Option<Timestamp>,
    pub range: Option<GetRangeSpec>,
    pub version: Option<String>,
    pub head: bool,
}

/// Download metadata and body. The default body is a synchronous iterator.
pub struct GetResult<B = ByteIterator> {
    pub meta: ObjectMeta,
    pub range: Range<u64>,
    pub attributes: Attributes,
    pub body: B,
}

/// The same metadata with an asynchronous stream as the default body.
pub type GetResultAsync<S = ByteStream> = GetResult<S>;

impl<B> GetResult<B> {
    pub fn map_body<T>(self, map: impl FnOnce(B) -> T) -> GetResult<T> {
        GetResult {
            meta: self.meta,
            range: self.range,
            attributes: self.attributes,
            body: map(self.body),
        }
    }
}

#[derive(Debug, Default)]
pub struct ListResult {
    pub common_prefixes: Vec<String>,
    pub objects: Vec<ObjectMeta>,
}

#[derive(Debug, Clone, Default)]
pub struct PutResult {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub enum PutMode {
    #[default]
    Overwrite,
    Create,
    Update(PutResult),
}

#[derive(Debug, Clone)]
pub struct PutOptions {
    pub attributes: Attributes,
    pub tags: HashMap<String, String>,
    pub mode: PutMode,
    pub use_multipart: Option<bool>,
    pub chunk_size: usize,
    pub max_concurrency: usize,
}

impl Default for PutOptions {
    fn default() -> Self {
        Self {
            attributes: Default::default(),
            tags: Default::default(),
            mode: PutMode::Overwrite,
            use_multipart: None,
            chunk_size: 5 * 1024 * 1024,
            max_concurrency: 8,
        }
    }
}

pub trait Get {
    fn get(
        &self,
        path: &str,
        options: GetOptions,
    ) -> Result<GetResult<impl Iterator<Item = Result<Bytes>> + Send + 'static>>;
}

pub trait GetAsync {
    fn get_async(
        &self,
        path: &str,
        options: GetOptions,
    ) -> impl Future<
        Output = Result<GetResultAsync<impl Stream<Item = Result<Bytes>> + Send + 'static>>,
    > + Send;
}

pub trait Head {
    fn head(&self, path: &str) -> Result<ObjectMeta>;
}

pub trait HeadAsync {
    fn head_async(&self, path: &str) -> impl Future<Output = Result<ObjectMeta>> + Send;
}

pub trait GetRange {
    fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes>;
}

pub trait GetRangeAsync {
    fn get_range_async(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes>> + Send;
}

pub trait GetRanges {
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>>;
}

pub trait GetRangesAsync {
    fn get_ranges_async(
        &self,
        path: &str,
        ranges: &[Range<u64>],
    ) -> impl Future<Output = Result<Vec<Bytes>>> + Send;
}

pub trait List {
    fn list(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
    ) -> Result<impl Iterator<Item = Result<ObjectMeta>> + Send + 'static>;
}

/// Like obspec's list_async, returns a stream directly, not a future.
pub trait ListAsync {
    fn list_async(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
    ) -> Result<impl Stream<Item = Result<ObjectMeta>> + Send + 'static>;
}

pub trait ListWithDelimiter {
    fn list_with_delimiter(&self, prefix: Option<&str>) -> Result<ListResult>;
}

pub trait ListWithDelimiterAsync {
    fn list_with_delimiter_async(
        &self,
        prefix: Option<&str>,
    ) -> impl Future<Output = Result<ListResult>> + Send;
}

pub trait Put {
    fn put(
        &self,
        path: &str,
        body: impl Iterator<Item = Result<Bytes>> + Send + 'static,
        options: PutOptions,
    ) -> Result<PutResult>;
}

pub trait PutAsync {
    fn put_async(
        &self,
        path: &str,
        body: impl Stream<Item = Result<Bytes>> + Send + 'static,
        options: PutOptions,
    ) -> impl Future<Output = Result<PutResult>> + Send;
}

pub trait Delete {
    fn delete(&self, paths: Vec<String>) -> Result<()>;
}

pub trait DeleteAsync {
    fn delete_async(&self, paths: Vec<String>) -> impl Future<Output = Result<()>> + Send;
}

pub trait Copy {
    fn copy(&self, from: &str, to: &str, overwrite: bool) -> Result<()>;
}

pub trait CopyAsync {
    fn copy_async(
        &self,
        from: &str,
        to: &str,
        overwrite: bool,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait Rename {
    fn rename(&self, from: &str, to: &str, overwrite: bool) -> Result<()>;
}

pub trait RenameAsync {
    fn rename_async(
        &self,
        from: &str,
        to: &str,
        overwrite: bool,
    ) -> impl Future<Output = Result<()>> + Send;
}
