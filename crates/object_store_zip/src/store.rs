use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use rc_zip::fsm::{ArchiveFsm, EntryFsm, FsmResult};
use rc_zip::parse::{LocalFileHeader, Method};
use rc_zip::{Archive, Entry};
use tokio::sync::OnceCell;
use winnow::error::{ErrMode, Needed};
use winnow::{Parser, Partial};

use crate::info::{ArchiveInfo, EntryInfo};
use crate::reader::{SequentialReader, Source};
use crate::time::to_chrono;

const STORE: &str = "ZipStore";

/// Initial number of bytes to fetch when parsing a local file header,
/// grown as the parser reports it needs more. Generous so that a single
/// request almost always suffices: latency matters more than a little extra data.
const HEADER_FETCH_LEN: u64 = 1024;
/// Size of the decompression output buffer.
const OUT_BUF_LEN: usize = 64 * 1024;

fn generic(source: impl Into<Box<dyn std::error::Error + Send + Sync + 'static>>) -> Error {
    Error::Generic {
        store: STORE,
        source: source.into(),
    }
}

fn not_supported(op: &str) -> Error {
    Error::NotSupported {
        source: format!("{STORE} is read-only: {op} is not supported").into(),
    }
}

fn not_found(path: &Path) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: "no such file in zip archive".into(),
    }
}

/// A read-only [`ObjectStore`] exposing the files inside a zip archive,
/// which itself is stored in another [`ObjectStore`].
///
/// Only the parts of the archive which are needed are fetched:
/// the archive's metadata and central directory once, lazily (see [`ZipStore::prepare`]),
/// then the byte range of each entry as it is read.
/// Uses [rc_zip]'s sans-I/O state machines to drive ranged reads
/// against the wrapped store.
///
/// Reads are pinned to the e-tag/version of the archive seen when prepared,
/// so that a modified archive results in an error rather than corrupt data.
///
/// Uncompressed ("stored") entries support efficient ranged reads;
/// ranged reads on compressed entries must decompress from the start of the entry.
pub struct ZipStore {
    inner: Arc<Inner>,
}

struct Inner {
    store: Arc<dyn ObjectStore>,
    location: Path,
    expected: Expected,
    /// Populated at most once, by [`Inner::prepare`].
    prepared: OnceCell<Arc<Prepared>>,
}

/// Expected metadata of the archive, checked by [`ZipStore::prepare`].
///
/// Mirrors the conditional fields of [`GetOptions`], and is checked with
/// [`GetOptions::check_preconditions`] so the semantics are identical.
#[derive(Debug, Clone, Default)]
struct Expected {
    e_tag: Option<String>,
    modified_since: Option<DateTime<Utc>>,
    unmodified_since: Option<DateTime<Utc>>,
}

impl Expected {
    fn check(&self, meta: &ObjectMeta) -> Result<()> {
        GetOptions {
            if_match: self.e_tag.clone(),
            if_modified_since: self.modified_since,
            if_unmodified_since: self.unmodified_since,
            ..Default::default()
        }
        .check_preconditions(meta)
    }
}

/// Data derived from the archive's metadata and central directory.
struct Prepared {
    source: Source,
    archive_meta: ObjectMeta,
    info: ArchiveInfo,
    /// Entries of the archive, for indexed access.
    entries: Vec<Entry>,
    /// Map from path in the zip to index in the archive's entries.
    files: BTreeMap<Path, usize>,
    /// Absolute offset of entry data, after parsing local headers.
    /// A cell is inserted on first request, so concurrent callers share one fetch.
    data_offsets: Mutex<HashMap<usize, Arc<OnceCell<u64>>>>,
}

impl fmt::Debug for ZipStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZipStore")
            .field("store", &self.inner.store)
            .field("location", &self.inner.location)
            .field("n_files", &self.inner.prepared.get().map(|p| p.files.len()))
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ZipStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ZipStore({}, {})", self.inner.store, self.inner.location)
    }
}

/// Builder for a [`ZipStore`], for setting options which are fixed once built.
#[derive(Debug, Clone)]
pub struct ZipStoreBuilder {
    store: Arc<dyn ObjectStore>,
    location: Path,
    expected: Expected,
}

impl ZipStoreBuilder {
    /// Start building a store for the zip archive at `location` in `store`.
    pub fn new(store: Arc<dyn ObjectStore>, location: Path) -> Self {
        Self {
            store,
            location,
            expected: Expected::default(),
        }
    }

    /// Require the archive to have this e-tag (like [`GetOptions::if_match`]).
    ///
    /// [`ZipStore::prepare`] fails with [`Error::Precondition`] if the store
    /// reports a different e-tag, or none at all.
    /// `"*"` matches any e-tag, and a comma-separated list matches any of its members.
    ///
    /// When set, [`with_unmodified_since`](Self::with_unmodified_since) is ignored.
    pub fn with_etag(mut self, e_tag: impl Into<String>) -> Self {
        self.expected.e_tag = Some(e_tag.into());
        self
    }

    /// Require the archive to have been modified after this time
    /// (like [`GetOptions::if_modified_since`]).
    ///
    /// [`ZipStore::prepare`] fails with [`Error::NotModified`] if the archive's
    /// last-modified time is at or before `since`.
    pub fn with_modified_since(mut self, since: jiff::Timestamp) -> Self {
        self.expected.modified_since = Some(to_chrono(since));
        self
    }

    /// Require the archive not to have been modified after this time
    /// (like [`GetOptions::if_unmodified_since`]).
    ///
    /// [`ZipStore::prepare`] fails with [`Error::Precondition`] if the archive's
    /// last-modified time is after `since`.
    /// Ignored if [`with_etag`](Self::with_etag) is set.
    pub fn with_unmodified_since(mut self, since: jiff::Timestamp) -> Self {
        self.expected.unmodified_since = Some(to_chrono(since));
        self
    }

    /// Build the store. No I/O is performed.
    pub fn build(self) -> ZipStore {
        ZipStore {
            inner: Arc::new(Inner {
                store: self.store,
                location: self.location,
                expected: self.expected,
                prepared: OnceCell::new(),
            }),
        }
    }
}

impl ZipStore {
    /// Wrap the zip archive at `location` in `store`, with default options.
    ///
    /// No I/O is performed until [`ZipStore::prepare`] is called,
    /// which happens automatically before any [`ObjectStore`] operation.
    /// Use [`ZipStore::builder`] to set options.
    pub fn new(store: Arc<dyn ObjectStore>, location: Path) -> Self {
        ZipStoreBuilder::new(store, location).build()
    }

    /// Start building a store for the zip archive at `location` in `store`.
    pub fn builder(store: Arc<dyn ObjectStore>, location: Path) -> ZipStoreBuilder {
        ZipStoreBuilder::new(store, location)
    }

    /// Read the archive's metadata and central directory, if not already done.
    ///
    /// Idempotent and safe to call concurrently: the I/O happens at most once
    /// on success. If it fails, the error is returned and a later call will retry.
    pub async fn prepare(&self) -> Result<()> {
        self.inner.prepare().await.map(|_| ())
    }

    /// Whether [`ZipStore::prepare`] has completed successfully.
    pub fn is_prepared(&self) -> bool {
        self.inner.prepared.initialized()
    }

    /// Metadata of the zip archive's contents, from its central directory, if prepared.
    pub fn archive_info(&self) -> Option<&ArchiveInfo> {
        self.inner.prepared.get().map(|p| &p.info)
    }

    /// Metadata of the zip archive itself in the wrapped store, if prepared.
    pub fn archive_meta(&self) -> Option<&ObjectMeta> {
        self.inner.prepared.get().map(|p| &p.archive_meta)
    }
}

impl Inner {
    async fn prepare(&self) -> Result<&Arc<Prepared>> {
        self.prepared
            .get_or_try_init(|| async {
                Prepared::load(self.store.clone(), self.location.clone(), &self.expected)
                    .await
                    .map(Arc::new)
            })
            .await
    }
}

impl Prepared {
    async fn load(
        store: Arc<dyn ObjectStore>,
        location: Path,
        expected: &Expected,
    ) -> Result<Self> {
        tracing::debug!(%location, "reading zip central directory");
        let archive_meta = store.head(&location).await?;
        expected.check(&archive_meta)?;
        let source = Source {
            store,
            location,
            size: archive_meta.size,
            e_tag: archive_meta.e_tag.clone(),
            version: archive_meta.version.clone(),
        };
        let archive = read_archive(&source).await?;
        let entries: Vec<Entry> = archive.entries().cloned().collect();

        let mut files = BTreeMap::new();
        for (idx, entry) in entries.iter().enumerate() {
            if !matches!(entry.kind(), rc_zip::EntryKind::File) {
                continue;
            }
            let Some(name) = entry.sanitized_name() else {
                tracing::warn!(name = entry.name, "skipping zip entry with unsafe name");
                continue;
            };
            match Path::parse(name) {
                Ok(p) => {
                    if files.insert(p, idx).is_some() {
                        tracing::warn!(name, "duplicate zip entry; using the last");
                    }
                }
                Err(e) => tracing::warn!(name, error = %e, "skipping zip entry with invalid path"),
            }
        }

        let mut paths: Vec<Option<Path>> = vec![None; entries.len()];
        for (path, idx) in &files {
            paths[*idx] = Some(path.clone());
        }
        let info = ArchiveInfo {
            size: archive.size(),
            comment: archive.comment().to_owned(),
            encoding: archive.encoding().into(),
            entries: entries
                .iter()
                .zip(paths)
                .map(|(e, p)| EntryInfo::from_entry(e, p))
                .collect(),
        };

        Ok(Self {
            source,
            archive_meta,
            info,
            entries,
            files,
            data_offsets: Default::default(),
        })
    }

    fn entry(&self, idx: usize) -> &Entry {
        // indices come from enumerating the entries
        &self.entries[idx]
    }

    fn lookup(&self, location: &Path) -> Result<(usize, &Entry)> {
        let idx = *self
            .files
            .get(location)
            .ok_or_else(|| not_found(location))?;
        Ok((idx, self.entry(idx)))
    }

    fn object_meta(&self, location: &Path, entry: &Entry) -> ObjectMeta {
        let e_tag = match &self.archive_meta.e_tag {
            Some(t) => format!("{t}:{:x}:{:08x}", entry.header_offset, entry.crc32),
            None => format!("{:x}:{:08x}", entry.header_offset, entry.crc32),
        };
        ObjectMeta {
            location: location.clone(),
            last_modified: entry.modified,
            size: entry.uncompressed_size,
            e_tag: Some(e_tag),
            version: None,
        }
    }

    /// Absolute offset of the entry's data, which requires reading the local header.
    ///
    /// The header is fetched at most once per entry, even under concurrent calls;
    /// if the fetch fails, a later call will retry.
    async fn data_offset(&self, idx: usize, entry: &Entry) -> Result<u64> {
        let cell = Arc::clone(self.data_offsets.lock().unwrap().entry(idx).or_default());
        cell.get_or_try_init(|| self.read_data_offset(entry))
            .await
            .copied()
    }

    async fn read_data_offset(&self, entry: &Entry) -> Result<u64> {
        let start = entry.header_offset;
        let mut fetch_len = HEADER_FETCH_LEN;
        let header_len = loop {
            let end = (start + fetch_len).min(self.source.size);
            let buf = self.source.fetch(start..end).await?;
            let mut input = Partial::new(&buf[..]);
            match LocalFileHeader::parser.parse_next(&mut input) {
                Ok(_) => break (buf.len() - input.len()) as u64,
                Err(ErrMode::Incomplete(needed)) if end < self.source.size => {
                    fetch_len += match needed {
                        Needed::Size(n) => n.get() as u64,
                        Needed::Unknown => fetch_len,
                    }
                }
                Err(_) => return Err(generic("invalid local file header")),
            }
        };
        Ok(start + header_len)
    }

    fn entry_stream(
        &self,
        entry: &Entry,
        range: std::ops::Range<u64>,
    ) -> BoxStream<'static, Result<Bytes>> {
        let state = DecompressState {
            reader: SequentialReader::new(self.source.clone(), entry.header_offset),
            fsm: Some(EntryFsm::new(Some(entry.clone()), None)),
            out: vec![0; OUT_BUF_LEN],
            // Only a read of the whole entry can be validated against the CRC.
            validate: range.start == 0 && range.end == entry.uncompressed_size,
            skip: range.start,
            remaining: range.end - range.start,
        };
        stream::try_unfold(state, DecompressState::next).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> Vec<Result<ObjectMeta>> {
        self.files
            .iter()
            .filter(|(p, _)| prefix.is_none_or(|pre| p.prefix_matches(pre)))
            .map(|(p, idx)| Ok(self.object_meta(p, self.entry(*idx))))
            .collect()
    }

    fn list_with_delimiter(&self, prefix: Option<&Path>) -> ListResult {
        let root = Path::default();
        let prefix = prefix.unwrap_or(&root);
        let mut common_prefixes = BTreeSet::new();
        let mut objects = Vec::new();
        for (path, idx) in &self.files {
            let Some(mut rest) = path.prefix_match(prefix) else {
                continue;
            };
            let Some(first) = rest.next() else {
                continue;
            };
            if rest.next().is_some() {
                common_prefixes.insert(prefix.clone().join(first));
            } else {
                objects.push(self.object_meta(path, self.entry(*idx)));
            }
        }
        ListResult {
            common_prefixes: common_prefixes.into_iter().collect(),
            objects,
            extensions: Default::default(),
        }
    }
}

struct DecompressState {
    reader: SequentialReader,
    fsm: Option<EntryFsm>,
    out: Vec<u8>,
    /// Whether to drive the FSM to completion after the range is emitted,
    /// so it validates size and CRC (and reads any data descriptor).
    validate: bool,
    /// Decompressed bytes still to be skipped before the requested range.
    skip: u64,
    /// Decompressed bytes remaining in the requested range.
    remaining: u64,
}

impl DecompressState {
    async fn next(mut self) -> Result<Option<(Bytes, Self)>> {
        loop {
            if self.remaining == 0 && !self.validate {
                // Partial read: stop early, dropping the FSM and the underlying
                // request. CRC validation is impossible without the whole entry.
                return Ok(None);
            }
            let Some(mut fsm) = self.fsm.take() else {
                return Ok(None);
            };
            if fsm.wants_read() {
                let n = self.reader.read(fsm.space()).await?;
                fsm.fill(n);
            }
            match fsm.process(&mut self.out).map_err(generic)? {
                FsmResult::Continue((fsm, outcome)) => {
                    self.fsm = Some(fsm);
                    let mut chunk = &self.out[..outcome.bytes_written];
                    let skip = (self.skip as usize).min(chunk.len());
                    chunk = &chunk[skip..];
                    self.skip -= skip as u64;
                    let take = (self.remaining as usize).min(chunk.len());
                    if self.validate && take < chunk.len() {
                        return Err(generic("zip entry larger than expected size"));
                    }
                    if take > 0 {
                        self.remaining -= take as u64;
                        let bytes = Bytes::copy_from_slice(&chunk[..take]);
                        return Ok(Some((bytes, self)));
                    }
                }
                FsmResult::Done(_) => {
                    if self.remaining != 0 {
                        return Err(generic("zip entry ended before expected size"));
                    }
                    return Ok(None);
                }
            }
        }
    }
}

async fn read_archive(source: &Source) -> Result<Archive> {
    let mut fsm = ArchiveFsm::new(source.size);
    loop {
        if let Some(offset) = fsm.wants_read() {
            let len = fsm.space().len() as u64;
            let end = (offset + len).min(source.size);
            let n = if end > offset {
                let bytes = source.fetch(offset..end).await?;
                let n = bytes.len().min(len as usize);
                fsm.space()[..n].copy_from_slice(&bytes[..n]);
                n
            } else {
                0
            };
            fsm.fill(n);
        }
        fsm = match fsm.process().map_err(generic)? {
            FsmResult::Continue(fsm) => fsm,
            FsmResult::Done(archive) => return Ok(archive),
        };
    }
}

#[async_trait]
impl ObjectStore for ZipStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> Result<PutResult> {
        Err(not_supported("put"))
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(not_supported("put_multipart"))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let prep = self.inner.prepare().await?;
        let (idx, entry) = prep.lookup(location)?;
        let meta = prep.object_meta(location, entry);
        options.check_preconditions(&meta)?;

        let range = match &options.range {
            Some(r) => r.as_range(meta.size).map_err(generic)?,
            None => 0..meta.size,
        };

        let payload = if options.head || range.is_empty() {
            stream::empty().boxed()
        } else if entry.flags & 1 != 0 {
            return Err(Error::NotSupported {
                source: format!("{location} is encrypted").into(),
            });
        } else if matches!(entry.method, Method::Store) && options.range.is_some() {
            // Uncompressed: read the requested bytes directly.
            let data = prep.data_offset(idx, entry).await?;
            prep.source
                .stream(data + range.start..data + range.end)
                .await?
        } else {
            prep.entry_stream(entry, range.clone())
        };

        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        locations.map(|_| Err(not_supported("delete"))).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        stream::once(async move {
            let prep = inner.prepare().await?;
            Ok::<_, Error>(stream::iter(prep.list(prefix.as_ref())))
        })
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        Ok(self.inner.prepare().await?.list_with_delimiter(prefix))
    }

    async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> Result<()> {
        Err(not_supported("copy"))
    }
}
