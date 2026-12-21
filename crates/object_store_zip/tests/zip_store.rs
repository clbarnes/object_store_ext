use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use object_store_zip::ZipStore;
use zip::write::SimpleFileOptions;

/// Counts bytes actually pulled from the inner store's response streams,
/// and the number of (non-head) get requests.
#[derive(Debug)]
struct Counting {
    inner: InMemory,
    bytes: Arc<AtomicU64>,
    requests: AtomicU64,
}

impl std::fmt::Display for Counting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counting")
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        if !o.head {
            self.requests.fetch_add(1, Ordering::SeqCst);
        }
        let mut r = self.inner.get_opts(l, o).await?;
        let counter = Arc::clone(&self.bytes);
        // Re-chunk small, like a network stream, and count what is consumed.
        // The inner store is in-memory, so this is always a stream; but the
        // `File` variant exists when object_store's `fs` feature is enabled
        // (e.g. via feature unification in the workspace).
        let s = match std::mem::replace(
            &mut r.payload,
            GetResultPayload::Stream(futures::stream::empty().boxed()),
        ) {
            GetResultPayload::Stream(s) => s,
            #[allow(unreachable_patterns)]
            _ => unreachable!("InMemory always returns a stream"),
        };
        let s = s
            .map_ok(|b| {
                let chunks: Vec<Result<Bytes>> = b
                    .chunks(4096)
                    .map(|c| Ok(Bytes::copy_from_slice(c)))
                    .collect();
                futures::stream::iter(chunks)
            })
            .try_flatten()
            .inspect_ok(move |b| {
                counter.fetch_add(b.len() as u64, Ordering::SeqCst);
            })
            .boxed();
        r.payload = GetResultPayload::Stream(s);
        Ok(r)
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, f: &Path, t: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(f, t, o).await
    }
}

fn big(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn make_zip() -> Vec<u8> {
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    w.set_comment("archive comment").unwrap();
    let stored = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    let deflated =
        SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    w.add_directory("a/", stored).unwrap();
    w.start_file("a/stored.bin", stored).unwrap();
    w.write_all(&big(1_000_000, 1)).unwrap();
    w.start_file("a/b/deflated.bin", deflated).unwrap();
    w.write_all(&big(1_000_000, 2)).unwrap();
    w.start_file("top.txt", deflated).unwrap();
    w.write_all(b"hello zip").unwrap();
    w.finish().unwrap().into_inner()
}

async fn setup() -> (Arc<Counting>, ZipStore, u64) {
    let zip = make_zip();
    let len = zip.len() as u64;
    let store = Arc::new(Counting {
        inner: InMemory::new(),
        bytes: Default::default(),
        requests: Default::default(),
    });
    let loc = Path::from("archive.zip");
    store.put(&loc, zip.into()).await.unwrap();
    let zs = ZipStore::new(store.clone(), loc);
    assert!(!zs.is_prepared());
    assert!(zs.archive_comment().is_none());
    assert_eq!(store.bytes.load(Ordering::SeqCst), 0);
    zs.prepare().await.unwrap();
    let after = store.bytes.load(Ordering::SeqCst);
    // idempotent: no further I/O
    zs.prepare().await.unwrap();
    assert_eq!(store.bytes.load(Ordering::SeqCst), after);
    assert!(zs.is_prepared());
    (store, zs, len)
}

#[tokio::test]
async fn lazy_prepare_on_op() {
    let (store, _, _) = setup().await;
    let zs = ZipStore::new(store.clone(), "archive.zip".into());
    let (a, b) = tokio::join!(
        zs.list_with_delimiter(None),
        zs.list(None).try_collect::<Vec<_>>()
    );
    assert_eq!(a.unwrap().objects.len(), 1);
    assert_eq!(b.unwrap().len(), 3);
    assert_eq!(zs.archive_comment(), Some("archive comment"));

    let missing = ZipStore::new(store, "nope.zip".into());
    assert!(missing.list_with_delimiter(None).await.is_err());
    assert!(!missing.is_prepared());
}

#[tokio::test]
async fn normalized_file_keys() {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let method = if cfg!(feature = "deflate") {
        zip::CompressionMethod::Deflated
    } else {
        zip::CompressionMethod::Stored
    };
    let options = SimpleFileOptions::default().compression_method(method);
    for name in ["dir/a%20b", "other", "/dir/a%20b"] {
        writer.start_file(name, options).unwrap();
        writer.write_all(name.as_bytes()).unwrap();
    }
    let zip = writer.finish().unwrap().into_inner();
    let store = Arc::new(InMemory::new());
    let path = Path::from("archive.zip");
    store.put(&path, zip.into()).await.unwrap();
    let zs = ZipStore::new(store, path);
    let key = Path::parse("dir/a%20b").unwrap();
    let data = zs.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(zs.archive_comment(), Some(""));
    assert_eq!(data, &b"/dir/a%20b"[..]);
    assert_eq!(zs.head(&key).await.unwrap().location, key);
    let listing = zs.list_with_delimiter(Some(&"dir".into())).await.unwrap();
    assert_eq!(listing.objects.len(), 1);
    assert_eq!(listing.objects[0].location, key);
}

#[tokio::test]
async fn sorted_prefix_ranges() {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for name in ["dir/z", "dir.txt", "dir", "dir/a/b", "directory", "dir/a"] {
        writer.start_file(name, options).unwrap();
        writer.write_all(name.as_bytes()).unwrap();
    }
    let zip = writer.finish().unwrap().into_inner();
    let store = Arc::new(InMemory::new());
    let path = Path::from("archive.zip");
    store.put(&path, zip.into()).await.unwrap();
    let zs = ZipStore::new(store, path);
    let prefix = Path::from("dir");
    let matches: Vec<_> = zs
        .list(Some(&prefix))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(matches, ["dir", "dir/a", "dir/a/b", "dir/z"]);
    let listing = zs.list_with_delimiter(Some(&prefix)).await.unwrap();
    assert_eq!(listing.common_prefixes, [Path::from("dir/a")]);
    assert_eq!(listing.objects.len(), 2);
    assert_eq!(listing.objects[0].location, Path::from("dir/a"));
    assert_eq!(listing.objects[1].location, Path::from("dir/z"));
    let mut partial = zs.list(Some(&"di".into()));
    assert!(partial.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn list_and_read() {
    let (_, zs, _) = setup().await;

    let all: Vec<_> = zs
        .list(None)
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(all, ["a/b/deflated.bin", "a/stored.bin", "top.txt"]);

    let lr = zs.list_with_delimiter(Some(&"a".into())).await.unwrap();
    assert_eq!(lr.common_prefixes, vec![Path::from("a/b")]);
    assert_eq!(lr.objects.len(), 1);
    assert_eq!(lr.objects[0].location, Path::from("a/stored.bin"));

    let top = zs.list_with_delimiter(None).await.unwrap();
    assert_eq!(top.common_prefixes, vec![Path::from("a")]);
    assert_eq!(top.objects[0].location, Path::from("top.txt"));

    assert_eq!(
        zs.get(&"top.txt".into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        &b"hello zip"[..]
    );
    let d = zs.get(&"a/b/deflated.bin".into()).await.unwrap();
    assert_eq!(d.meta.size, 1_000_000);
    assert_eq!(d.bytes().await.unwrap(), big(1_000_000, 2));
    let s = zs.get(&"a/stored.bin".into()).await.unwrap();
    assert_eq!(s.bytes().await.unwrap(), big(1_000_000, 1));

    assert!(matches!(
        zs.get(&"nope".into()).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert!(zs.put(&"x".into(), PutPayload::default()).await.is_err());
}

#[tokio::test]
async fn ranges_are_sparse() {
    let (store, zs, len) = setup().await;
    let before = store.bytes.load(Ordering::SeqCst);
    assert!(
        before < len / 4,
        "central directory read fetched {before} of {len}"
    );

    let expected = big(1_000_000, 1);
    let got = zs
        .get_range(&"a/stored.bin".into(), 500_000..500_100)
        .await
        .unwrap();
    assert_eq!(got, expected[500_000..500_100]);
    let used = store.bytes.load(Ordering::SeqCst) - before;
    // 1 KiB local header fetch + the 100 requested bytes
    assert!(used <= 1024 + 100, "stored range read fetched {used} bytes");

    let expected = big(1_000_000, 2);
    let opts = GetOptions {
        range: Some(GetRange::Suffix(10)),
        ..Default::default()
    };
    let got = zs
        .get_opts(&"a/b/deflated.bin".into(), opts)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got, expected[expected.len() - 10..]);

    let before = store.bytes.load(Ordering::SeqCst);
    zs.get(&"top.txt".into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let used = store.bytes.load(Ordering::SeqCst) - before;
    assert!(used < 1000, "small entry read fetched {used} bytes");
}

#[tokio::test]
async fn stored_header_is_cached() {
    let (store, zs, _) = setup().await;
    let expected = big(1_000_000, 1);
    let loc = Path::from("a/stored.bin");
    let before = store.requests.load(Ordering::SeqCst);

    let a = zs.get_range(&loc, 10..20).await.unwrap();
    let b = zs.get_range(&loc, 900_000..900_050).await.unwrap();
    assert_eq!(a, expected[10..20]);
    assert_eq!(b, expected[900_000..900_050]);

    // one for the local header, one per range
    assert_eq!(store.requests.load(Ordering::SeqCst) - before, 3);
}

#[tokio::test]
async fn archive_metadata() {
    let (_, zs, len) = setup().await;
    assert_eq!(zs.archive_meta().unwrap().size, len);
    assert_eq!(zs.archive_comment(), Some("archive comment"));
    for path in ["a", "missing"] {
        assert!(matches!(
            zs.head(&path.into()).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    for path in ["a/stored.bin", "a/b/deflated.bin"] {
        let meta = zs.head(&path.into()).await.unwrap();
        assert_eq!(meta.location, Path::from(path));
        assert_eq!(meta.size, 1_000_000);
    }
}

#[tokio::test]
async fn expected_metadata() {
    let (store, zs, _) = setup().await;
    let meta = zs.archive_meta().unwrap().clone();
    let loc = Path::from("archive.zip");
    let is_precondition =
        |r: Result<()>| matches!(r, Err(object_store::Error::Precondition { .. }));
    let is_not_modified = |r: Result<()>| matches!(r, Err(object_store::Error::NotModified { .. }));

    let last_modified = jiff::Timestamp::new(
        meta.last_modified.timestamp(),
        meta.last_modified.timestamp_subsec_nanos() as i32,
    )
    .unwrap();

    let ok = ZipStore::builder(store.clone(), loc.clone())
        .with_etag(meta.e_tag.clone().unwrap())
        .build();
    ok.prepare().await.unwrap();

    let bad_etag = ZipStore::builder(store.clone(), loc.clone())
        .with_etag("nope")
        .build();
    assert!(is_precondition(bad_etag.prepare().await));
    assert!(!bad_etag.is_prepared());
    // ops fail too
    assert!(bad_etag.list_with_delimiter(None).await.is_err());

    let sec = jiff::SignedDuration::from_secs(1);
    let t = last_modified;
    let since = |modified: Option<jiff::Timestamp>, unmodified: Option<jiff::Timestamp>| {
        let mut b = ZipStore::builder(store.clone(), loc.clone());
        if let Some(m) = modified {
            b = b.with_modified_since(m);
        }
        if let Some(u) = unmodified {
            b = b.with_unmodified_since(u);
        }
        b.build()
    };

    // modified since: last_modified > since, else NotModified
    since(Some(t - sec), None).prepare().await.unwrap();
    assert!(is_not_modified(since(Some(t), None).prepare().await));
    assert!(is_not_modified(since(Some(t + sec), None).prepare().await));

    // unmodified since: last_modified <= since, else Precondition
    since(None, Some(t)).prepare().await.unwrap();
    since(None, Some(t + sec)).prepare().await.unwrap();
    assert!(is_precondition(since(None, Some(t - sec)).prepare().await));

    // both: last_modified in (modified, unmodified]
    since(Some(t - sec), Some(t)).prepare().await.unwrap();
    assert!(is_not_modified(
        since(Some(t), Some(t + sec)).prepare().await
    ));
    assert!(is_precondition(
        since(Some(t - sec * 2), Some(t - sec)).prepare().await
    ));

    // a matching e-tag takes precedence over unmodified-since, as in object_store
    ZipStore::builder(store.clone(), loc.clone())
        .with_etag(meta.e_tag.clone().unwrap())
        .with_unmodified_since(t - sec)
        .build()
        .prepare()
        .await
        .unwrap();
}

#[tokio::test]
async fn stored_header_is_fetched_once_concurrently() {
    let (store, zs, _) = setup().await;
    let expected = big(1_000_000, 1);
    let loc = Path::from("a/stored.bin");
    let before = store.requests.load(Ordering::SeqCst);

    let (a, b) = tokio::join!(
        zs.get_range(&loc, 10..20),
        zs.get_range(&loc, 900_000..900_050)
    );
    assert_eq!(a.unwrap(), expected[10..20]);
    assert_eq!(b.unwrap(), expected[900_000..900_050]);

    assert_eq!(store.requests.load(Ordering::SeqCst) - before, 3);
}
