use std::ops::Range;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use jiff::Timestamp;
use object_store::{Attribute, GetRange, ObjectStore, ObjectStoreExt};

use super::parse_path;
use crate::{GetOptions, GetRangeSpec, GetResultAsync, ListResult, ObjectMeta, Result, Stream};

fn to_chrono(ts: Timestamp) -> DateTime<Utc> {
    let ns = ts.as_nanosecond();
    DateTime::from_timestamp(
        ns.div_euclid(1_000_000_000) as i64,
        ns.rem_euclid(1_000_000_000) as u32,
    )
    .expect("jiff timestamps fit in chrono")
}

fn to_jiff(dt: DateTime<Utc>) -> Timestamp {
    let seconds = dt.timestamp();
    // Clamp chrono leap seconds and dates outside jiff's narrower range.
    let nanos = dt.timestamp_subsec_nanos().min(999_999_999);
    Timestamp::new(seconds, nanos as i32).unwrap_or(if seconds < 0 {
        Timestamp::MIN
    } else {
        Timestamp::MAX
    })
}

impl From<object_store::ObjectMeta> for ObjectMeta {
    fn from(m: object_store::ObjectMeta) -> Self {
        Self {
            path: m.location.to_string(),
            last_modified: to_jiff(m.last_modified),
            size: m.size,
            e_tag: m.e_tag,
            version: m.version,
        }
    }
}

impl From<GetOptions> for object_store::GetOptions {
    fn from(opts: GetOptions) -> Self {
        Self {
            if_match: opts.if_match,
            if_none_match: opts.if_none_match,
            if_modified_since: opts.if_modified_since.map(to_chrono),
            if_unmodified_since: opts.if_unmodified_since.map(to_chrono),
            range: opts.range.map(|range| match range {
                GetRangeSpec::Bounded(r) => GetRange::Bounded(r),
                GetRangeSpec::Offset(n) => GetRange::Offset(n),
                GetRangeSpec::Suffix(n) => GetRange::Suffix(n),
            }),
            head: opts.head,
            version: opts.version,
            ..Default::default()
        }
    }
}

impl From<object_store::GetResult> for GetResultAsync {
    fn from(result: object_store::GetResult) -> Self {
        get_result(result).map_body(StreamExt::boxed)
    }
}

fn get_result(
    result: object_store::GetResult,
) -> GetResultAsync<impl Stream<Item = Result<Bytes>> + Send + 'static> {
    let mut attributes = crate::Attributes::new();
    for (key, value) in result.attributes.iter() {
        let name = match key {
            Attribute::ContentDisposition => "Content-Disposition",
            Attribute::ContentEncoding => "Content-Encoding",
            Attribute::ContentLanguage => "Content-Language",
            Attribute::ContentType => "Content-Type",
            Attribute::CacheControl => "Cache-Control",
            Attribute::StorageClass => "Storage-Class",
            Attribute::Metadata(key) => key.as_ref(),
            _ => continue,
        };
        attributes.insert(name.to_owned(), value.as_ref().to_owned());
    }
    GetResultAsync {
        meta: result.meta.clone().into(),
        range: result.range.clone(),
        attributes,
        body: result.into_stream().map_err(Into::into),
    }
}

impl From<object_store::ListResult> for ListResult {
    fn from(list: object_store::ListResult) -> Self {
        Self {
            common_prefixes: list
                .common_prefixes
                .into_iter()
                .map(|p| p.to_string())
                .collect(),
            objects: list.objects.into_iter().map(Into::into).collect(),
        }
    }
}

pub async fn head(store: &(impl ObjectStore + ?Sized), path: &str) -> Result<ObjectMeta> {
    Ok(store.head(&parse_path(path)?).await?.into())
}

pub fn list(
    store: &(impl ObjectStore + ?Sized),
    prefix: Option<&str>,
    offset: Option<&str>,
) -> Result<impl Stream<Item = Result<ObjectMeta>> + Send + 'static> {
    let prefix = prefix.map(parse_path).transpose()?;
    let files = match offset {
        Some(o) => store.list_with_offset(prefix.as_ref(), &parse_path(o)?),
        None => store.list(prefix.as_ref()),
    };
    Ok(files.map_ok(Into::into).map_err(Into::into))
}

pub async fn delimiter(
    store: &(impl ObjectStore + ?Sized),
    prefix: Option<&str>,
) -> Result<ListResult> {
    let prefix = prefix.map(parse_path).transpose()?;
    Ok(store.list_with_delimiter(prefix.as_ref()).await?.into())
}

pub async fn get_range(
    store: &(impl ObjectStore + ?Sized),
    path: &str,
    range: Range<u64>,
) -> Result<Bytes> {
    Ok(store.get_range(&parse_path(path)?, range).await?)
}

pub async fn get_ranges(
    store: &(impl ObjectStore + ?Sized),
    path: &str,
    ranges: &[Range<u64>],
) -> Result<Vec<Bytes>> {
    Ok(store.get_ranges(&parse_path(path)?, ranges).await?)
}

pub async fn get(
    store: &(impl ObjectStore + ?Sized),
    path: &str,
    options: GetOptions,
) -> Result<GetResultAsync<impl Stream<Item = Result<Bytes>> + Send + 'static>> {
    let result = store.get_opts(&parse_path(path)?, options.into()).await?;
    Ok(get_result(result))
}

#[test]
fn timestamp_roundtrip() {
    for ts in [
        Timestamp::MIN,
        Timestamp::new(0, -1).unwrap(),
        Timestamp::UNIX_EPOCH,
        Timestamp::MAX,
    ] {
        assert_eq!(to_jiff(to_chrono(ts)), ts);
    }
}
