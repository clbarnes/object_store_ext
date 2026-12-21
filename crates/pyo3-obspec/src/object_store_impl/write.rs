use futures::{StreamExt, TryStreamExt, stream};
use object_store::{
    Attribute, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions,
    UpdateVersion, WriteMultipart,
};

use super::parse_path;
use crate::{Bytes, PutResult, Result, Stream};

impl From<crate::PutOptions> for PutOptions {
    fn from(input: crate::PutOptions) -> Self {
        let mode = match input.mode {
            crate::PutMode::Overwrite => PutMode::Overwrite,
            crate::PutMode::Create => PutMode::Create,
            crate::PutMode::Update(v) => PutMode::Update(UpdateVersion {
                e_tag: v.e_tag,
                version: v.version,
            }),
        };
        let mut options = Self {
            mode,
            ..Default::default()
        };
        for (key, value) in input.attributes {
            let key = match key.as_str() {
                "Content-Disposition" => Attribute::ContentDisposition,
                "Content-Encoding" => Attribute::ContentEncoding,
                "Content-Language" => Attribute::ContentLanguage,
                "Content-Type" => Attribute::ContentType,
                "Cache-Control" => Attribute::CacheControl,
                "Storage-Class" => Attribute::StorageClass,
                _ => Attribute::Metadata(key.into()),
            };
            options.attributes.insert(key, value.into());
        }
        for (key, value) in input.tags {
            options.tags.push(&key, &value);
        }
        options
    }
}

pub async fn put(
    store: &(impl ObjectStore + ?Sized),
    path: &str,
    input: impl Stream<Item = Result<Bytes>> + Send,
    options: crate::PutOptions,
) -> Result<PutResult> {
    let path = parse_path(path)?;
    let chunk_size = options.chunk_size;
    let concurrency = options.max_concurrency;
    if chunk_size == 0 || concurrency == 0 {
        return Err("chunk_size and max_concurrency must be positive".into());
    }
    let multipart = match options.mode {
        crate::PutMode::Overwrite => options.use_multipart,
        _ => Some(false),
    };
    let options = PutOptions::from(options);
    let mut input = std::pin::pin!(input);
    let mut prefix = Vec::new();
    let mut size = 0;
    while !multipart.unwrap_or(size >= chunk_size) {
        let Some(chunk) = input.try_next().await? else {
            break;
        };
        size += chunk.len();
        if !chunk.is_empty() {
            prefix.push(chunk);
        }
    }
    let result = if multipart.unwrap_or(size >= chunk_size) {
        let opts = PutMultipartOptions {
            tags: options.tags,
            attributes: options.attributes,
            ..Default::default()
        };
        let upload = store.put_multipart_opts(&path, opts).await?;
        let mut writer = WriteMultipart::new_with_chunk_size(upload, chunk_size);
        let mut chunks = stream::iter(prefix.into_iter().map(Ok)).chain(input);
        let write: Result<()> = async {
            while let Some(mut chunk) = chunks.try_next().await? {
                // Limit each put to at most one new part, even for large buffers.
                while !chunk.is_empty() {
                    writer.wait_for_capacity(concurrency).await?;
                    writer.put(chunk.split_to(chunk.len().min(chunk_size)));
                }
            }
            writer.wait_for_capacity(concurrency).await?;
            Ok(())
        }
        .await;
        if let Err(err) = write {
            let _ = writer.abort().await;
            return Err(err);
        }
        writer.finish().await?
    } else {
        store
            .put_opts(&path, prefix.into_iter().collect(), options)
            .await?
    };
    Ok(PutResult {
        e_tag: result.e_tag,
        version: result.version,
    })
}

pub async fn delete(store: &(impl ObjectStore + ?Sized), paths: Vec<String>) -> Result<()> {
    let paths = paths
        .iter()
        .map(|p| parse_path(p))
        .collect::<object_store::Result<Vec<_>>>()?;
    let input = stream::iter(paths.into_iter().map(Ok)).boxed();
    store
        .delete_stream(input)
        .try_for_each(|_| async { Ok(()) })
        .await?;
    Ok(())
}

pub async fn copy(
    store: &(impl ObjectStore + ?Sized),
    from: &str,
    to: &str,
    overwrite: bool,
) -> Result<()> {
    let (from, to) = (parse_path(from)?, parse_path(to)?);
    if overwrite {
        store.copy(&from, &to).await?;
    } else {
        store.copy_if_not_exists(&from, &to).await?;
    }
    Ok(())
}

pub async fn rename(
    store: &(impl ObjectStore + ?Sized),
    from: &str,
    to: &str,
    overwrite: bool,
) -> Result<()> {
    let (from, to) = (parse_path(from)?, parse_path(to)?);
    if overwrite {
        store.rename(&from, &to).await?;
    } else {
        store.rename_if_not_exists(&from, &to).await?;
    }
    Ok(())
}
