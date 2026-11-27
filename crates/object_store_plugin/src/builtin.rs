//! Factories for the stores implemented by [`object_store`] itself.
//!
//! Each is gated behind a cargo feature of the same name. They mirror the
//! per-scheme branches of [`object_store::parse_url_opts`], using
//! [`ObjectStoreScheme::parse`] so URL recognition matches object_store
//! exactly; a factory returns `Ok(None)` for any URL not of its scheme.
//!
//! Option keys which the store does not recognise are ignored, as in
//! `parse_url_opts`, so that one option set can be passed to every factory.

#![allow(unused_imports, dead_code)]

use std::sync::Arc;

use object_store::{ObjectStoreScheme, path::Path};
use url::Url;

use crate::{FactoryResult, Options, Registry, StoreFactory};

/// If object_store recognises `url` as `scheme`, the path within the store.
fn path_for(url: &Url, scheme: ObjectStoreScheme) -> Option<Path> {
    match ObjectStoreScheme::parse(url) {
        Ok((s, path)) if s == scheme => Some(path),
        _ => None,
    }
}

/// Apply all options whose (case-insensitive) key parses as the builder's config key.
#[cfg(any(feature = "aws", feature = "gcp", feature = "azure", feature = "http"))]
macro_rules! apply_opts {
    ($builder:expr, $options:expr) => {
        $options
            .iter()
            .fold($builder, |b, (k, v)| match k.to_ascii_lowercase().parse() {
                Ok(key) => b.with_config(key, v.clone()),
                Err(_) => b,
            })
    };
}

#[cfg(feature = "memory")]
pub fn memory(url: &Url, _options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::Memory) else {
        return Ok(None);
    };
    Ok(Some((
        Arc::new(object_store::memory::InMemory::new()),
        path,
    )))
}

#[cfg(feature = "fs")]
pub fn fs(url: &Url, _options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::Local) else {
        return Ok(None);
    };
    Ok(Some((
        Arc::new(object_store::local::LocalFileSystem::new()),
        path,
    )))
}

#[cfg(feature = "aws")]
pub fn aws(url: &Url, options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::AmazonS3) else {
        return Ok(None);
    };
    let b = object_store::aws::AmazonS3Builder::new().with_url(url.as_str());
    Ok(Some((Arc::new(apply_opts!(b, options).build()?), path)))
}

#[cfg(feature = "gcp")]
pub fn gcp(url: &Url, options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::GoogleCloudStorage) else {
        return Ok(None);
    };
    let b = object_store::gcp::GoogleCloudStorageBuilder::new().with_url(url.as_str());
    Ok(Some((Arc::new(apply_opts!(b, options).build()?), path)))
}

#[cfg(feature = "azure")]
pub fn azure(url: &Url, options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::MicrosoftAzure) else {
        return Ok(None);
    };
    let b = object_store::azure::MicrosoftAzureBuilder::new().with_url(url.as_str());
    Ok(Some((Arc::new(apply_opts!(b, options).build()?), path)))
}

#[cfg(feature = "http")]
pub fn http(url: &Url, options: &Options, _registry: &Registry) -> FactoryResult {
    let Some(path) = path_for(url, ObjectStoreScheme::Http) else {
        return Ok(None);
    };
    // As in parse_url_opts, the store is rooted at the URL's origin.
    let base = &url[..url::Position::BeforePath];
    let b = object_store::http::HttpBuilder::new().with_url(base);
    Ok(Some((Arc::new(apply_opts!(b, options).build()?), path)))
}

pub const BUILTIN_FACTORIES: &[StoreFactory] = &[
    #[cfg(feature = "memory")]
    StoreFactory::new("memory", memory),
    #[cfg(feature = "fs")]
    StoreFactory::new("fs", fs),
    #[cfg(feature = "aws")]
    StoreFactory::new("aws", aws),
    #[cfg(feature = "gcp")]
    StoreFactory::new("gcp", gcp),
    #[cfg(feature = "azure")]
    StoreFactory::new("azure", azure),
    #[cfg(feature = "http")]
    StoreFactory::new("http", http),
];

#[cfg(test)]
mod tests {
    use super::*;

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[cfg(feature = "memory")]
    #[test]
    fn memory_only_claims_memory() {
        assert!(
            memory(&url("memory:///a"), &[], &Registry::default())
                .unwrap()
                .is_some()
        );
        assert!(
            memory(&url("file:///a"), &[], &Registry::default())
                .unwrap()
                .is_none()
        );
    }

    #[cfg(feature = "fs")]
    #[test]
    fn fs_only_claims_file() {
        assert!(
            fs(&url("file:///tmp"), &[], &Registry::default())
                .unwrap()
                .is_some()
        );
        assert!(
            fs(&url("s3://bucket/a"), &[], &Registry::default())
                .unwrap()
                .is_none()
        );
    }

    #[cfg(feature = "aws")]
    #[test]
    fn aws_uses_options() {
        let opts = [
            ("AWS_REGION".to_string(), "us-east-1".to_string()),
            ("unknown_key".to_string(), "ignored".to_string()),
        ];
        assert!(
            aws(&url("s3://bucket/a"), &opts, &Registry::default())
                .unwrap()
                .is_some()
        );
        assert!(
            aws(&url("gs://bucket/a"), &opts, &Registry::default())
                .unwrap()
                .is_none()
        );
    }

    #[cfg(feature = "http")]
    #[test]
    fn http_does_not_claim_cloud_https() {
        assert!(
            http(&url("https://example.com/a"), &[], &Registry::default())
                .unwrap()
                .is_some()
        );
        assert!(
            http(
                &url("https://bucket.s3.us-east-1.amazonaws.com/a"),
                &[],
                &Registry::default()
            )
            .unwrap()
            .is_none()
        );
    }
}
