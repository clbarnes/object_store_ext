//! Factories for the stores implemented by [`object_store`] itself.
//!
//! Each factory is gated behind a cargo feature of the same name and delegates
//! matching URLs to [`object_store::parse_url_opts`].
//!
//! Option keys which the store does not recognise are ignored, as in
//! `parse_url_opts`, so that one option set can be passed to every factory.

use crate::StoreFactory;

macro_rules! factories {
    ($($feature:literal => $name:ident: $scheme:ident),* $(,)?) => {
        $(
            #[cfg(feature = $feature)]
            pub fn $name(
                url: &crate::Url,
                options: &crate::Options,
                _: &crate::Registry,
            ) -> crate::FactoryResult {
                use object_store::ObjectStoreScheme;
                if !matches!(ObjectStoreScheme::parse(url), Ok((ObjectStoreScheme::$scheme, _))) {
                    return Ok(None);
                }
                let (store, path) = object_store::parse_url_opts(
                    url,
                    options.iter().map(|(key, value)| (key, value.as_str())),
                )?;
                Ok(Some((store.into(), path)))
            }
        )*

        pub const BUILTIN_FACTORIES: &[StoreFactory] = &[
            $(
                #[cfg(feature = $feature)]
                StoreFactory::new($feature, $name),
            )*
        ];
    };
}

factories! {
    "memory" => memory: Memory,
    "fs" => fs: Local,
    "aws" => aws: AmazonS3,
    "gcp" => gcp: GoogleCloudStorage,
    "azure" => azure: MicrosoftAzure,
    "http" => http: Http,
}

#[cfg(all(
    test,
    any(feature = "memory", feature = "fs", feature = "aws", feature = "http")
))]
mod tests {
    use super::*;
    use crate::{Registry, Url};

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
