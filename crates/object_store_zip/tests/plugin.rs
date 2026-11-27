#![cfg(feature = "plugin")]

use std::io::Write;

use object_store::{ObjectStoreExt, path::Path};
use object_store_plugin::{Registry, RegistryBuilder, Url};

fn registry() -> Registry {
    RegistryBuilder::builtin()
        .with(object_store_zip::plugin::FACTORY)
        .build()
}

fn build(url: &Url) -> (std::sync::Arc<dyn object_store::ObjectStore>, Path) {
    registry()
        .build(url, std::iter::empty::<(&str, &str)>())
        .unwrap()
}

fn write_zip(path: &std::path::Path) {
    let f = std::fs::File::create(path).unwrap();
    let mut zw = zip::ZipWriter::new(f);
    let opts = zip::write::SimpleFileOptions::default();
    zw.start_file("dir/hello.txt", opts).unwrap();
    zw.write_all(b"hello").unwrap();
    zw.finish().unwrap();
}

fn tmp_dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!(
        "object_store_zip-plugin-{name}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn check(url: &Url) {
    let (store, path) = build(url);
    assert_eq!(path, Path::default());
    let got = store
        .get(&Path::from("dir/hello.txt"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&got[..], b"hello");
}

#[tokio::test]
async fn zip_extension() {
    let d = tmp_dir("ext");
    let f = d.join("archive.zip");
    write_zip(&f);
    check(&Url::from_file_path(&f).unwrap()).await;
}

#[tokio::test]
async fn zip_scheme_prefix() {
    let d = tmp_dir("prefix");
    let f = d.join("archive.weirdextension");
    write_zip(&f);
    let inner = Url::from_file_path(&f).unwrap();
    check(&Url::parse(&format!("zip+{inner}")).unwrap()).await;
}

#[tokio::test]
async fn missing_archive_errors_lazily() {
    // Building does no I/O; the error surfaces on first use.
    let url = Url::parse("memory:///nope/archive.zip").unwrap();
    let (store, _) = build(&url);
    assert!(store.get(&Path::from("x")).await.is_err());
}
