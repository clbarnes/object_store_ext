//! Zip archive metadata, independent of the underlying zip implementation.

use jiff::Timestamp;
use object_store::path::Path;

use crate::time::to_jiff;

/// Metadata of a zip archive, read from its central directory.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ArchiveInfo {
    /// Size of the archive in bytes.
    pub size: u64,
    /// The archive's comment.
    pub comment: String,
    /// Text encoding detected for entry names and comments.
    pub encoding: Encoding,
    /// All entries in the central directory, in order,
    /// including directories and entries not exposed by the store.
    pub entries: Vec<EntryInfo>,
}

/// Metadata of a single entry in a zip archive.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EntryInfo {
    /// Name of the entry as stored in the archive (decoded, but not sanitized).
    pub name: String,
    /// Path at which the entry can be read from the store,
    /// or `None` if it is not exposed (e.g. a directory, an unsafe or invalid name,
    /// or shadowed by a later entry of the same name).
    pub path: Option<Path>,
    /// What kind of entry this is.
    pub kind: EntryKind,
    /// Compression method.
    pub compression: Compression,
    /// Whether the entry is encrypted (unsupported for reading).
    pub encrypted: bool,
    /// The entry's comment.
    pub comment: String,
    /// Last modification time.
    pub modified: Timestamp,
    /// Creation time, if recorded.
    pub created: Option<Timestamp>,
    /// Last access time, if recorded.
    pub accessed: Option<Timestamp>,
    /// Offset of the entry's local file header within the archive.
    pub header_offset: u64,
    /// Size in bytes, after compression.
    pub compressed_size: u64,
    /// Size in bytes, before compression.
    pub uncompressed_size: u64,
    /// CRC-32 checksum from the central directory; may be 0 if stored elsewhere.
    pub crc32: u32,
    /// Unix-style file mode bits.
    pub mode: u32,
    /// Unix user ID, if recorded.
    pub uid: Option<u32>,
    /// Unix group ID, if recorded.
    pub gid: Option<u32>,
}

/// Kind of a zip entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryKind {
    /// A regular file.
    File,
    /// A directory.
    Directory,
    /// A symbolic link.
    Symlink,
}

/// Compression method of a zip entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Compression {
    /// No compression.
    Store,
    /// DEFLATE.
    Deflate,
    /// Deflate64.
    Deflate64,
    /// BZIP2.
    Bzip2,
    /// LZMA.
    Lzma,
    /// Zstandard.
    Zstd,
    /// Any other method, by its numeric ID in the zip specification.
    /// May not be supported for reading.
    Other(u16),
}

/// Text encoding of names and comments in a zip archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Encoding {
    /// UTF-8.
    Utf8,
    /// Codepage 437, the original zip encoding.
    Cp437,
    /// Shift JIS.
    ShiftJis,
}

// Conversions from rc-zip, kept private so its types are not part of our API.

impl From<rc_zip::EntryKind> for EntryKind {
    fn from(k: rc_zip::EntryKind) -> Self {
        match k {
            rc_zip::EntryKind::File => Self::File,
            rc_zip::EntryKind::Directory => Self::Directory,
            rc_zip::EntryKind::Symlink => Self::Symlink,
        }
    }
}

impl From<rc_zip::parse::Method> for Compression {
    fn from(m: rc_zip::parse::Method) -> Self {
        use rc_zip::parse::Method as M;
        match m {
            M::Store => Self::Store,
            M::Deflate => Self::Deflate,
            M::Deflate64 => Self::Deflate64,
            M::Bzip2 => Self::Bzip2,
            M::Lzma => Self::Lzma,
            M::Zstd => Self::Zstd,
            other => Self::Other(other.into()),
        }
    }
}

impl From<rc_zip::encoding::Encoding> for Encoding {
    fn from(e: rc_zip::encoding::Encoding) -> Self {
        use rc_zip::encoding::Encoding as E;
        match e {
            E::Utf8 => Self::Utf8,
            E::Cp437 => Self::Cp437,
            E::ShiftJis => Self::ShiftJis,
        }
    }
}

impl EntryInfo {
    pub(crate) fn from_entry(entry: &rc_zip::Entry, path: Option<Path>) -> Self {
        Self {
            name: entry.name.clone(),
            path,
            kind: entry.kind().into(),
            compression: entry.method.into(),
            encrypted: entry.flags & 1 != 0,
            comment: entry.comment.clone(),
            modified: to_jiff(entry.modified),
            created: entry.created.map(to_jiff),
            accessed: entry.accessed.map(to_jiff),
            header_offset: entry.header_offset,
            compressed_size: entry.compressed_size,
            uncompressed_size: entry.uncompressed_size,
            crc32: entry.crc32,
            mode: entry.mode.0,
            uid: entry.uid,
            gid: entry.gid,
        }
    }
}
