//! What a [`MirrorMode::Persistent`](super::config::MirrorMode::Persistent)
//! mirror leaves next to itself on drop, so a later open can trust its blocks.

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use fs_err as fs;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::universal_io::UioResult;

const META_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
struct MirrorMetaFile {
    version: u32,
    etag: String,
    len: u64,
    /// Serialized [`RoaringBitmap`] of the populated blocks.
    fetched: Vec<u8>,
}

#[derive(Debug)]
pub(super) struct MirrorMeta {
    pub etag: String,
    pub len: u64,
    pub fetched: RoaringBitmap,
}

pub(super) fn meta_path(mirror: &Path) -> PathBuf {
    with_suffix(mirror, ".meta")
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path.as_os_str());
    name.push(suffix);
    PathBuf::from(name)
}

/// Read and remove the meta of `mirror`: once the mirror is open again, its
/// blocks may change and the meta no longer describes them. An error means a
/// meta may still be there, so the mirror must be left alone.
pub(super) fn take(mirror: &Path) -> UioResult<Option<MirrorMeta>> {
    let path = meta_path(mirror);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    fs::remove_file(&path)?;
    Ok(decode(&bytes))
}

fn decode(bytes: &[u8]) -> Option<MirrorMeta> {
    let MirrorMetaFile {
        version,
        etag,
        len,
        fetched,
    } = bincode::deserialize(bytes).ok()?;
    if version != META_VERSION {
        return None;
    }
    let fetched = RoaringBitmap::deserialize_from(fetched.as_slice()).ok()?;
    Some(MirrorMeta { etag, len, fetched })
}

/// Write the meta of `mirror` through a temp file and a rename, so a reader
/// never sees a torn one. Not fsynced: a meta lost in a crash only costs a refetch.
pub(super) fn store(mirror: &Path, meta: &MirrorMeta) -> UioResult<()> {
    let MirrorMeta { etag, len, fetched } = meta;
    let mut serialized_fetched = Vec::with_capacity(fetched.serialized_size());
    fetched.serialize_into(&mut serialized_fetched)?;

    let bytes = bincode::serialize(&MirrorMetaFile {
        version: META_VERSION,
        etag: etag.clone(),
        len: *len,
        fetched: serialized_fetched,
    })?;

    let path = meta_path(mirror);
    let tmp = with_suffix(&path, ".tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}
