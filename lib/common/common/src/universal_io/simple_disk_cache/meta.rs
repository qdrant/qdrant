//! What a [`MirrorMode::Persistent`](super::config::MirrorMode::Persistent)
//! mirror leaves on drop, so a later open can find it and trust its blocks.
//!
//! The meta lives at `<base>.meta`, where `<base>` is the mirror base path of
//! the remote file (see [`DiskCacheConfig::local_path_for`]); it names the one
//! kept mirror next to it. Taking and storing it are atomic without a lock: a
//! take renames the meta away, so only one open gets the mirror it names, and a
//! store hard-links the meta into place, taking any meta already there first.
//!
//! [`DiskCacheConfig::local_path_for`]: super::DiskCacheConfig::local_path_for

use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use fs_err as fs;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use super::fs::{is_random_suffix, random_suffix};
use crate::universal_io::UioResult;

const META_VERSION: u32 = 2;

#[derive(Debug, Serialize, Deserialize)]
struct MirrorMetaFile {
    version: u32,
    /// File name of the kept mirror, next to the meta.
    mirror: String,
    etag: String,
    len: u64,
    /// Size of the blocks `fetched` counts.
    block_size: u64,
    /// Serialized [`RoaringBitmap`] of the populated blocks.
    fetched: Vec<u8>,
}

#[derive(Debug)]
pub(super) struct MirrorMeta {
    /// Path of the kept mirror.
    pub mirror: PathBuf,
    pub etag: String,
    pub len: u64,
    pub block_size: u64,
    pub fetched: RoaringBitmap,
}

pub(super) fn meta_path(base: &Path) -> PathBuf {
    with_suffix(base, ".meta")
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path.as_os_str());
    name.push(suffix);
    PathBuf::from(name)
}

/// Take the meta of `base` out of place, so no other open can take it too: the
/// caller then owns the mirror it names, and deletes it unless it reuses it.
/// `None` if there is no meta, or it can't be decoded (its mirror then leaks
/// until the caller's eviction removes it).
pub(super) fn take(base: &Path) -> UioResult<Option<MirrorMeta>> {
    let path = meta_path(base);
    let taken = with_suffix(&path, &format!(".{}.taken", random_suffix()));
    match fs::rename(&path, &taken) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    }
    let bytes = fs::read(&taken);
    let _ = fs::remove_file(&taken);
    let meta = decode(base, &bytes?);
    if meta.is_none() {
        log::warn!("Discarding undecodable meta {}", path.display());
    }
    Ok(meta)
}

fn decode(base: &Path, bytes: &[u8]) -> Option<MirrorMeta> {
    let MirrorMetaFile {
        version,
        mirror,
        etag,
        len,
        block_size,
        fetched,
    } = bincode::deserialize(bytes).ok()?;
    if version != META_VERSION {
        return None;
    }
    let mirror = mirror_path(base, &mirror)?;
    let fetched = RoaringBitmap::deserialize_from(fetched.as_slice()).ok()?;
    Some(MirrorMeta {
        mirror,
        etag,
        len,
        block_size,
        fetched,
    })
}

/// The path of the mirror `name`, if it is one of the mirrors of `base`, so a
/// corrupted meta can never make an open reuse or delete any other file.
fn mirror_path(base: &Path, name: &str) -> Option<PathBuf> {
    let base_name = base.file_name()?.to_str()?;
    let suffix = name.strip_prefix(base_name)?.strip_prefix('.')?;
    is_random_suffix(suffix).then(|| base.with_file_name(name))
}

/// Write the meta of `base`, naming `meta.mirror`. A meta already there is taken and its
/// mirror deleted: the instance that drops last usually fetched the most.
///
/// Not fsynced: a meta lost in a crash only costs a refetch.
pub(super) fn store(base: &Path, meta: &MirrorMeta) -> UioResult<()> {
    let MirrorMeta {
        mirror,
        etag,
        len,
        block_size,
        fetched,
    } = meta;
    let Some(mirror) = mirror.file_name().and_then(OsStr::to_str) else {
        return Err(std::io::Error::other("a mirror path without a file name").into());
    };
    let mut serialized_fetched = Vec::with_capacity(fetched.serialized_size());
    fetched.serialize_into(&mut serialized_fetched)?;

    let bytes = bincode::serialize(&MirrorMetaFile {
        version: META_VERSION,
        mirror: mirror.to_string(),
        etag: etag.clone(),
        len: *len,
        block_size: *block_size,
        fetched: serialized_fetched,
    })?;

    // A complete temp file linked into place, so a reader never sees a torn
    // meta, and a link never replaces an existing one, unlike a rename.
    let path = meta_path(base);
    let tmp = with_suffix(&path, &format!(".{}.tmp", random_suffix()));
    let linked = fs::write(&tmp, bytes)
        .map_err(Into::into)
        .and_then(|()| link_over(base, &tmp, &path));
    let _ = fs::remove_file(&tmp);
    linked
}

/// Link `tmp` to `path`, first taking any meta there, whose mirror this call
/// then owns and deletes.
fn link_over(base: &Path, tmp: &Path, path: &Path) -> UioResult<()> {
    loop {
        match fs::hard_link(tmp, path) {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                if let Some(MirrorMeta {
                    mirror,
                    etag: _,
                    len: _,
                    block_size: _,
                    fetched: _,
                }) = take(base)?
                {
                    let _ = fs::remove_file(mirror);
                }
            }
            Err(err) => return Err(err.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::mirror_path;

    #[test]
    fn mirror_path_accepts_only_the_mirrors_of_its_base() {
        let base = Path::new("/cache/seg/data.bin.partial");
        assert_eq!(
            mirror_path(base, "data.bin.partial.k3f9x2qa"),
            Some(Path::new("/cache/seg/data.bin.partial.k3f9x2qa").to_path_buf()),
        );
        for name in [
            "data.bin.partial",
            "data.bin.partial.",
            "data.bin.partial.meta",
            "data.bin.partial.K3F9X2QA",
            "data.bin.partial.k3f9x2qa0",
            "data.bin.partial.meta.tmp",
            "data.bin.partial.k3/../x",
            "other.bin.partial.k3f9x2qa",
            "../data.bin.partial.k3f9x2qa",
        ] {
            assert_eq!(mirror_path(base, name), None, "{name}");
        }
    }
}
