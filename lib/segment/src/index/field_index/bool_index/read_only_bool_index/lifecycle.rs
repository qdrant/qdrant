use std::path::Path;
use std::sync::OnceLock;

use common::bitvec::BitSlice;
use common::types::PointOffsetType;
use common::universal_io::{CachedReadFs, Populate, UniversalReadFs};

use super::super::mutable_bool_index::{FALSES_DIRNAME, TRUES_DIRNAME};
use super::{ReadOnlyBoolIndex, ReadOnlyStorage};
use crate::common::flags::read_only_flags::ReadOnlyFlags;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::UniversalReadExt;

impl<S: UniversalReadExt> ReadOnlyBoolIndex<S> {
    /// Schedule background prefetch of the files [`open`](Self::open) reads, in
    /// both flag directories.
    ///
    /// Returns whether the index exists on disk. Mirrors [`Self::open`]'s
    /// absence check: only a missing *pair* of flag directories means no index,
    /// so a half-present (corrupt) layout is reported as existing here and left
    /// for `open` to reject.
    pub fn preopen(
        fs: &impl CachedReadFs<File = S>,
        path: &Path,
        populate: Populate,
    ) -> OperationResult<bool> {
        let trues = ReadOnlyFlags::<S>::preopen(fs, &path.join(TRUES_DIRNAME), populate)?;
        let falses = ReadOnlyFlags::<S>::preopen(fs, &path.join(FALSES_DIRNAME), populate)?;
        Ok(trues || falses)
    }

    /// Open a read-only bool index at `path`, threading every file open through
    /// the filesystem handle `fs`.
    ///
    /// `fs` is the generic filesystem object (e.g. `ReadOnlyFs<MmapFs>`): the
    /// index never touches the local filesystem directly, it opens all of its
    /// files — the `trues` and `falses` flag directories — through `fs`. Unlike
    /// the writable [`MutableBoolIndex::open`][1], the counts (`indexed_count`
    /// and friends) are *not* derived here: doing so would scan both flags
    /// files. They are computed on first use — see [`Self::counts`].
    ///
    /// Returns [`Ok(None)`] only when both flag directories are absent. If
    /// exactly one of `trues` / `falses` exists, it fails with
    /// [`OperationError::FileNotFound`] for the missing half, rather than
    /// reporting a silently-missing index that would drop the persisted
    /// postings of the present half. Not-found, not a hard error: a follower
    /// reading a live leader sees this when the segment directory is removed
    /// (renamed away) between the two opens, and must be able to classify it
    /// as a vanished segment and retry against a fresh manifest.
    ///
    /// [1]: super::super::mutable_bool_index::MutableBoolIndex::open
    ///
    /// The flags of `deleted` points are cleared, like the writable immutable index does,
    /// when the bitmaps are materialized.
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        deleted: &BitSlice,
    ) -> OperationResult<Option<Self>> {
        // Open both directories first so a partial layout can be distinguished
        // from a genuinely absent index, regardless of which half is missing.
        let trues_flags = ReadOnlyFlags::<S>::open(fs, &path.join(TRUES_DIRNAME))?;
        let falses_flags = ReadOnlyFlags::<S>::open(fs, &path.join(FALSES_DIRNAME))?;

        match (trues_flags, falses_flags) {
            // Neither directory exists: the index isn't present on disk.
            (None, None) => Ok(None),
            (Some(mut trues_flags), Some(mut falses_flags)) => {
                let deleted = deleted.iter_ones().map(|point| point as PointOffsetType);
                trues_flags.remove(deleted.clone());
                falses_flags.remove(deleted);
                Ok(Some(Self {
                    _base_dir: path.to_path_buf(),
                    storage: ReadOnlyStorage {
                        trues_flags,
                        falses_flags,
                    },
                    counts: OnceLock::new(),
                }))
            }
            // Exactly one directory exists: the segment is being removed (or
            // built) under us, or the storage is partial. Report the missing
            // half as not-found so callers can tell it from a hard failure.
            (None, Some(_)) => Err(OperationError::FileNotFound {
                path: path.join(TRUES_DIRNAME),
            }),
            (Some(_), None) => Err(OperationError::FileNotFound {
                path: path.join(FALSES_DIRNAME),
            }),
        }
    }
}
