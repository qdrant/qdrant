use std::path::Path;

use common::universal_io::{CachedReadFs, Populate, UniversalRead, UniversalReadFs};

use super::super::LazyValuesCounts;
use super::super::mutable_null_index::{HAS_VALUES_DIRNAME, IS_NULL_DIRNAME};
use super::{ReadOnlyNullIndex, ReadOnlyStorage};
use crate::common::flags::read_only_flags::ReadOnlyFlags;
use crate::common::operation_error::{OperationError, OperationResult};

impl<S: UniversalRead> ReadOnlyNullIndex<S> {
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
        let has_values = ReadOnlyFlags::<S>::preopen(fs, &path.join(HAS_VALUES_DIRNAME), populate)?;
        let is_null = ReadOnlyFlags::<S>::preopen(fs, &path.join(IS_NULL_DIRNAME), populate)?;
        if has_values || is_null {
            LazyValuesCounts::<S>::preopen(fs, path)?;
        }
        Ok(has_values || is_null)
    }

    /// Open a read-only null index at `path`, threading every file open through
    /// the filesystem handle `fs`.
    ///
    /// `fs` is the generic filesystem object (e.g. `ReadOnlyFs<MmapFs>`): the
    /// index never touches the local filesystem directly, it opens all of its
    /// files — the `has_values` and `is_null` flag directories — through `fs`.
    /// `total_point_count` is the segment-wide point count, the same value the
    /// writable [`MutableNullIndex::open`][1] receives; it is not derivable from
    /// the index files alone.
    ///
    /// Returns [`Ok(None)`] only when both flag directories are absent. If
    /// exactly one of `has_values` / `is_null` exists, it fails with
    /// [`OperationError::FileNotFound`] for the missing half, rather than
    /// reporting a silently-missing index that would drop the persisted
    /// postings of the present half. Not-found, not a hard error: a follower
    /// reading a live leader sees this when the segment directory is removed
    /// (renamed away) between the two opens, and must be able to classify it
    /// as a vanished segment and retry against a fresh manifest.
    ///
    /// The value counts file, if any, is opened cold: it is read on the first
    /// `values_count` condition, see [`LazyValuesCounts`].
    ///
    /// [1]: super::super::mutable_null_index::MutableNullIndex::open
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        total_point_count: usize,
    ) -> OperationResult<Option<Self>> {
        // Open both directories first so a partial layout can be distinguished
        // from a genuinely absent index, regardless of which half is missing.
        let has_values_flags = ReadOnlyFlags::<S>::open(fs, &path.join(HAS_VALUES_DIRNAME))?;
        let is_null_flags = ReadOnlyFlags::<S>::open(fs, &path.join(IS_NULL_DIRNAME))?;

        match (has_values_flags, is_null_flags) {
            // Neither directory exists: the index isn't present on disk.
            (None, None) => Ok(None),
            (Some(has_values_flags), Some(is_null_flags)) => Ok(Some(Self {
                _base_dir: path.to_path_buf(),
                storage: ReadOnlyStorage {
                    has_values_flags,
                    is_null_flags,
                },
                total_point_count,
                values_counts: LazyValuesCounts::open(fs, path)?,
            })),
            // Exactly one directory exists: the segment is being removed (or
            // built) under us, or the storage is partial. Report the missing
            // half as not-found so callers can tell it from a hard failure.
            (None, Some(_)) => Err(OperationError::FileNotFound {
                path: path.join(HAS_VALUES_DIRNAME),
            }),
            (Some(_), None) => Err(OperationError::FileNotFound {
                path: path.join(IS_NULL_DIRNAME),
            }),
        }
    }
}
