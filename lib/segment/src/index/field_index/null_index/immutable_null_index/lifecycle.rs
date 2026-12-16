use std::path::{Path, PathBuf};

use common::bitvec::BitSlice;
use common::types::PointOffsetType;
use common::universal_io::MmapFs;

use super::super::mutable_null_index::MutableNullIndex;
use super::super::read_ops::NullIndexRead;
use super::super::{LazyValuesCounts, ValuesCountsBuilder, payload_count};
use super::ImmutableNullIndex;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::{FieldIndexBuilderTrait, PayloadFieldIndex};

impl ImmutableNullIndex {
    pub fn builder(
        path: &Path,
        total_point_count: usize,
    ) -> OperationResult<ImmutableNullIndexBuilder> {
        let inner = MutableNullIndex::open(path, total_point_count, true)?.ok_or_else(|| {
            OperationError::service_error("Failed to create and open MutableNullIndex")
        })?;
        Ok(ImmutableNullIndexBuilder {
            inner,
            values_counts: Some(ValuesCountsBuilder::new(total_point_count)),
        })
    }

    /// Wrap a mutable index, with no value counts.
    pub fn from_mutable(mutable_index: MutableNullIndex) -> OperationResult<Self> {
        mutable_index.flusher()()?;
        Self::new(mutable_index)
    }

    pub fn open(
        path: &Path,
        total_point_count: usize,
        deleted: &BitSlice,
    ) -> OperationResult<Option<Self>> {
        MutableNullIndex::open_immutable(path, total_point_count, deleted)?
            .map(Self::new)
            .transpose()
    }

    /// The value counts file, if any, is opened cold and read on first use, see
    /// [`LazyValuesCounts`].
    fn new(inner: MutableNullIndex) -> OperationResult<Self> {
        let values_counts = LazyValuesCounts::open(&MmapFs, &inner.base_dir)?;
        Ok(Self {
            inner,
            values_counts,
        })
    }

    #[inline]
    pub fn remove_point(&mut self, id: PointOffsetType) -> OperationResult<()> {
        // A deleted point is never checked, its count can stay
        self.inner.remove_point_immutable(id);
        Ok(())
    }
}

impl PayloadFieldIndex for ImmutableNullIndex {
    #[inline]
    fn wipe(self) -> OperationResult<()> {
        let Self {
            inner,
            values_counts,
        } = self;
        // Close the counts file before removing the directory, counts included
        drop(values_counts);
        inner.wipe()
    }

    #[inline]
    fn files(&self) -> Vec<PathBuf> {
        NullIndexRead::files(self)
    }

    #[inline]
    fn immutable_files(&self) -> Vec<PathBuf> {
        NullIndexRead::immutable_files(self) // All the files are immutable in this index.
    }

    #[inline]
    fn flusher(&self) -> crate::common::Flusher {
        Box::new(|| Ok(())) // No op for an immutable index.
    }
}

pub struct ImmutableNullIndexBuilder {
    inner: MutableNullIndex,
    /// Counts of the points added so far, `None` if the index won't have them.
    values_counts: Option<ValuesCountsBuilder>,
}

impl ImmutableNullIndexBuilder {
    /// Build without value counts, for an index whose points aren't the payload's,
    /// e.g. the elements of a per-element index.
    pub fn without_values_counts(mut self) -> Self {
        self.values_counts = None;
        self
    }
}

impl FieldIndexBuilderTrait for ImmutableNullIndexBuilder {
    type FieldIndexType = ImmutableNullIndex;

    fn init(&mut self) -> OperationResult<()> {
        // After Self is created, it is already initialized
        Ok(())
    }

    fn add_point(
        &mut self,
        id: PointOffsetType,
        payload: &[&serde_json::Value],
    ) -> OperationResult<bool> {
        if let Some(values_counts) = &mut self.values_counts {
            match payload_count(payload) {
                Some(count) => values_counts.insert(id, count),
                // Several values, from a key with `[]`, which a single count can't
                // serve
                None => self.values_counts = None,
            }
        }
        self.inner.add_point(id, payload)
    }

    fn finalize(self) -> OperationResult<Self::FieldIndexType> {
        let Self {
            inner,
            values_counts,
        } = self;
        inner.flusher()()?; // Immutable index has noop flusher, so we have to ensure the data is flushed now.
        if let Some(values_counts) = values_counts {
            values_counts.save(&inner.base_dir)?;
        }
        ImmutableNullIndex::new(inner)
    }
}
