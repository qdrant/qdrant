//! Key enumeration surface of the string-keyed map index.
//!
//! Counterpart of [`MapIndexRead`][1] for the [`Match::Prefix`][2] and
//! [`Match::Substring`][4] conditions: every variant that carries a key
//! dictionary (the mutable `BTreeSet`, the immutable sorted key vector, or
//! the on-disk [`PrefixIndex`][3]) enumerates keys through this trait.
//! Variants without the structure (built without the `prefix` option, or
//! loaded from legacy files) return `None`. A prefix condition then falls
//! back to the generic per-point check; a substring condition, which scans
//! the whole dictionary anyway, instead enumerates the keys of
//! `values_to_points` itself.
//!
//! Neither condition reads postings here: a prefix range also reports the
//! postings counts recorded next to the keys, a substring scan reports the
//! keys alone. The postings themselves are fetched afterwards, for the
//! matched keys only.
//!
//! [1]: super::super::read_ops::MapIndexRead
//! [2]: crate::types::Match::Prefix
//! [3]: super::reader::PrefixIndex
//! [4]: crate::types::Match::Substring

use std::ops::Bound;

use blobstore::Blob;
use common::universal_io::UniversalRead;
use ecow::EcoString;

use super::super::MapIndex;
use super::super::immutable_map_index::ImmutableMapIndex;
use super::super::key::MapIndexKey;
use super::super::mutable_map_index::MutableMapIndex;
use super::super::mutable_map_index::in_memory::InMemoryMapIndex;
use super::super::on_disk_map_index::OnDiskMapIndex;
use super::super::read_only::ReadOnlyMapIndex;
use super::super::read_ops::MapIndexRead;
use super::reader::PrefixIndexStats;
use crate::common::operation_error::{OperationError, OperationResult};

/// Prefix range scans over the keys of a string-keyed map index.
///
/// All methods return `Ok(None)` when the index instance has no prefix
/// structure; policy (whether that should have been possible) is decided
/// upstream, per the payload schema.
pub trait StrMapIndexPrefixRead {
    /// Whether this index carries a prefix key dictionary (zero-IO metadata check).
    fn has_prefix_index(&self) -> bool;

    /// Keys starting with `prefix` in ascending byte order, each with its
    /// postings count.
    ///
    /// Counts are exact for in-RAM variants; the on-disk variant reports
    /// build-time counts, which ignore points deleted since the index was
    /// built. The actual postings iteration (via
    /// [`MapIndexRead::get_iterator`]) always filters deleted points, so
    /// this only affects estimates.
    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>>;

    /// Aggregate `(distinct keys, postings sum)` over keys starting with
    /// `prefix`. Same count semantics as
    /// [`Self::prefix_keys_with_counts`]; the on-disk variant computes this
    /// from per-block aggregates, decoding only boundary blocks.
    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>>;

    /// Keys containing `substring`, in ascending byte order.
    ///
    /// A substring does not delimit a key range the way a prefix does, so the
    /// whole dictionary is scanned. Postings counts are not collected along
    /// the way: a substring condition is estimated without them, and the
    /// caller fetches postings for the returned keys alone.
    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>>;
}

impl StrMapIndexPrefixRead for InMemoryMapIndex<str> {
    fn has_prefix_index(&self) -> bool {
        self.sorted_keys.is_some()
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        let keys = sorted_keys
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|key| key.starts_with(prefix))
            .map(|key| {
                let count = self
                    .map
                    .get(key.as_str())
                    .map_or(0, |ids| ids.len() as usize);
                (key.clone(), count)
            })
            .collect();
        Ok(Some(keys))
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        let mut stats = PrefixIndexStats::default();
        for key in sorted_keys
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|key| key.starts_with(prefix))
        {
            stats.keys += 1;
            stats.postings += self
                .map
                .get(key.as_str())
                .map_or(0, |ids| ids.len() as usize);
        }
        Ok(Some(stats))
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        // Built once, rather than per key as `str::contains` would.
        let finder = memchr::memmem::Finder::new(substring);
        let keys = sorted_keys
            .iter()
            .filter(|key| finder.find(key.as_bytes()).is_some())
            .cloned()
            .collect();
        Ok(Some(keys))
    }
}

impl StrMapIndexPrefixRead for MutableMapIndex<str> {
    fn has_prefix_index(&self) -> bool {
        self.in_memory_index.has_prefix_index()
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        self.in_memory_index.prefix_keys_with_counts(prefix)
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        self.in_memory_index.prefix_stats(prefix)
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        self.in_memory_index.substring_keys(substring)
    }
}

impl<S: UniversalRead> StrMapIndexPrefixRead for ImmutableMapIndex<str, S> {
    fn has_prefix_index(&self) -> bool {
        self.sorted_keys.is_some()
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        let start = sorted_keys.partition_point(|key| key.as_str() < prefix);
        let keys = sorted_keys[start..]
            .iter()
            .take_while(|key| key.starts_with(prefix))
            .map(|key| {
                // Live count; `None` means every posting of the key has been
                // deleted since load.
                let count = self.get_count_for_value(key.as_str())?.unwrap_or(0);
                Ok((key.clone(), count))
            })
            .collect::<OperationResult<_>>()?;
        Ok(Some(keys))
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        let start = sorted_keys.partition_point(|key| key.as_str() < prefix);
        let mut stats = PrefixIndexStats::default();
        for key in sorted_keys[start..]
            .iter()
            .take_while(|key| key.starts_with(prefix))
        {
            stats.keys += 1;
            stats.postings += self.get_count_for_value(key.as_str())?.unwrap_or(0);
        }
        Ok(Some(stats))
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        let Some(sorted_keys) = &self.sorted_keys else {
            return Ok(None);
        };
        // Built once, rather than per key as `str::contains` would.
        let finder = memchr::memmem::Finder::new(substring);
        let keys = sorted_keys
            .iter()
            .filter(|key| finder.find(key.as_bytes()).is_some())
            .cloned()
            .collect();
        Ok(Some(keys))
    }
}

impl<S: UniversalRead> StrMapIndexPrefixRead for OnDiskMapIndex<str, S> {
    fn has_prefix_index(&self) -> bool {
        self.storage.prefix_index.is_some()
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        let Some(prefix_index) = &self.storage.prefix_index else {
            return Ok(None);
        };
        let mut keys = Vec::new();
        prefix_index.for_each_key_with_prefix(prefix.as_bytes(), &mut |key, count| {
            let key = std::str::from_utf8(key).map_err(|_| {
                OperationError::service_error("Prefix index contains non-UTF-8 key")
            })?;
            keys.push((EcoString::from(key), count));
            Ok(())
        })?;
        Ok(Some(keys))
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        let Some(prefix_index) = &self.storage.prefix_index else {
            return Ok(None);
        };
        Ok(Some(prefix_index.prefix_stats(prefix.as_bytes())?))
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        let Some(prefix_index) = &self.storage.prefix_index else {
            return Ok(None);
        };
        // Match on the raw key bytes, so the UTF-8 validation below runs for
        // matched keys only instead of every key in the index. Sound because
        // UTF-8 is self-synchronizing: a byte-level occurrence of a valid
        // UTF-8 needle inside valid UTF-8 always starts on a character
        // boundary, so byte and `str` matching agree. The finder is built
        // once, rather than per key as `str::contains` would.
        let finder = memchr::memmem::Finder::new(substring);
        let mut keys = Vec::new();
        prefix_index.for_each_key(&mut |key, _count| {
            if finder.find(key).is_none() {
                return Ok(());
            }
            let key = std::str::from_utf8(key).map_err(|_| {
                OperationError::service_error("Prefix index contains non-UTF-8 key")
            })?;
            keys.push(EcoString::from(key));
            Ok(())
        })?;
        Ok(Some(keys))
    }
}

impl StrMapIndexPrefixRead for MapIndex<str> {
    fn has_prefix_index(&self) -> bool {
        match self {
            MapIndex::Mutable(index) => index.has_prefix_index(),
            MapIndex::Immutable(index) => index.has_prefix_index(),
            MapIndex::OnDisk(index) => index.has_prefix_index(),
        }
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        match self {
            MapIndex::Mutable(index) => index.prefix_keys_with_counts(prefix),
            MapIndex::Immutable(index) => index.prefix_keys_with_counts(prefix),
            MapIndex::OnDisk(index) => index.prefix_keys_with_counts(prefix),
        }
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        match self {
            MapIndex::Mutable(index) => index.prefix_stats(prefix),
            MapIndex::Immutable(index) => index.prefix_stats(prefix),
            MapIndex::OnDisk(index) => index.prefix_stats(prefix),
        }
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        match self {
            MapIndex::Mutable(index) => index.substring_keys(substring),
            MapIndex::Immutable(index) => index.substring_keys(substring),
            MapIndex::OnDisk(index) => index.substring_keys(substring),
        }
    }
}

impl<S: UniversalRead> StrMapIndexPrefixRead for ReadOnlyMapIndex<str, S>
where
    Vec<<str as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn has_prefix_index(&self) -> bool {
        match self {
            ReadOnlyMapIndex::Appendable(_) => false,
            ReadOnlyMapIndex::Immutable(index) => index.has_prefix_index(),
            ReadOnlyMapIndex::OnDisk(index) => index.has_prefix_index(),
        }
    }

    fn prefix_keys_with_counts(
        &self,
        prefix: &str,
    ) -> OperationResult<Option<Vec<(EcoString, usize)>>> {
        match self {
            // Prefix support is not wired for the read-only appendable
            // variant; see `ReadOnlyAppendableMapIndex::open`.
            ReadOnlyMapIndex::Appendable(_) => Ok(None),
            ReadOnlyMapIndex::Immutable(index) => index.prefix_keys_with_counts(prefix),
            ReadOnlyMapIndex::OnDisk(index) => index.prefix_keys_with_counts(prefix),
        }
    }

    fn prefix_stats(&self, prefix: &str) -> OperationResult<Option<PrefixIndexStats>> {
        match self {
            ReadOnlyMapIndex::Appendable(_) => Ok(None),
            ReadOnlyMapIndex::Immutable(index) => index.prefix_stats(prefix),
            ReadOnlyMapIndex::OnDisk(index) => index.prefix_stats(prefix),
        }
    }

    fn substring_keys(&self, substring: &str) -> OperationResult<Option<Vec<EcoString>>> {
        match self {
            ReadOnlyMapIndex::Appendable(_) => Ok(None),
            ReadOnlyMapIndex::Immutable(index) => index.substring_keys(substring),
            ReadOnlyMapIndex::OnDisk(index) => index.substring_keys(substring),
        }
    }
}
