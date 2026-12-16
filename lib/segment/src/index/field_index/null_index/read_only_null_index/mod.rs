use std::path::PathBuf;

use common::universal_io::UniversalRead;

use super::LazyValuesCounts;
use crate::common::flags::read_only_flags::ReadOnlyFlags;
use crate::index::payload_config::IndexMutability;

mod lifecycle;
mod live_reload;
mod read_ops;

/// Read-only counterpart of [`MutableNullIndex`][1] / [`ImmutableNullIndex`][2].
///
/// Flags are materialized into in-memory roaring bitmaps on first use, not on
/// open — nothing this index needs at open touches them. The backing storage is
/// bound to [`UniversalRead`][3] only — no buffer, no flusher, no write path. Query logic (filter / cardinality / condition checker) is
/// shared with the writable variant via the [`NullIndexRead`][4] trait.
///
/// Each [`ReadOnlyFlags`] retains its backend `S` so a [`LiveReload`][5]
/// can reopen the backing files and resync on reload, instead of
/// re-materializing the bitmaps from scratch.
///
/// [1]: super::mutable_null_index::MutableNullIndex
/// [2]: super::immutable_null_index::ImmutableNullIndex
/// [3]: common::universal_io::UniversalRead
/// [4]: super::read_ops::NullIndexRead
/// [5]: crate::index::field_index::LiveReload
pub struct ReadOnlyNullIndex<S: UniversalRead> {
    pub(super) _base_dir: PathBuf,
    pub(super) storage: ReadOnlyStorage<S>,
    pub(super) total_point_count: usize,
    /// Value counts per point, read on the first `values_count` condition only
    pub(super) values_counts: LazyValuesCounts<S>,
}

pub(super) struct ReadOnlyStorage<S: UniversalRead> {
    /// Points which have at least one value
    pub(super) has_values_flags: ReadOnlyFlags<S>,
    /// Points which have null values
    pub(super) is_null_flags: ReadOnlyFlags<S>,
}

impl<S: UniversalRead> ReadOnlyNullIndex<S> {
    /// Reports the on-disk format's mutability, mirroring
    /// [`NullIndex::get_mutability_type`][1].
    ///
    /// `MutableNullIndex` and `ImmutableNullIndex` share the same on-disk
    /// layout (the latter is a newtype wrapper around the former — see
    /// `ImmutableNullIndex(MutableNullIndex)`), so the read path cannot
    /// distinguish them from the files alone. The read-only wrapper denies
    /// mutation either way, so it conservatively reports
    /// [`IndexMutability::Immutable`]. If a future caller needs to preserve
    /// the writable-side label exactly (e.g. for round-tripping
    /// [`FullPayloadIndexType`][2] against the persisted schema), the
    /// mutability should be threaded through [`Self::open`] and stored on the
    /// struct.
    ///
    /// [1]: super::super::NullIndex::get_mutability_type
    /// [2]: crate::index::payload_config::FullPayloadIndexType
    pub fn get_mutability_type(&self) -> IndexMutability {
        IndexMutability::Immutable
    }
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::sorted_slice::SortedSlice;
    use common::universal_io::{
        IsNotFound as _, MmapFile, ReadOnly, UniversalRead, UniversalReadFs,
    };
    use itertools::Itertools as _;
    use serde_json::{Value, json};
    use tempfile::TempDir;

    use super::super::mutable_null_index::{HAS_VALUES_DIRNAME, IS_NULL_DIRNAME, MutableNullIndex};
    use super::super::read_ops::NullIndexRead;
    use super::ReadOnlyNullIndex;
    use crate::index::field_index::{
        FieldIndexBuilderTrait, LiveReload, PayloadFieldIndex, PayloadFieldIndexRead,
    };
    use crate::json_path::JsonPath;
    use crate::types::FieldCondition;

    /// Build a writable null index on disk, then open it read-only through a
    /// write-prevented `ReadOnlyFs<MmapFs>` backend and assert the read surface
    /// (both bitmaps and the persisted length) matches what was written.
    #[test]
    fn read_only_null_index_round_trip() {
        let dir = TempDir::with_prefix("read_only_null_index").unwrap();
        let _scope = ambient::test_guard();

        let null_in_array = Value::Array(vec![Value::String("x".to_string()), Value::Null]);
        let mut builder = MutableNullIndex::builder(dir.path(), 0).unwrap();
        builder.add_point(0, &[&Value::Null]).unwrap(); // null, no values
        builder.add_point(1, &[&null_in_array]).unwrap(); // null + values
        builder.add_point(2, &[]).unwrap(); // empty
        builder.add_point(3, &[&json!(true)]).unwrap(); // values, not null
        let total = 4;
        builder.finalize().unwrap();

        // `S = ReadOnly<MmapFile>` → `S::Fs = ReadOnlyFs<MmapFs>`, named via the
        // associated-type projection since the wrapper type isn't exported.
        // The read-only filesystem context is `Default`.
        type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
        let fs = RoFs::from_context(Default::default()).unwrap();

        let index = ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), total)
            .unwrap()
            .unwrap();

        let key = JsonPath::new("test");
        let is_null = FieldCondition::new_is_null(key.clone(), true);
        let is_not_empty = FieldCondition {
            key: key.clone(),
            r#match: None,
            range: None,
            geo_bounding_box: None,
            geo_radius: None,
            geo_polygon: None,
            values_count: None,
            is_empty: Some(false),
            is_null: None,
        };
        let is_empty = FieldCondition {
            key: key.clone(),
            r#match: None,
            range: None,
            geo_bounding_box: None,
            geo_radius: None,
            geo_polygon: None,
            values_count: None,
            is_empty: Some(true),
            is_null: None,
        };

        // Bitmap-driven branches: the set positions came back intact.
        assert_eq!(
            index.filter(&is_null).unwrap().unwrap().collect_vec(),
            vec![0, 1],
        );
        assert_eq!(
            index.filter(&is_not_empty).unwrap().unwrap().collect_vec(),
            vec![1, 3],
        );
        // `len`-driven branch: iter_falses over [0, len) chained with [len, total).
        // Wrong `len` (e.g. 0) would wrongly include points 1 and 3 here.
        assert_eq!(
            index.filter(&is_empty).unwrap().unwrap().collect_vec(),
            vec![0, 2],
        );
        // Length read straight from the status file.
        assert_eq!(index.count_indexed_points().unwrap(), 4);

        assert!(index.values_is_empty(0).unwrap());
        assert!(!index.values_is_empty(1).unwrap());
        assert!(index.values_is_empty(2).unwrap());
        assert!(!index.values_is_empty(3).unwrap());

        assert!(index.values_is_null(0).unwrap());
        assert!(index.values_is_null(1).unwrap());
        assert!(!index.values_is_null(3).unwrap());
    }

    /// The incremental `LiveReload` path must land on exactly the same in-memory
    /// state as a fresh `ReadOnlyNullIndex::open` over the post-write files.
    ///
    /// A writer keeps mutating the on-disk flags after the read-only view is
    /// open: a point is deleted, one flips from empty to having a value, and a
    /// null point is appended. `live_reload` is handed only that delta, yet its
    /// bitmaps and the `total_point_count`-driven `is_empty` results must match
    /// the authoritative re-open.
    /// The bitmaps are lazy, so `live_reload` has two distinct paths: patch the
    /// in-memory bitmap in place, or — when nothing has materialized it yet —
    /// leave it alone and let the eventual scan read the updated file. Both must
    /// land on the same state, so both are exercised.
    #[test]
    fn live_reload_matches_fresh_open_materialized() {
        live_reload_matches_fresh_open(true);
    }

    #[test]
    fn live_reload_matches_fresh_open_lazy() {
        live_reload_matches_fresh_open(false);
    }

    fn live_reload_matches_fresh_open(materialize_before_reload: bool) {
        let dir = TempDir::with_prefix("read_only_null_index_live_reload").unwrap();
        let _scope = ambient::test_guard();

        // Initial on-disk state: points 0..=3 (total 4).
        let null_in_array = Value::Array(vec![Value::String("x".to_string()), Value::Null]);
        let mut builder = MutableNullIndex::builder(dir.path(), 0).unwrap();
        builder.add_point(0, &[&Value::Null]).unwrap(); // null, no values
        builder.add_point(1, &[&null_in_array]).unwrap(); // null + values
        builder.add_point(2, &[]).unwrap(); // empty
        builder.add_point(3, &[&json!(true)]).unwrap(); // values, not null
        let mut index = builder.finalize().unwrap();

        type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
        let fs = RoFs::from_context(Default::default()).unwrap();

        // Read-only view of points 0..=3, taken before the writer continues.
        let mut reloaded = ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), 4)
            .unwrap()
            .unwrap();

        if materialize_before_reload {
            // Pull both bitmaps into memory, so the reload below takes its
            // in-place delta path rather than deferring to a later scan.
            reloaded.values_is_null(0).unwrap();
            reloaded.values_is_empty(0).unwrap();
        }

        // Writer's delta: drop point 1, flip point 2 (empty -> value), append a
        // null point 4 (which grows `total_point_count` to 5).
        index.remove_point(1).unwrap();
        index.add_point(2, &[&json!(true)]).unwrap();
        index.add_point(4, &[&Value::Null]).unwrap();
        index.flusher()().unwrap();
        let total = 5;

        reloaded
            .live_reload(
                &fs,
                &SortedSlice::new(&[1]).unwrap(),
                &SortedSlice::new(&[2, 4]).unwrap(),
            )
            .unwrap();

        let fresh = ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), total)
            .unwrap()
            .unwrap();

        let key = JsonPath::new("test");
        let is_null = FieldCondition::new_is_null(key.clone(), true);
        let is_not_empty = FieldCondition {
            key: key.clone(),
            r#match: None,
            range: None,
            geo_bounding_box: None,
            geo_radius: None,
            geo_polygon: None,
            values_count: None,
            is_empty: Some(false),
            is_null: None,
        };
        let is_empty = FieldCondition {
            key: key.clone(),
            r#match: None,
            range: None,
            geo_bounding_box: None,
            geo_radius: None,
            geo_polygon: None,
            values_count: None,
            is_empty: Some(true),
            is_null: None,
        };

        let reloaded_null = reloaded.filter(&is_null).unwrap().unwrap().collect_vec();
        let reloaded_not_empty = reloaded
            .filter(&is_not_empty)
            .unwrap()
            .unwrap()
            .collect_vec();
        let reloaded_empty = reloaded.filter(&is_empty).unwrap().unwrap().collect_vec();
        let fresh_null = fresh.filter(&is_null).unwrap().unwrap().collect_vec();
        let fresh_not_empty = fresh.filter(&is_not_empty).unwrap().unwrap().collect_vec();
        let fresh_empty = fresh.filter(&is_empty).unwrap().unwrap().collect_vec();

        // Parity with the authoritative re-open …
        assert_eq!(reloaded_null, fresh_null);
        assert_eq!(reloaded_not_empty, fresh_not_empty);
        assert_eq!(reloaded_empty, fresh_empty);
        assert_eq!(
            reloaded.count_indexed_points().unwrap(),
            fresh.count_indexed_points().unwrap()
        );

        // … and the concrete expected sets. Point 2's flip moves it from empty
        // to has-values, point 1 is gone, point 4 is an appended null, and the
        // grown `total_point_count` (5) drives the `is_empty` tail.
        assert_eq!(reloaded_null, vec![0, 4]);
        assert_eq!(reloaded_not_empty, vec![2, 3]);
        assert_eq!(reloaded_empty, vec![0, 1, 4]);
        assert_eq!(reloaded.count_indexed_points().unwrap(), 5);
    }

    /// A partial on-disk layout — exactly one of the `has_values` / `is_null`
    /// flag directories present — fails `open` in either direction, rather than
    /// silently reporting a missing index. The error is not-found (naming the
    /// missing half): that is what a follower sees when the leader removes the
    /// segment between the two opens, and it must be able to retry on it.
    #[test]
    fn open_inconsistent_storage_errors() {
        type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
        let fs = RoFs::from_context(Default::default()).unwrap();

        let build = || {
            let dir = TempDir::with_prefix("read_only_null_inconsistent").unwrap();
            let _scope = ambient::test_guard();
            let mut builder = MutableNullIndex::builder(dir.path(), 0).unwrap();
            let value = json!(true);
            builder.add_point(0, &[&value]).unwrap();
            builder.finalize().unwrap();
            dir
        };

        // `has_values` present, `is_null` removed.
        let dir = build();
        fs_err::remove_dir_all(dir.path().join(IS_NULL_DIRNAME)).unwrap();
        let Err(err) = ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), 1) else {
            panic!("half-present null index must not open");
        };
        assert!(err.is_not_found(), "{err}");
        assert!(err.to_string().contains(IS_NULL_DIRNAME), "{err}");

        // `is_null` present, `has_values` removed.
        let dir = build();
        fs_err::remove_dir_all(dir.path().join(HAS_VALUES_DIRNAME)).unwrap();
        let Err(err) = ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), 1) else {
            panic!("half-present null index must not open");
        };
        assert!(err.is_not_found(), "{err}");
        assert!(err.to_string().contains(HAS_VALUES_DIRNAME), "{err}");
    }

    /// Value counts are written by the immutable builder only, and read on first
    /// use, never when the index is opened.
    #[test]
    fn values_counts_are_read_on_first_use() {
        use super::super::immutable_null_index::ImmutableNullIndex;
        use super::super::values_counts::VALUES_COUNTS_FILE;
        use crate::types::ValuesCount;

        type RoFs = <ReadOnly<MmapFile> as UniversalRead>::Fs;
        let fs = RoFs::from_context(Default::default()).unwrap();
        let open = |dir: &TempDir| {
            ReadOnlyNullIndex::<ReadOnly<MmapFile>>::open(&fs, dir.path(), 3)
                .unwrap()
                .unwrap()
        };
        let _scope = ambient::test_guard();

        let dir = TempDir::with_prefix("null_index_values_counts").unwrap();
        let mut builder = ImmutableNullIndex::builder(dir.path(), 0).unwrap();
        builder.add_point(0, &[&json!(["a", "a"])]).unwrap();
        builder.add_point(1, &[&json!("a")]).unwrap();
        builder.add_point(2, &[]).unwrap();
        builder.finalize().unwrap();
        let file = dir.path().join(VALUES_COUNTS_FILE);
        assert!(file.is_file());

        // Part of the index files, so snapshots carry it
        let immutable =
            ImmutableNullIndex::open(dir.path(), 3, &common::bitvec::BitVec::repeat(false, 3))
                .unwrap()
                .unwrap();
        assert!(NullIndexRead::files(&immutable).contains(&file));
        drop(immutable);

        // Opened cold: nothing is read until the first `values_count` condition
        let index = open(&dir);
        assert!(!index.values_counts.is_loaded());
        let counts = index.values_counts().unwrap().unwrap();
        assert!(index.values_counts.is_loaded());
        let two = ValuesCount {
            lt: None,
            gt: None,
            gte: Some(2),
            lte: Some(2),
        };
        assert_eq!(counts.matching_non_zero(&two).iter().collect_vec(), [0]);

        // No counts file: the index opens, and has no counts
        drop(index);
        fs_err::remove_file(&file).unwrap();
        assert!(open(&dir).values_counts().unwrap().is_none());

        // No counts for a mutable index, for one built without them, or with
        // several values for a point
        let mutable_dir = TempDir::with_prefix("null_index_no_counts").unwrap();
        let mut builder = MutableNullIndex::builder(mutable_dir.path(), 0).unwrap();
        builder.add_point(0, &[&json!(["a"])]).unwrap();
        let mutable = builder.finalize().unwrap();
        assert!(mutable.values_counts().unwrap().is_none());

        let without_dir = TempDir::with_prefix("null_index_without_counts").unwrap();
        let mut builder = ImmutableNullIndex::builder(without_dir.path(), 0)
            .unwrap()
            .without_values_counts();
        builder.add_point(0, &[&json!(["a"])]).unwrap();
        builder.finalize().unwrap();

        let several_dir = TempDir::with_prefix("null_index_several_values").unwrap();
        let mut builder = ImmutableNullIndex::builder(several_dir.path(), 0).unwrap();
        builder.add_point(0, &[&json!("a"), &json!("b")]).unwrap();
        builder.finalize().unwrap();

        for dir in [&mutable_dir, &without_dir, &several_dir] {
            assert!(!dir.path().join(VALUES_COUNTS_FILE).exists());
            assert!(open(dir).values_counts().unwrap().is_none());
        }
    }
}
