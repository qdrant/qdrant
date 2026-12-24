use std::ops::Bound;

use common::ambient;
use common::bitvec::BitVec;
use common::types::PointOffsetType;
use common::universal_io::MmapFs;
use rand::prelude::StdRng;
use rand::{RngExt as _, SeedableRng as _};

use super::super::mutable_numeric_index::InMemoryNumericIndex;
use super::super::numeric_index_read::NumericIndexRead as _;
use super::{BLOCK_POINTS, OnDiskNumericIndex};
use crate::index::field_index::numeric_point::Point;
use crate::types::{FloatPayloadType, Memory};

type Index = OnDiskNumericIndex<FloatPayloadType>;
type Bounds = (
    Bound<Point<FloatPayloadType>>,
    Bound<Point<FloatPayloadType>>,
);

/// Enough for ranges of many blocks, of 1,024 pairs each.
const POINTS: usize = 60_000;

/// Ranges with a bound on a value, between two of them, and with none.
fn random_bounds(rng: &mut StdRng, values: &[(PointOffsetType, FloatPayloadType)]) -> Bounds {
    let mut bound = |id: PointOffsetType| {
        let (_, value) = values[rng.random_range(0..values.len())];
        match rng.random_range(0..4) {
            0 => Bound::Unbounded,
            1 => Bound::Included(Point::new(value, id)),
            2 => Bound::Excluded(Point::new(value, id)),
            _ => Bound::Included(Point::new(rng.random_range(-0.1..1.1), id)),
        }
    };
    let (start, end) = (bound(PointOffsetType::MIN), bound(PointOffsetType::MAX));
    let is_reversed = match (&start, &end) {
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => a > b,
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
    };
    if is_reversed {
        (end, start)
    } else {
        (start, end)
    }
}

fn points_between(index: &Index, (start, end): Bounds) -> Vec<PointOffsetType> {
    let mut pushed = Vec::new();
    index.push_values_range(start, end, &mut pushed).unwrap();
    let mut points: Vec<PointOffsetType> = index.values_range(start, end).unwrap().collect();
    for points in [&mut pushed, &mut points] {
        points.sort_unstable();
        points.dedup();
    }
    assert_eq!(pushed, points);
    points
}

/// The points of a range are the same from the lists of blocks as from the pairs.
#[test]
fn lists_of_blocks_have_the_points_of_a_range() {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    for values_per_point in [1, 3] {
        let ids = 0..(POINTS / values_per_point) as PointOffsetType;
        let values: Vec<(PointOffsetType, FloatPayloadType)> = ids
            .clone()
            .flat_map(|id| (0..values_per_point).map(move |_| id))
            // A third of all values are few, and shared by many points
            .map(|id| {
                let value = if rng.random_bool(0.3) {
                    f64::from(rng.random_range(0..4)) / 4.0
                } else {
                    rng.random_range(0.0..1.0)
                };
                (id, value)
            })
            .collect();
        let deleted: BitVec = ids.map(|id| id % 7 == 3).collect();
        let dir = tempfile::tempdir().unwrap();
        let in_memory: InMemoryNumericIndex<FloatPayloadType> = values.iter().copied().collect();
        let mut index =
            Index::build(&MmapFs, in_memory, dir.path(), Memory::Cold, &deleted).unwrap();
        index.remove_point(10);

        let bounds: Vec<Bounds> = std::iter::once((Bound::Unbounded, Bound::Unbounded))
            .chain((0..150).map(|_| random_bounds(&mut rng, &values)))
            .collect();
        let mut by_lists = 0;
        let points_of_all: Vec<Vec<PointOffsetType>> = bounds
            .iter()
            .map(|&(start, end)| {
                let mut points = Vec::new();
                let read = index.push_points_of_blocks(&start, &end, &mut points);
                by_lists += usize::from(read.unwrap());
                let price = index.values_range_bytes(start, end).unwrap().unwrap();
                assert!(price < (POINTS * 16) as u64, "{price}");
                points_between(&index, (start, end))
            })
            .collect();
        assert!((40..150).contains(&by_lists), "{by_lists} by lists");
        for ((start, end), points) in bounds.iter().zip(&points_of_all) {
            let mut expected: Vec<PointOffsetType> = values
                .iter()
                .filter(|&&(id, value)| {
                    let range = (start.as_ref(), end.as_ref());
                    let is_within = std::ops::RangeBounds::contains(&range, &Point::new(value, id));
                    is_within && id % 7 != 3 && id != 10
                })
                .map(|&(id, _)| id)
                .collect();
            expected.dedup();
            assert_eq!(points, &expected, "{start:?} to {end:?}");
        }

        // As of an index built before there were lists
        drop(index);
        let [lists, offsets] = BLOCK_POINTS.paths(dir.path());
        for (damage, file) in [("cut short", &lists), ("removed", &offsets)] {
            match damage {
                "removed" => fs_err::remove_file(file).unwrap(),
                _ => {
                    let bytes = fs_err::read(file).unwrap();
                    fs_err::write(file, &bytes[..bytes.len() - 1]).unwrap();
                }
            }
            let mut index = Index::open(&MmapFs, dir.path(), Memory::Cold, &deleted)
                .unwrap()
                .unwrap();
            index.remove_point(10);
            assert!(index.storage.block_points.is_none(), "{damage}");
            assert!(!index.files().contains(&lists));
            for (&bounds, points) in bounds.iter().zip(&points_of_all).step_by(10) {
                assert_eq!(&points_between(&index, bounds), points, "{damage}");
            }
        }
    }
}

#[test]
fn lists_of_blocks_are_files_of_the_index() {
    let _scope = ambient::test_guard();
    let dir = tempfile::tempdir().unwrap();
    let in_memory: InMemoryNumericIndex<FloatPayloadType> =
        (0..3_000).map(|id| (id, f64::from(id))).collect();
    let deleted = BitVec::repeat(false, 3_000);
    let index = Index::build(&MmapFs, in_memory, dir.path(), Memory::Cached, &deleted).unwrap();
    for path in BLOCK_POINTS.paths(dir.path()) {
        assert!(path.exists());
        assert!(index.files().contains(&path));
        assert!(index.immutable_files().contains(&path));
    }
    index.clear_cache().unwrap();
    index.wipe().unwrap();
    assert!(!dir.path().exists());
}
