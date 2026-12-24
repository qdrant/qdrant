use std::ops::Range;

use common::ambient;
use common::bitvec::BitVec;
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, MmapFs};
use ordered_float::OrderedFloat;
use rand::prelude::StdRng;
use rand::{RngExt as _, SeedableRng as _};
use rstest::rstest;
use serde_json::json;

use super::super::GEO_QUERY_MAX_REGION;
use super::super::cell_checks::CheckGeoCell;
use super::super::mutable_geo_index::InMemoryGeoIndex;
use super::super::read_ops::{filter_into, list_bytes};
use super::blocks_of_shape::blocks_of_shape;
use super::{BLOCK_POINTS, OnDiskGeoIndex};
use crate::index::field_index::geo_hash::{
    GeoHash, circle_hashes, encode_max_precision, polygon_hashes, rectangle_hashes,
};
use crate::json_path::JsonPath;
use crate::types::test_utils::build_polygon_with_interiors;
use crate::types::{FieldCondition, GeoBoundingBox, GeoPoint, GeoPolygon, GeoRadius, Memory};

const POINTS: usize = 60_000;

/// How the values lie on the map.
#[derive(Debug, Clone, Copy)]
enum Places {
    Everywhere,
    /// Most of them within a degree or two, and some at the ends of the map.
    Crowded,
    /// Many points to a place.
    Few,
}

fn random_places(rng: &mut StdRng, places: Places, count: usize) -> Vec<GeoPoint> {
    let everywhere = |rng: &mut StdRng| {
        GeoPoint::new_unchecked(
            rng.random_range(-180.0..180.0),
            rng.random_range(-90.0..90.0),
        )
    };
    let few: Vec<GeoPoint> = (0..300).map(|_| everywhere(rng)).collect();
    (0..count)
        .map(|_| match places {
            Places::Everywhere => everywhere(rng),
            Places::Crowded => match rng.random_range(0..100) {
                0 => GeoPoint::new_unchecked(180.0, rng.random_range(-90.0..90.0)),
                1 => GeoPoint::new_unchecked(-180.0, rng.random_range(-90.0..90.0)),
                2 => GeoPoint::new_unchecked(rng.random_range(-180.0..180.0), -90.0),
                3..10 => everywhere(rng),
                _ => GeoPoint::new_unchecked(
                    13.0 + rng.random_range(-1.0..1.0),
                    52.0 + rng.random_range(-0.5..0.5),
                ),
            },
            Places::Few => few[rng.random_range(0..few.len())],
        })
        .collect()
}

/// Shapes of all kinds and sizes, with the condition for each.
fn shapes(rng: &mut StdRng) -> Vec<(FieldCondition, Vec<GeoHash>, Box<dyn CheckGeoCell>)> {
    let key = || JsonPath::new("place");
    let point = GeoPoint::new_unchecked;
    let mut boxes = vec![
        // Bands of the map, one of them over the antimeridian
        (point(-20.0, 90.0), point(90.0, -90.0)),
        (point(170.0, 60.0), point(-150.0, -60.0)),
        (point(-180.0, 90.0), point(180.0, -90.0)),
        (point(12.5, 52.4), point(13.7, 51.7)),
    ];
    let mut circles = vec![
        (point(0.0, 0.0), 5_000_000.0),
        (point(0.0, 85.0), 2_000_000.0),
        (point(50.0, -88.0), 9_000_000.0),
        (point(179.0, 20.0), 3_000_000.0),
        (point(13.1, 52.1), 40_000.0),
        (point(13.1, 52.1), 12_000_000.0),
    ];
    for _ in 0..12 {
        let size: f64 = rng.random_range(0.0f64..60.0).powi(2) / 60.0;
        let (lon, lat) = (
            rng.random_range(-120.0..110.0),
            rng.random_range(-60.0..60.0),
        );
        let north: f64 = lat + size / 2.0;
        boxes.push((point(lon, north.min(90.0)), point(lon + size, lat)));
        circles.push((point(lon, lat), size * 100_000.0 + 1_000.0));
    }
    let star = |x: f64, y: f64, size: f64| -> Vec<(f64, f64)> {
        let corner = |corner: usize| {
            let (angle, reach) = (corner as f64 * 0.628_318, [1.0, 0.4][corner % 2] * size);
            (x + reach * angle.cos(), y + reach * angle.sin())
        };
        (0..10).chain([0]).map(corner).collect()
    };
    let polygons: Vec<GeoPolygon> = [(10.0, 10.0, 60.0), (13.1, 52.1, 0.4), (-100.0, -40.0, 30.0)]
        .map(|(x, y, size)| {
            build_polygon_with_interiors(star(x, y, size), vec![star(x, y, size / 4.0)])
        })
        .into();

    let mut shapes: Vec<(FieldCondition, Vec<GeoHash>, Box<dyn CheckGeoCell>)> = Vec::new();
    for (top_left, bottom_right) in boxes {
        let shape = GeoBoundingBox {
            top_left,
            bottom_right,
        };
        shapes.push((
            FieldCondition::new_geo_bounding_box(key(), shape),
            rectangle_hashes(&shape, GEO_QUERY_MAX_REGION).unwrap(),
            Box::new(shape),
        ));
    }
    for (center, radius) in circles {
        let shape = GeoRadius {
            center,
            radius: OrderedFloat(radius),
        };
        shapes.push((
            FieldCondition::new_geo_radius(key(), shape),
            circle_hashes(&shape, GEO_QUERY_MAX_REGION).unwrap(),
            Box::new(shape),
        ));
    }
    for shape in polygons {
        shapes.push((
            FieldCondition::new_geo_polygon(key(), shape.clone()),
            polygon_hashes(&shape, GEO_QUERY_MAX_REGION).unwrap(),
            Box::new(shape.convert()),
        ));
    }
    shapes
}

fn is_among(runs: &[Range<usize>], block: usize) -> bool {
    runs.iter().any(|run| run.contains(&block))
}

/// Blocks inside a shape have nothing that is outside, and other blocks than those and the ones at
/// the border have nothing that is inside.
#[rstest]
fn blocks_are_sorted_by_a_shape(
    #[values(Places::Everywhere, Places::Crowded)] places: Places,
    #[values(1, 16, 128)] block_len: usize,
) {
    let mut rng = StdRng::seed_from_u64(43);
    let mut values: Vec<(GeoHash, GeoPoint)> = random_places(&mut rng, places, 20_000)
        .into_iter()
        .map(|place| {
            let hash = encode_max_precision(place.lon.0, place.lat.0).unwrap();
            (hash, place)
        })
        .collect();
    values.sort_unstable_by_key(|&(hash, _)| hash);
    // Entries have a geohash each
    values.dedup_by_key(|(hash, _)| *hash);
    let blocks: Vec<&[(GeoHash, GeoPoint)]> = values.chunks(block_len).collect();
    let firsts: Vec<u64> = blocks.iter().map(|block| block[0].0.number()).collect();

    let (mut whole_blocks, mut partial_blocks) = (0, 0);
    for (condition, prefixes, shape) in shapes(&mut rng) {
        let found = blocks_of_shape(&firsts, prefixes, shape.as_ref());
        for runs in [&found.whole, &found.partial] {
            assert!(
                runs.iter()
                    .all(|run| !run.is_empty() && run.end <= blocks.len())
            );
            assert!(runs.windows(2).all(|pair| pair[0].end < pair[1].start));
        }
        for (place, block) in blocks.iter().enumerate() {
            let is_in_shape = |&(_, value): &(GeoHash, GeoPoint)| shape.check_point(&value);
            match (
                is_among(&found.whole, place),
                is_among(&found.partial, place),
            ) {
                (true, true) => panic!("block {place} is in both"),
                (true, false) => {
                    whole_blocks += 1;
                    assert!(block.iter().all(is_in_shape), "{place}: {condition:?}");
                }
                (false, true) => partial_blocks += 1,
                (false, false) => {
                    assert!(!block.iter().any(is_in_shape), "{place}: {condition:?}");
                }
            }
        }
    }
    assert!(whole_blocks > 100, "{whole_blocks}");
    if block_len <= 16 {
        assert!(partial_blocks < whole_blocks, "{partial_blocks} at borders");
    }
}

/// The points of a shape are those whose values are in it, with and without the lists of blocks.
#[rstest]
fn lists_of_blocks_have_the_points_of_a_shape(
    #[values(Places::Everywhere, Places::Crowded, Places::Few)] places: Places,
    #[values(1, 2)] values_per_point: usize,
) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(44);
    let count = POINTS / values_per_point;
    let values: Vec<Vec<GeoPoint>> = (0..count)
        .map(|_| random_places(&mut rng, places, values_per_point))
        .collect();
    let mut in_memory = InMemoryGeoIndex::new();
    for (id, values) in values.iter().enumerate() {
        in_memory
            .add_many_geo_points(id as PointOffsetType, values.clone())
            .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let deleted: BitVec = (0..count).map(|id| id % 7 == 3).collect();
    let mut index =
        OnDiskGeoIndex::<MmapFile>::build(&MmapFs, in_memory, dir.path(), Memory::Cold, &deleted)
            .unwrap();
    index.remove_point(10);
    let points_of = |index: &OnDiskGeoIndex, condition: &FieldCondition| {
        let mut points: Vec<PointOffsetType> = Vec::new();
        assert!(filter_into(index, condition, &mut points).unwrap());
        points.sort_unstable();
        points
    };

    let shapes = shapes(&mut rng);
    let mut points_of_all = Vec::new();
    for (condition, hashes, shape) in &shapes {
        let expected: Vec<PointOffsetType> = values
            .iter()
            .enumerate()
            .filter(|(id, values)| {
                let is_in_shape = values.iter().any(|value| shape.check_point(value));
                is_in_shape && id % 7 != 3 && *id != 10
            })
            .map(|(id, _)| id as PointOffsetType)
            .collect();
        let points = points_of(&index, condition);
        assert_eq!(points, expected, "{condition:?}");
        assert!(list_bytes(&index, condition).unwrap().is_some());
        points_of_all.push(points);

        let read = index.plan_of_shape(hashes.clone(), shape.as_ref()).unwrap();
        assert!(read.is_some());
    }
    assert!(points_of_all.iter().any(|points| points.len() > count / 3));

    // As of an index built before there were lists
    drop(index);
    let [lists, offsets] = BLOCK_POINTS.paths(dir.path());
    fs_err::remove_file(&lists).unwrap();
    fs_err::remove_file(&offsets).unwrap();
    let mut index = OnDiskGeoIndex::open(&MmapFs, dir.path(), Memory::Cold, &deleted)
        .unwrap()
        .unwrap();
    index.remove_point(10);
    assert!(!index.files().contains(&lists));
    for ((condition, _, _), points) in shapes.iter().zip(&points_of_all) {
        assert_eq!(list_bytes(&index, condition).unwrap(), None);
        assert_eq!(&points_of(&index, condition), points, "{condition:?}");
    }
}

#[test]
fn a_shape_of_no_value_has_no_points() {
    let _scope = ambient::test_guard();
    let dir = tempfile::tempdir().unwrap();
    let deleted = BitVec::repeat(false, 1);
    let index = OnDiskGeoIndex::<MmapFile>::build(
        &MmapFs,
        InMemoryGeoIndex::new(),
        dir.path(),
        Memory::Cold,
        &deleted,
    )
    .unwrap();
    let mut rng = StdRng::seed_from_u64(45);
    for (condition, _, _) in shapes(&mut rng) {
        let mut points: Vec<PointOffsetType> = Vec::new();
        assert!(filter_into(&index, &condition, &mut points).unwrap());
        assert!(points.is_empty(), "{}", json!(condition));
    }
}
