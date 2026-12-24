//! Cells of the map that hold all geohashes of a beginning, of any number of bits.
//!
//! A geohash of the full length is a number of 60 bits: those of the longitude and of the latitude in
//! turns. All numbers with the same first bits are of one cell, a rectangle of the map, and one bit
//! more is one of its halves.

use std::ops::Range;

use ordered_float::OrderedFloat;

use crate::index::field_index::geo_hash::{GeoHash, corner_of_full_hash};
use crate::types::GeoPoint;

/// Bits of a geohash of the full length.
const FULL_BITS: u32 = 60;

/// Degrees from the west end of the map to the east end, and from the south end to the north end.
const MAP_WIDTH: f64 = 360.0;
const MAP_HEIGHT: f64 = 180.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GeoCell {
    /// The number of the first geohash of the full length in the cell.
    first: u64,
    /// The bits that all of them share.
    bits: u32,
}

/// A rectangle on the map, in degrees.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoArea {
    pub west: f64,
    pub east: f64,
    pub south: f64,
    pub north: f64,
}

impl GeoArea {
    pub fn center(&self) -> GeoPoint {
        let Self {
            west,
            east,
            south,
            north,
        } = self;
        GeoPoint {
            lon: OrderedFloat((west + east) / 2.0),
            lat: OrderedFloat((south + north) / 2.0),
        }
    }
}

impl GeoCell {
    /// The cell of all geohashes that begin with `prefix`.
    pub(super) fn of_prefix(prefix: GeoHash) -> Self {
        Self {
            first: prefix.number(),
            bits: prefix.len() as u32 * GeoHash::CHAR_BITS,
        }
    }

    /// The numbers of the geohashes of the full length in the cell.
    pub(super) fn numbers(&self) -> Range<u64> {
        self.first..self.first + (1 << (FULL_BITS - self.bits))
    }

    /// The two halves, in the order of their geohashes. `None` for a cell of one geohash.
    pub(super) fn halves(&self) -> Option<[Self; 2]> {
        let bits = self.bits + 1;
        (bits <= FULL_BITS).then(|| {
            let half = |first| Self { first, bits };
            [
                half(self.first),
                half(self.first + (1 << (FULL_BITS - bits))),
            ]
        })
    }

    pub(super) fn area(&self) -> GeoArea {
        let GeoPoint { lon, lat } = corner_of_full_hash(self.first);
        let (west, south) = (lon.0, lat.0);
        // The first bit is of the longitude
        let halved = |size: f64, times: u32| size / (1u64 << times) as f64;
        GeoArea {
            west,
            east: west + halved(MAP_WIDTH, self.bits.div_ceil(2)),
            south,
            north: south + halved(MAP_HEIGHT, self.bits / 2),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::field_index::geo_hash::{encode_max_precision, geo_hash_to_box};

    #[test]
    fn a_cell_is_the_box_of_its_prefix() {
        let hash = encode_max_precision(13.4, 52.5).unwrap();
        for len in 0..=hash.len() {
            let prefix = hash.truncate(len);
            let area = GeoCell::of_prefix(prefix).area();
            let expected = if prefix.is_empty() {
                GeoArea {
                    west: -180.0,
                    east: 180.0,
                    south: -90.0,
                    north: 90.0,
                }
            } else {
                let expected = geo_hash_to_box(prefix);
                GeoArea {
                    west: expected.top_left.lon.0,
                    east: expected.bottom_right.lon.0,
                    south: expected.bottom_right.lat.0,
                    north: expected.top_left.lat.0,
                }
            };
            for (side, expected) in [
                (area.west, expected.west),
                (area.east, expected.east),
                (area.south, expected.south),
                (area.north, expected.north),
            ] {
                assert!((side - expected).abs() < 1e-9, "{prefix}: {area:?}");
            }
        }
    }

    #[test]
    fn halves_are_the_whole_cell() {
        let mut cell = GeoCell::of_prefix(GeoHash::default());
        assert_eq!(cell.numbers(), 0..1 << FULL_BITS);
        for bits in 0..FULL_BITS {
            let [low, high] = cell.halves().unwrap();
            assert_eq!(low.numbers().start, cell.numbers().start);
            assert_eq!(low.numbers().end, high.numbers().start);
            assert_eq!(high.numbers().end, cell.numbers().end);
            let (whole, low_area, high_area) = (cell.area(), low.area(), high.area());
            if bits % 2 == 0 {
                assert_eq!(low_area.east, high_area.west);
                assert_eq!((low_area.south, low_area.north), (whole.south, whole.north));
            } else {
                assert_eq!(low_area.north, high_area.south);
                assert_eq!((low_area.west, low_area.east), (whole.west, whole.east));
            }
            cell = if bits % 3 == 0 { high } else { low };
        }
        assert_eq!(cell.halves(), None);
        assert_eq!(cell.numbers().count(), 1);
    }
}
