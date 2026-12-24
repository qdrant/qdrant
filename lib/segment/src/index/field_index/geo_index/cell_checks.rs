//! Checking a shape against the geohash of a value instead of the value.
//!
//! The index lists its points by geohashes of the full length, each a cell of a few centimeters.
//! A value whose cell is well inside a shape is in the shape, wherever in the cell it is, and one
//! whose cell is far from it is not. Only the values next to the border have to be read.

use crate::index::field_index::geo_hash::{GeoHash, corner_of_full_hash};
use crate::types::{CheckGeoPoint, GeoBoundingBox, GeoPoint, GeoRadius, PolygonWrapper};

/// More than any two values of a cell are apart, in degrees: a cell spans 3.4e-7 of longitude and
/// 1.7e-7 of latitude.
const REACH_DEGREES: f64 = 1e-6;

/// The same in meters: a cell spans 4 cm at the equator, and less elsewhere.
const REACH_METERS: f64 = 1.0;

/// The latitude the cells at the south end of the map begin at.
const SOUTH_END: f64 = -90.0;

/// Where the values of a cell are, next to a shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellPlace {
    /// All of them are in the shape.
    Inside,
    /// None of them is.
    Outside,
    /// The geohash does not tell.
    NearBorder,
}

/// Shapes that can be checked against a cell.
pub trait CheckGeoCell: CheckGeoPoint {
    /// Where everything within the reach of a cell of `point` is.
    fn place_around(&self, point: &GeoPoint) -> CellPlace;
}

/// Of a shape that holds the point after it shrank by the reach of a cell, or after it grew by it.
fn place(held_by_smaller: bool, held_by_larger: bool) -> CellPlace {
    match (held_by_smaller, held_by_larger) {
        (true, _) => CellPlace::Inside,
        (false, true) => CellPlace::NearBorder,
        (false, false) => CellPlace::Outside,
    }
}

impl CheckGeoCell for GeoBoundingBox {
    fn place_around(&self, point: &GeoPoint) -> CellPlace {
        let Self {
            top_left,
            bottom_right,
        } = self;
        let (lon, lat) = (point.lon.0, point.lat.0);
        let held_by = |grown: f64| {
            let (west, east) = (top_left.lon.0 - grown, bottom_right.lon.0 + grown);
            let (north, south) = (top_left.lat.0 + grown, bottom_right.lat.0 - grown);
            // As the box itself is checked: it can cross the antimeridian
            let by_longitude = if top_left.lon > bottom_right.lon {
                lon > west || lon < east
            } else {
                west < lon && lon < east
            };
            by_longitude && south < lat && lat < north
        };
        place(held_by(-REACH_DEGREES), held_by(REACH_DEGREES))
    }
}

impl CheckGeoCell for GeoRadius {
    fn place_around(&self, point: &GeoPoint) -> CellPlace {
        let Self { center, radius } = self;
        let held_by = |grown: f64| {
            let circle = Self {
                center: *center,
                radius: *radius + grown,
            };
            circle.check_point(point)
        };
        place(held_by(-REACH_METERS), held_by(REACH_METERS))
    }
}

impl CheckGeoCell for PolygonWrapper {
    fn place_around(&self, point: &GeoPoint) -> CellPlace {
        // On the plane of degrees, as the polygon itself is checked
        let mut rings = std::iter::once(self.polygon.exterior()).chain(self.polygon.interiors());
        let near_border = rings.any(|ring| {
            ring.lines().any(|edge| {
                let (along_x, along_y) = (edge.end.x - edge.start.x, edge.end.y - edge.start.y);
                let (x, y) = (point.lon.0 - edge.start.x, point.lat.0 - edge.start.y);
                let length = along_x * along_x + along_y * along_y;
                let nearest = if length > 0.0 {
                    ((x * along_x + y * along_y) / length).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let (x, y) = (x - nearest * along_x, y - nearest * along_y);
                x * x + y * y <= REACH_DEGREES * REACH_DEGREES
            })
        });
        if near_border {
            CellPlace::NearBorder
        } else if self.check_point(point) {
            CellPlace::Inside
        } else {
            CellPlace::Outside
        }
    }
}

/// Where the values of the cell `hash` are, next to `shape`.
pub(super) fn place_of_cell(shape: &impl CheckGeoCell, hash: GeoHash) -> CellPlace {
    match corner_of_full_hash(hash) {
        // The encoder wraps the latitude 90 into the cells at -90. It wraps the longitude 180 into
        // those at -180 too, but that is the same place.
        Some(corner) if corner.lat.0 <= SOUTH_END => CellPlace::NearBorder,
        Some(corner) => shape.place_around(&corner),
        None => CellPlace::NearBorder,
    }
}
