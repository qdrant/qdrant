//! Checking a shape against the geohash of a value instead of the value.
//!
//! The index lists its points by geohashes of the full length, each a cell of a few centimeters.
//! A value whose cell is well inside a shape is in the shape, wherever in the cell it is, and one
//! whose cell is far from it is not. Only the values next to the border have to be read.
//!
//! The same goes for the larger cells of many values, whose geohashes then don't have to be read.

use geo::{Distance as _, Haversine, Line, Point};
use itertools::Itertools as _;
use ordered_float::OrderedFloat;

use super::geo_cell::GeoArea;
use crate::index::field_index::geo_hash::{GeoHash, corner_of_full_hash};
use crate::types::{CheckGeoPoint, GeoBoundingBox, GeoPoint, GeoRadius, PolygonWrapper};

/// More than any two values of a cell are apart, in degrees: a cell spans 3.4e-7 of longitude and
/// 1.7e-7 of latitude.
const REACH_DEGREES: f64 = 1e-6;

/// The same in meters: a cell spans 4 cm at the equator, and less elsewhere.
const REACH_METERS: f64 = 1.0;

/// The ends of the map. The encoder wraps the latitude 90 into the cells at -90, and the longitude 180
/// into those at -180: the cells at the south and at the west end have values of the opposite end too.
const SOUTH_END: f64 = -90.0;
const NORTH_END: f64 = 90.0;
const WEST_END: f64 = -180.0;
const EAST_END: f64 = 180.0;

/// Within so many degrees of longitude to both sides, the farthest place of an area is a corner.
const FARTHEST_IS_CORNER_DEGREES: f64 = 90.0;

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

    /// Where everything in `area` is.
    fn place_of(&self, area: &GeoArea) -> CellPlace;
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

    fn place_of(&self, area: &GeoArea) -> CellPlace {
        let Self {
            top_left,
            bottom_right,
        } = self;
        let sides = |grown: f64| Sides {
            west: top_left.lon.0 - grown,
            east: bottom_right.lon.0 + grown,
            south: bottom_right.lat.0 - grown,
            north: top_left.lat.0 + grown,
            crosses_antimeridian: top_left.lon > bottom_right.lon,
        };
        place(
            sides(-REACH_DEGREES).hold_all_of(area),
            sides(REACH_DEGREES).hold_some_of(area),
        )
    }
}

/// The sides of a box.
struct Sides {
    west: f64,
    east: f64,
    south: f64,
    north: f64,
    crosses_antimeridian: bool,
}

impl Sides {
    fn hold_all_of(&self, area: &GeoArea) -> bool {
        let (east_of_west, west_of_east) = (self.west < area.west, area.east < self.east);
        let by_longitude = if self.crosses_antimeridian {
            east_of_west || west_of_east
        } else {
            east_of_west && west_of_east
        };
        by_longitude && self.south < area.south && area.north < self.north
    }

    fn hold_some_of(&self, area: &GeoArea) -> bool {
        let (east_of_west, west_of_east) = (self.west < area.east, area.west < self.east);
        let by_longitude = if self.crosses_antimeridian {
            east_of_west || west_of_east
        } else {
            east_of_west && west_of_east
        };
        by_longitude && self.south < area.north && area.south < self.north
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

    fn place_of(&self, area: &GeoArea) -> CellPlace {
        let Self { center, radius } = self;
        if area.east - area.west > 2.0 * FARTHEST_IS_CORNER_DEGREES {
            return CellPlace::NearBorder;
        }
        // The area is within a circle around its center. By longitude the distance from there only
        // grows. By latitude it falls and then grows, so a corner is the farthest.
        let middle = area.center();
        let to_corner = |lat: f64| {
            let corner = GeoPoint {
                lon: OrderedFloat(area.west),
                lat: OrderedFloat(lat),
            };
            meters_between(&middle, &corner)
        };
        let reach = to_corner(area.south).max(to_corner(area.north)) + REACH_METERS;
        let distance = meters_between(center, &middle);
        place(distance + reach < radius.0, distance - reach <= radius.0)
    }
}

/// As a circle measures it.
fn meters_between(a: &GeoPoint, b: &GeoPoint) -> f64 {
    Haversine.distance(Point::new(a.lon.0, a.lat.0), Point::new(b.lon.0, b.lat.0))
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

    fn place_of(&self, area: &GeoArea) -> CellPlace {
        let mut rings = std::iter::once(self.polygon.exterior()).chain(self.polygon.interiors());
        if rings.any(|ring| ring.lines().any(|edge| touches(&edge, area))) {
            CellPlace::NearBorder
        } else if self.check_point(&area.center()) {
            // No edge comes near, so all of the area is on the same side as its center
            CellPlace::Inside
        } else {
            CellPlace::Outside
        }
    }
}

/// Whether an `edge` may come to `area` as close as the reach of a cell, on the plane of degrees.
fn touches(edge: &Line, area: &GeoArea) -> bool {
    let (west, east) = (area.west - REACH_DEGREES, area.east + REACH_DEGREES);
    let (south, north) = (area.south - REACH_DEGREES, area.north + REACH_DEGREES);
    let Line { start, end } = edge;
    if start.x.max(end.x) < west
        || start.x.min(end.x) > east
        || start.y.max(end.y) < south
        || start.y.min(end.y) > north
    {
        return false;
    }
    // If all corners are on one side of the line, so is the area
    let (along_x, along_y) = (end.x - start.x, end.y - start.y);
    let side = |x: f64, y: f64| along_x * (y - start.y) - along_y * (x - start.x);
    let sides = [
        side(west, south),
        side(west, north),
        side(east, south),
        side(east, north),
    ];
    !(sides.iter().all(|&side| side > 0.0) || sides.iter().all(|&side| side < 0.0))
}

/// Where the values of the cell `hash` are, next to `shape`.
pub(super) fn place_of_cell(shape: &dyn CheckGeoCell, hash: GeoHash) -> CellPlace {
    if !hash.is_full() {
        return CellPlace::NearBorder;
    }
    let corner = corner_of_full_hash(hash.number());
    let GeoPoint { lon, lat } = corner;
    if lon.0 > WEST_END && lat.0 > SOUTH_END {
        return shape.place_around(&corner);
    }
    let opposite_lon = (lon.0 <= WEST_END).then_some(OrderedFloat(EAST_END));
    let opposite_lat = (lat.0 <= SOUTH_END).then_some(OrderedFloat(NORTH_END));
    let lons = [Some(lon), opposite_lon].into_iter().flatten();
    let lats = [Some(lat), opposite_lat].into_iter().flatten();
    common_place(
        lons.cartesian_product(lats)
            .map(|(lon, lat)| shape.place_around(&GeoPoint { lon, lat })),
    )
}

/// Where the values of the geohashes in `area` are, next to `shape`.
pub(super) fn place_of_area(shape: &dyn CheckGeoCell, area: &GeoArea) -> CellPlace {
    let GeoArea {
        west,
        east,
        south,
        north,
    } = *area;
    let lons = [
        Some((west, east)),
        (west <= WEST_END).then_some((EAST_END, EAST_END)),
    ];
    let lats = [
        Some((south, north)),
        (south <= SOUTH_END).then_some((NORTH_END, NORTH_END)),
    ];
    let (lons, lats) = (lons.into_iter().flatten(), lats.into_iter().flatten());
    common_place(
        lons.cartesian_product(lats)
            .map(|((west, east), (south, north))| {
                shape.place_of(&GeoArea {
                    west,
                    east,
                    south,
                    north,
                })
            }),
    )
}

/// The place of everything that is in one of `places`.
fn common_place(mut places: impl Iterator<Item = CellPlace>) -> CellPlace {
    match places.next() {
        Some(first) if places.all(|place| place == first) => first,
        Some(_) | None => CellPlace::NearBorder,
    }
}

#[cfg(test)]
mod tests {
    use rand::prelude::StdRng;
    use rand::{RngExt as _, SeedableRng as _};

    use super::*;
    use crate::types::test_utils::build_polygon;

    /// All of an area is where the shape says it is.
    #[test]
    fn places_of_areas_hold_for_their_points() {
        let mut rng = StdRng::seed_from_u64(42);
        let mut places = [0; 3];
        for _ in 0..40_000 {
            let (west, south) = (
                rng.random_range(-180.0..180.0),
                rng.random_range(-90.0..90.0),
            );
            let size: f64 = rng.random_range(0.0f64..1.0).powi(4);
            let (east, north): (f64, f64) = (west + 360.0 * size, south + 180.0 * size);
            let area = GeoArea {
                west,
                east: east.min(EAST_END),
                south,
                north: north.min(NORTH_END),
            };
            let mut near = |reach: f64| {
                GeoPoint::new_unchecked(
                    (west + rng.random_range(-reach..reach)).clamp(WEST_END, EAST_END),
                    (south + rng.random_range(-reach..reach)).clamp(SOUTH_END, NORTH_END),
                )
            };
            let corners = [near(150.0), near(60.0), near(150.0)];
            let shape: Box<dyn CheckGeoCell> = match places.iter().sum::<usize>() % 3 {
                0 => Box::new(GeoBoundingBox {
                    top_left: GeoPoint {
                        lon: corners[0].lon,
                        lat: corners[0].lat.max(corners[1].lat),
                    },
                    bottom_right: GeoPoint {
                        lon: corners[1].lon,
                        lat: corners[0].lat.min(corners[1].lat),
                    },
                }),
                1 => Box::new(GeoRadius {
                    center: corners[0],
                    radius: OrderedFloat(rng.random_range(0.0..20_000_000.0)),
                }),
                _ => {
                    let ring = corners.iter().chain(&corners[..1]);
                    let ring = ring.map(|corner| (corner.lon.0, corner.lat.0)).collect();
                    Box::new(build_polygon(ring).convert())
                }
            };
            let place = place_of_area(shape.as_ref(), &area);
            let expected = match place {
                CellPlace::Inside => true,
                CellPlace::Outside => false,
                CellPlace::NearBorder => {
                    places[0] += 1;
                    continue;
                }
            };
            places[1 + usize::from(expected)] += 1;
            for step in 0..60 {
                // Corners, sides, and points within
                let mut share = || match (step < 20, rng.random_range(0..3)) {
                    (true, 0) => 0.0,
                    (true, 1) => 1.0,
                    (true, _) | (false, _) => rng.random_range(0.0..1.0),
                };
                let point = GeoPoint::new_unchecked(
                    area.west + (area.east - area.west) * share(),
                    area.south + (area.north - area.south) * share(),
                );
                assert_eq!(shape.check_point(&point), expected, "{point:?} of {area:?}",);
            }
        }
        assert!(places.iter().all(|&count| count > 1_000), "{places:?}");
    }
}
