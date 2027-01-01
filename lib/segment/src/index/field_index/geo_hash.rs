use std::fmt::Display;
use std::ops::{Index, Range};

use ecow::EcoString;
use geo::{Coord, Distance, Haversine, Intersects, LineString, Point, Polygon};
use geohash::{Direction, GeohashError, decode, decode_bbox, encode};
use itertools::Itertools;
use ordered_float::OrderedFloat;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::types::{GeoBoundingBox, GeoPoint, GeoPolygon, GeoRadius};

/// Packed representation of a geohash string.
///
/// Geohash string is a base32 encoded string.
/// It means that each character can be represented with 5 bits.
/// Also, the length of the string is encoded as 4 bits (because max size is `GeoHash::MAX_LEN` = 12).
/// So, the packed representation is 64 bits long: 5bits * 12chars + 4bits = 64 bits.
///
/// Characters are stored in reverse order to keep lexicographical order.
/// Length is stored in the last 4 bits.
/// Unused bits are set to 0.
///
/// Example for `dr5ruj447`:
///
/// ```text
/// Bit no.     63                                                                    4  3  0
///             |                                                                     |  |  |
/// Bit value   01100 10111 00101 10111 11010 10001 00100 00100 00111 00000 00000 00000  1001
/// Decoded     'd'   'r'   '5'   'r'   'u'   'j'   '4'   '4'   '7'                      9
/// Meaning     s[0]  s[1]  s[2]  s[3]  s[4]  s[5]  s[6]  s[7]  s[8]  s[9]  s[10] s[11]  length
/// ```
#[derive(Default, Clone, Copy, Debug, PartialEq, Hash, Ord, PartialOrd, Eq)]
pub struct GeoHash(u64);

/// Variation of [`GeoHash`] to serialize/deserialize without validation.
///
/// Unlike [`GeoHash`], it might contain invalid bit patterns, e.g. `length > GeoHash::MAX_LEN`,
/// or non-zeroed unused bits in characters.
#[derive(Copy, Clone, Debug, bytemuck::Pod, bytemuck::Zeroable)]
#[repr(C)]
pub struct GeoHashRaw(pub u64);

impl GeoHashRaw {
    /// No-op, unless the raw value contains invalid bits.
    pub fn normalize(self) -> GeoHash {
        GeoHash::new_from_parts(self.0, self.0 & GeoHash::LEN_MASK)
    }
}

impl From<GeoHash> for GeoHashRaw {
    fn from(hash: GeoHash) -> GeoHashRaw {
        GeoHashRaw(hash.0)
    }
}

const LON_RANGE: Range<f64> = -180.0..180.0;
const LAT_RANGE: Range<f64> = -90.0..90.0;
const COORD_EPS: f64 = 1e-12;

impl Index<usize> for GeoHash {
    type Output = u8;

    fn index(&self, i: usize) -> &Self::Output {
        assert!(i < self.len());
        let index = (self.0 >> Self::shift_value(i)) & ((1 << GeoHash::CHAR_BITS) - 1);
        &GeoHash::BASE32[index as usize]
    }
}

impl TryFrom<EcoString> for GeoHash {
    type Error = GeohashError;

    fn try_from(hash: EcoString) -> Result<Self, Self::Error> {
        Self::new(hash.as_bytes())
    }
}

impl TryFrom<String> for GeoHash {
    type Error = GeohashError;

    fn try_from(hash: String) -> Result<Self, Self::Error> {
        Self::new(hash.as_bytes())
    }
}

impl From<GeoHash> for EcoString {
    fn from(hash: GeoHash) -> Self {
        hash.iter().map(char::from).collect()
    }
}

impl Display for GeoHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        EcoString::from(*self).fmt(f)
    }
}

pub struct GeoHashIterator(u64);

impl Iterator for GeoHashIterator {
    type Item = u8;

    fn next(&mut self) -> Option<Self::Item> {
        let len = self.0 & GeoHash::LEN_MASK;
        if len > 0 {
            // take first character from the packed value
            let char_index = self.0 >> (GeoHash::BITS - GeoHash::CHAR_BITS);

            // shift packed value to the left to get the next character
            self.0 = (self.0 << GeoHash::CHAR_BITS) | (len - 1);

            // get character from the base32 alphabet
            Some(GeoHash::BASE32[char_index as usize])
        } else {
            None
        }
    }
}

impl GeoHash {
    const BITS: u32 = u64::BITS;

    /// Max length of geo-hash used for indexing. size=12 is about 6cm2
    const MAX_LEN: usize = 12;

    /// Four least significant bits are length.
    /// The negation of this mask is the packed characters mask.
    const LEN_MASK: u64 = 0b1111;

    const LEN_BITS: u32 = 4;

    const CHAR_BITS: u32 = 5;

    /// The alphabet for the base32 encoding used in geohashing.
    const BASE32: [u8; 32] = *b"0123456789bcdefghjkmnpqrstuvwxyz";

    fn new<H>(s: H) -> Result<Self, GeohashError>
    where
        H: AsRef<[u8]>,
    {
        let s = s.as_ref();
        if s.len() > GeoHash::MAX_LEN {
            return Err(GeohashError::InvalidLength(s.len()));
        }
        let mut packed: u64 = 0;
        for (i, c) in s.iter().enumerate() {
            let index = GeoHash::BASE32.iter().position(|x| x == c).unwrap() as u64;
            packed |= index << Self::shift_value(i);
        }
        packed |= s.len() as u64;
        Ok(Self(packed))
    }

    fn new_from_parts(characters: u64, len: u64) -> GeoHash {
        let len = len.min(GeoHash::MAX_LEN as u64);
        let characters_mask = !GeoHash::LEN_MASK
            << (GeoHash::BITS - GeoHash::LEN_BITS - GeoHash::CHAR_BITS * len as u32);
        GeoHash((characters & characters_mask) | len)
    }

    pub fn iter(&self) -> GeoHashIterator {
        GeoHashIterator(self.0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        (self.0 & GeoHash::LEN_MASK) as usize
    }

    pub fn truncate(&self, new_len: usize) -> Self {
        assert!(new_len <= self.len());
        GeoHash::new_from_parts(self.0, new_len as u64)
    }

    pub fn starts_with(&self, other: GeoHash) -> bool {
        if self.len() < other.len() {
            // other is longer than self
            return false;
        }
        if other.is_empty() {
            // empty string is a prefix of any string
            return true;
        }

        let self_shifted = self.0 >> Self::shift_value(other.len() - 1);
        let other_shifted = other.0 >> Self::shift_value(other.len() - 1);
        self_shifted == other_shifted
    }

    // Returns the shift value. If we apply this shift to the packed value, we get the value of the `i`-th character.
    fn shift_value(i: usize) -> u32 {
        assert!(i < GeoHash::MAX_LEN);
        GeoHash::LEN_BITS + GeoHash::CHAR_BITS * (GeoHash::MAX_LEN as u32 - 1 - i as u32)
    }
}

impl From<GeoPoint> for Coord<f64> {
    fn from(point: GeoPoint) -> Self {
        Self {
            x: point.lon.0,
            y: point.lat.0,
        }
    }
}

pub fn common_hash_prefix(geo_hashes: &[GeoHash]) -> Option<GeoHash> {
    if geo_hashes.is_empty() {
        return None;
    }
    let first = &geo_hashes[0];
    let mut prefix: usize = first.len();
    for geo_hash in geo_hashes.iter().skip(1) {
        for i in 0..prefix {
            if first[i] != geo_hash[i] {
                prefix = i;
                break;
            }
        }
    }
    Some(first.truncate(prefix))
}

/// Fix longitude for spherical overflow
/// lon: 181.0 -> -179.0
fn sphere_lon(lon: f64) -> f64 {
    let mut res_lon = lon;
    if res_lon > LON_RANGE.end {
        res_lon = LON_RANGE.start + res_lon - LON_RANGE.end;
    }
    if res_lon < LON_RANGE.start {
        res_lon = LON_RANGE.end + res_lon - LON_RANGE.start;
    }
    res_lon
}

/// Fix latitude for spherical overflow
fn sphere_lat(lat: f64) -> f64 {
    let mut res_lat = lat;
    if res_lat > LAT_RANGE.end {
        res_lat = LAT_RANGE.end - COORD_EPS;
    }
    if res_lat < LAT_RANGE.start {
        res_lat = LAT_RANGE.start + COORD_EPS;
    }
    res_lat
}

/// Get neighbour geohash even from the other side of coordinates
fn sphere_neighbor(hash: GeoHash, direction: Direction) -> Result<GeoHash, GeohashError> {
    let hash_str = EcoString::from(hash);
    let (coord, lon_err, lat_err) = decode(hash_str.as_str())?;
    let (dlat, dlng) = direction.to_tuple();
    let lon = sphere_lon(coord.x + 2f64 * lon_err.abs() * dlng);
    let lat = sphere_lat(coord.y + 2f64 * lat_err.abs() * dlat);

    let neighbor_coord = Coord { x: lon, y: lat };
    let encoded_string = encode(neighbor_coord, hash_str.len())?;
    GeoHash::try_from(encoded_string)
}

pub fn encode_max_precision(lon: f64, lat: f64) -> Result<GeoHash, GeohashError> {
    // The geohash encoder folds longitude 180 into the cells at -180 and latitude 90
    // into the cells at -90. Query covers already step inside those edges. Indexed
    // points have to use the same cells, or a point at the north pole is stored in a
    // south-pole cell and a radius query centered on it misses the point.
    // Values just below the upper bounds can also round to 2.0 in the encoder.
    let lon = if reaches_upper_boundary(lon, true) {
        LON_RANGE.end - COORD_EPS
    } else {
        lon
    };
    let lat = if reaches_upper_boundary(lat, false) {
        LAT_RANGE.end - COORD_EPS
    } else {
        lat
    };
    let encoded_string = encode((lon, lat).into(), GeoHash::MAX_LEN)?;
    GeoHash::try_from(encoded_string)
}

fn reaches_upper_boundary(value: f64, longitude: bool) -> bool {
    if longitude {
        value <= LON_RANGE.end && value * 0.002777777777777778 + 1.5 == 2.0
    } else {
        value <= LAT_RANGE.end && value * 0.005555555555555556 + 1.5 == 2.0
    }
}

/// Encode using the legacy geohash behavior (without clamping upper boundaries).
pub(crate) fn encode_legacy_max_precision(lon: f64, lat: f64) -> Result<GeoHash, GeohashError> {
    let encoded_string = encode((lon, lat).into(), GeoHash::MAX_LEN)?;
    GeoHash::try_from(encoded_string)
}

/// Whether older geo indexes stored this point in a different cell.
pub(crate) fn has_remapped_geo_boundary(point: &GeoPoint) -> bool {
    reaches_upper_boundary(point.lon.0, true) || reaches_upper_boundary(point.lat.0, false)
}

/// Legacy cells at the south pole or the western antimeridian may contain
/// points that older versions folded from the opposite upper boundary.
#[cfg(test)]
fn may_contain_legacy_boundary(hash: GeoHash) -> bool {
    let mut south = true;
    let mut west = true;
    for bit in 0..hash.len() * 5 {
        if (hash.0 >> (63 - bit)) & 1 != 0 {
            if bit % 2 == 0 {
                west = false;
            } else {
                south = false;
            }
        }
    }
    south || west
}

/// Generate all geohash prefixes of the given length along the south pole or
/// western antimeridian (cells where older versions folded upper-boundary points).
pub(crate) fn legacy_boundary_prefixes(len: usize) -> Vec<GeoHash> {
    let total_bits = len * GeoHash::CHAR_BITS as usize;
    let even_bits = total_bits.div_ceil(2);
    let odd_bits = total_bits / 2;

    let mut prefixes = Vec::with_capacity((1 << even_bits) + (1 << odd_bits) - 1);

    // South edge: all odd (latitude) bits are 0; vary all even (longitude) bits.
    for lon_pattern in 0u64..(1u64 << even_bits) {
        let mut chars = 0u64;
        for i in 0..even_bits {
            if (lon_pattern >> i) & 1 != 0 {
                chars |= 1u64 << (63 - 2 * i);
            }
        }
        prefixes.push(GeoHash::new_from_parts(chars, len as u64));
    }

    // West edge: all even (longitude) bits are 0; vary odd (latitude) bits (skip 0, already added).
    for lat_pattern in 1u64..(1u64 << odd_bits) {
        let mut chars = 0u64;
        for i in 0..odd_bits {
            if (lat_pattern >> i) & 1 != 0 {
                chars |= 1u64 << (63 - (2 * i + 1));
            }
        }
        prefixes.push(GeoHash::new_from_parts(chars, len as u64));
    }

    prefixes.sort_unstable();
    prefixes
}

pub fn geo_hash_to_box(geo_hash: GeoHash) -> GeoBoundingBox {
    let rectangle = decode_bbox(EcoString::from(geo_hash).as_str()).unwrap();
    let top_left = GeoPoint {
        lon: OrderedFloat(rectangle.min().x),
        lat: OrderedFloat(rectangle.max().y),
    };
    let bottom_right = GeoPoint {
        lon: OrderedFloat(rectangle.max().x),
        lat: OrderedFloat(rectangle.min().y),
    };

    GeoBoundingBox {
        top_left,
        bottom_right,
    }
}

#[derive(Debug)]
struct GeohashBoundingBox {
    north_west: GeoHash,
    south_west: GeoHash,
    #[cfg_attr(not(test), expect(dead_code))]
    south_east: GeoHash, // field is not involved in the calculations, but is kept for symmetry
    north_east: GeoHash,
    /// West edge is east of the east edge: the box wraps around the antimeridian.
    crosses_antimeridian: bool,
}

impl GeohashBoundingBox {
    /// Calculate geo-hashes covering the rectangular region with given precision
    ///
    /// # Arguments
    ///
    /// * `precision` - precision of cover
    /// * `max_regions` - stop early if maximal amount of regions exceeded
    ///
    /// # Result
    ///
    /// * None - if there are more regions than a limit
    /// * Some(list of geo-hashes covering the region
    ///
    fn geohash_regions(&self, precision: usize, max_regions: usize) -> Option<Vec<GeoHash>> {
        let mut seen: Vec<GeoHash> = Vec::new();

        let mut from_row: GeoHash = self.north_west.truncate(precision);
        let mut to_row: GeoHash = self.north_east.truncate(precision);

        // Both edges of a wrapping box in one cell: each row spans the whole globe.
        if self.crosses_antimeridian && precision > 0 && from_row == to_row {
            return None;
        }

        let to_column = self.south_west.truncate(precision);

        loop {
            let mut current = from_row;
            loop {
                seen.push(current);

                if seen.len() > max_regions {
                    return None;
                }

                if current == to_row {
                    break;
                }
                current = sphere_neighbor(current, Direction::E).unwrap();
            }
            if from_row == to_column {
                break;
            }

            from_row = sphere_neighbor(from_row, Direction::S).unwrap();
            to_row = sphere_neighbor(to_row, Direction::S).unwrap();
        }

        Some(seen)
    }
}

impl TryFrom<GeoBoundingBox> for GeohashBoundingBox {
    type Error = OperationError;

    fn try_from(bounding_box: GeoBoundingBox) -> OperationResult<Self> {
        let GeoPoint {
            lat: OrderedFloat(max_lat),
            lon: OrderedFloat(min_lon),
        } = bounding_box.top_left;
        let GeoPoint {
            lat: OrderedFloat(min_lat),
            lon: OrderedFloat(max_lon),
        } = bounding_box.bottom_right;

        // The encoder wraps longitude 180 into the cells at -180 and latitude 90 into the cells
        // at -90, which cuts the cover short. Points on these edges don't match anyway.
        let inside = |value: f64, end: f64| if value == end { end - COORD_EPS } else { value };

        // Coordinates are user input (query filters), so don't include them in the error:
        // the error is returned to the client and may end up in logs.
        let encode = |lon, lat| {
            let (lon, lat) = (inside(lon, LON_RANGE.end), inside(lat, LAT_RANGE.end));
            encode_max_precision(lon, lat).map_err(|_| {
                OperationError::validation_error(
                    "Geo coordinates of the condition are out of range",
                )
            })
        };

        Ok(Self {
            north_west: encode(min_lon, max_lat)?,
            south_west: encode(min_lon, min_lat)?,
            south_east: encode(max_lon, min_lat)?,
            north_east: encode(max_lon, max_lat)?,
            crosses_antimeridian: min_lon > max_lon,
        })
    }
}

/// Check if geohash tile intersects the circle
fn check_circle_intersection(geohash: &str, circle: &GeoRadius) -> bool {
    let precision = geohash.len();
    if precision == 0 {
        return true;
    }
    let rect = decode_bbox(geohash).unwrap();
    let Coord {
        x: min_lon,
        y: min_lat,
    } = rect.min();
    let Coord {
        x: max_lon,
        y: max_lat,
    } = rect.max();

    let bbox_center = Point::new((min_lon + max_lon) / 2f64, (min_lat + max_lat) / 2f64);
    // On a sphere the corners of a cell are not equally far from its center: the ones closer to
    // the equator are farther. Take the farthest one, so that every point of the cell is within
    // this distance of the center. Cells are at most 45 degrees wide, so no point inside a cell
    // is farther from the center than its farthest corner.
    let cell_radius = [
        (min_lon, min_lat),
        (min_lon, max_lat),
        (max_lon, min_lat),
        (max_lon, max_lat),
    ]
    .into_iter()
    .map(|(lon, lat)| Haversine.distance(bbox_center, Point::new(lon, lat)))
    .fold(0.0, f64::max);

    cell_radius + circle.radius.0
        > Haversine.distance(
            bbox_center,
            Point::new(circle.center.lon.0, circle.center.lat.0),
        )
}

/// Check if geohash tile intersects the polygon
fn check_polygon_intersection(geohash: &str, polygon: &Polygon) -> bool {
    let precision = geohash.len();
    if precision == 0 {
        return true;
    }
    let rect = decode_bbox(geohash).unwrap();

    rect.intersects(polygon)
}

fn create_hashes(
    mapping_fn: impl Fn(usize) -> Option<Vec<GeoHash>>,
) -> OperationResult<Vec<GeoHash>> {
    (0..=GeoHash::MAX_LEN)
        .map(mapping_fn)
        .take_while(|hashes| hashes.is_some())
        .last()
        .ok_or_else(|| OperationError::service_error("no hash coverage for any precision"))?
        .ok_or_else(|| OperationError::service_error("geo-hash coverage is empty"))
}

/// Return as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain the whole circle.
pub fn circle_hashes(circle: &GeoRadius, max_regions: usize) -> OperationResult<Vec<GeoHash>> {
    if max_regions == 0 {
        return Err(OperationError::service_error(
            "max_regions cannot be equal to zero",
        ));
    }

    let geo_bounding_box = minimum_bounding_rectangle_for_circle(circle);
    if geo_bounding_box.top_left.lat.is_nan()
        || geo_bounding_box.top_left.lon.is_nan()
        || geo_bounding_box.bottom_right.lat.is_nan()
        || geo_bounding_box.bottom_right.lon.is_nan()
    {
        return Err(OperationError::service_error("Invalid circle"));
    }
    let full_geohash_bounding_box = GeohashBoundingBox::try_from(geo_bounding_box)?;

    let mapping_fn = |precision| {
        full_geohash_bounding_box
            .geohash_regions(precision, max_regions)
            .map(|hashes| {
                hashes
                    .into_iter()
                    .filter(|hash| {
                        check_circle_intersection(EcoString::from(*hash).as_str(), circle)
                    })
                    .collect_vec()
            })
    };
    create_hashes(mapping_fn)
}

/// Return as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain the whole rectangle.
pub fn rectangle_hashes(
    rectangle: &GeoBoundingBox,
    max_regions: usize,
) -> OperationResult<Vec<GeoHash>> {
    if max_regions == 0 {
        return Err(OperationError::service_error(
            "max_regions cannot be equal to zero",
        ));
    }
    let full_geohash_bounding_box = GeohashBoundingBox::try_from(*rectangle)?;

    let mapping_fn = |precision| full_geohash_bounding_box.geohash_regions(precision, max_regions);
    create_hashes(mapping_fn)
}

/// Return as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain a boundary defined by closed LineString.
fn boundary_hashes(boundary: &LineString, max_regions: usize) -> OperationResult<Vec<GeoHash>> {
    let geo_bounding_box = minimum_bounding_rectangle_for_boundary(boundary);
    let full_geohash_bounding_box = GeohashBoundingBox::try_from(geo_bounding_box)?;
    let polygon = Polygon::new(boundary.clone(), vec![]);

    let mapping_fn = |precision| {
        full_geohash_bounding_box
            .geohash_regions(precision, max_regions)
            .map(|hashes| {
                hashes
                    .into_iter()
                    .filter(|hash| {
                        check_polygon_intersection(EcoString::from(*hash).as_str(), &polygon)
                    })
                    .collect_vec()
            })
    };
    create_hashes(mapping_fn)
}

/// A function used for cardinality estimation.
///
/// The first return value is as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain the polygon's exterior.
/// The second return value is all as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain each polygon's interior.
pub fn polygon_hashes_estimation(
    polygon: &GeoPolygon,
    max_regions: usize,
) -> OperationResult<(Vec<GeoHash>, Vec<Vec<GeoHash>>)> {
    assert_ne!(max_regions, 0, "max_regions cannot be equal to zero");
    let polygon_wrapper = polygon.convert().polygon;
    let exterior_hashes = boundary_hashes(polygon_wrapper.exterior(), max_regions)?;
    let interiors_hashes = polygon_wrapper
        .interiors()
        .iter()
        .map(|interior| boundary_hashes(interior, max_regions))
        .try_collect()?;

    Ok((exterior_hashes, interiors_hashes))
}

/// Return as-high-as-possible with maximum of `max_regions`
/// number of geo-hash guaranteed to contain the whole polygon.
pub fn polygon_hashes(polygon: &GeoPolygon, max_regions: usize) -> OperationResult<Vec<GeoHash>> {
    if max_regions == 0 {
        return Err(OperationError::service_error(
            "max_regions cannot be equal to zero",
        ));
    }
    let polygon_wrapper = polygon.convert().polygon;
    let geo_bounding_box = minimum_bounding_rectangle_for_boundary(polygon_wrapper.exterior());
    let full_geohash_bounding_box = GeohashBoundingBox::try_from(geo_bounding_box)?;

    let mapping_fn = |precision| {
        full_geohash_bounding_box
            .geohash_regions(precision, max_regions)
            .map(|hashes| {
                hashes
                    .into_iter()
                    .filter(|hash| {
                        check_polygon_intersection(
                            EcoString::from(*hash).as_str(),
                            &polygon_wrapper,
                        )
                    })
                    .collect_vec()
            })
    };
    create_hashes(mapping_fn)
}

/// A globally-average value is usually considered to be 6,371 kilometres (3,959 mi) with a 0.3% variability (±10 km).
/// <https://en.wikipedia.org/wiki/Earth_radius>.
const EARTH_RADIUS_METERS: f64 = 6371.0 * 1000.;

/// Returns the GeoBoundingBox that defines the MBR
/// <http://janmatuschek.de/LatitudeLongitudeBoundingCoordinates#Longitude>
fn minimum_bounding_rectangle_for_circle(circle: &GeoRadius) -> GeoBoundingBox {
    // circle.radius is in meter
    let angular_radius: f64 = circle.radius.0 / EARTH_RADIUS_METERS;

    let angular_lat = circle.center.lat.to_radians();
    let mut min_lat = (angular_lat - angular_radius).to_degrees();
    let mut max_lat = (angular_lat + angular_radius).to_degrees();

    let (min_lon, max_lon) = if LAT_RANGE.start < min_lat && max_lat < LAT_RANGE.end {
        // Poles are not within the query, default scenario
        let angular_lon = circle.center.lon.to_radians();
        let delta_lon = (angular_radius.sin() / angular_lat.cos()).asin();

        let min_lon = (angular_lon - delta_lon).to_degrees();
        let max_lon = (angular_lon + delta_lon).to_degrees();

        (min_lon, max_lon)
    } else {
        // poles are within circle - use whole cup
        if LAT_RANGE.start > min_lat {
            min_lat = LAT_RANGE.start + COORD_EPS;
        }
        if max_lat > LAT_RANGE.end {
            max_lat = LAT_RANGE.end - COORD_EPS;
        }

        (LON_RANGE.start + COORD_EPS, LON_RANGE.end - COORD_EPS)
    };

    let top_left = GeoPoint {
        lat: OrderedFloat(max_lat),
        lon: OrderedFloat(sphere_lon(min_lon)),
    };
    let bottom_right = GeoPoint {
        lat: OrderedFloat(min_lat),
        lon: OrderedFloat(sphere_lon(max_lon)),
    };

    GeoBoundingBox {
        top_left,
        bottom_right,
    }
}

fn minimum_bounding_rectangle_for_boundary(boundary: &LineString) -> GeoBoundingBox {
    let mut min_lon = f64::MAX;
    let mut max_lon = f64::MIN;
    let mut min_lat = f64::MAX;
    let mut max_lat = f64::MIN;

    for point in boundary.coords() {
        if point.x < min_lon {
            min_lon = point.x;
        }
        if point.x > max_lon {
            max_lon = point.x;
        }
        if point.y < min_lat {
            min_lat = point.y;
        }
        if point.y > max_lat {
            max_lat = point.y;
        }
    }

    let top_left = GeoPoint {
        lon: OrderedFloat(min_lon),
        lat: OrderedFloat(max_lat),
    };
    let bottom_right = GeoPoint {
        lon: OrderedFloat(max_lon),
        lat: OrderedFloat(min_lat),
    };

    GeoBoundingBox {
        top_left,
        bottom_right,
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::types::CheckGeoPoint;
    use crate::types::test_utils::{build_polygon, build_polygon_with_interiors};

    const BERLIN: GeoPoint = GeoPoint {
        lat: OrderedFloat(52.52437),
        lon: OrderedFloat(13.41053),
    };

    const NYC: GeoPoint = GeoPoint {
        lat: OrderedFloat(40.75798),
        lon: OrderedFloat(-73.991516),
    };

    #[test]
    fn geohash_ordering() {
        let mut v: Vec<&[u8]> = vec![
            b"dr5ru",
            b"uft56",
            b"hhbcd",
            b"uft560000000",
            b"h",
            b"hbcd",
            b"887hh1234567",
            b"",
            b"hwx98",
            b"hbc",
            b"dr5rukz",
        ];
        let mut hashes = v.iter().map(|s| GeoHash::new(s).unwrap()).collect_vec();
        hashes.sort_unstable();
        v.sort_unstable();
        for (a, b) in hashes.iter().zip(v) {
            assert_eq!(a.to_string().as_bytes(), b);
        }

        // special case for hash which ends with 0
        // "uft56" and "uft560000000" have the same encoded chars, but different length
        assert_eq!(
            GeoHash::new(b"uft5600")
                .unwrap()
                .cmp(&GeoHash::new(b"uft560000000").unwrap()),
            "uft5600".cmp("uft560000000"),
        );
        assert_eq!(
            GeoHash::new(b"")
                .unwrap()
                .cmp(&GeoHash::new(b"000000000000").unwrap()),
            "".cmp("000000000000"),
        );
    }

    #[test]
    fn geohash_starts_with() {
        let samples: [&[u8]; 6] = [
            b"",
            b"uft5601",
            b"uft560100000",
            b"uft56010000r",
            b"uft5602",
            b"uft560200000",
        ];
        for a in &samples {
            let a_hash = GeoHash::new(a).unwrap();
            for b in &samples {
                let b_hash = GeoHash::new(b).unwrap();
                if a.starts_with(b) {
                    assert!(
                        a_hash.starts_with(b_hash),
                        "{a:?} expected to start with {b:?}",
                    );
                } else {
                    assert!(
                        !a_hash.starts_with(b_hash),
                        "{a:?} expected to not start with {b:?}",
                    );
                }
            }
        }
    }

    #[test]
    #[expect(clippy::unusual_byte_groupings)]
    fn geohash_normalize() {
        let valid_samples: [&[u8]; _] = [
            b"dr5ru",
            b"uft56",
            b"hhbcd",
            b"uft560000000",
            b"h",
            b"hbcd",
            b"887hh1234567",
            b"",
            b"hwx98",
            b"hbc",
            b"dr5rukz",
        ];
        // Normalization should not change valid hashes
        for s in valid_samples {
            let hash = GeoHash::new(s).unwrap();
            assert_eq!(hash, GeoHashRaw::from(hash).normalize());
        }

        let raw = 0b_00001_00010_00011_00100_00101_00110_00111_01000_01001_01010_01100_01101__0011;
        let fxd = 0b_00001_00010_00011_00000_00000_00000_00000_00000_00000_00000_00000_00000__0011;
        // Zero-fill unused chars:     ^^^^^ ^^^^^ ^^^^^^^^^^^ ^^^^^ ^^^^^ ^^^^^ ^^^^^ ^^^^^
        assert_eq!(GeoHashRaw(raw).normalize().0, fxd);

        let raw = 0b_00001_00010_00011_00100_00101_00110_00111_01000_01001_01010_01100_01101__1111;
        let fxd = 0b_00001_00010_00011_00100_00101_00110_00111_01000_01001_01010_01100_01101__1100;
        // Truncate length:                                                                   ^^^^
        assert_eq!(GeoHashRaw(raw).normalize().0, fxd);
    }

    #[test]
    fn geohash_encode_longitude_first() {
        let center_hash = GeoHash::new(encode(Coord::from(NYC), GeoHash::MAX_LEN).unwrap());
        assert_eq!(center_hash.ok(), GeoHash::new(b"dr5ru7c02wnv").ok());
        let center_hash = GeoHash::new(encode(Coord::from(NYC), 6).unwrap());
        assert_eq!(center_hash.ok(), GeoHash::new(b"dr5ru7").ok());
        let center_hash = GeoHash::new(encode(Coord::from(BERLIN), GeoHash::MAX_LEN).unwrap());
        assert_eq!(center_hash.ok(), GeoHash::new(b"u33dc1v0xupz").ok());
        let center_hash = GeoHash::new(encode(Coord::from(BERLIN), 6).unwrap());
        assert_eq!(center_hash.ok(), GeoHash::new(b"u33dc1").ok());
    }

    #[test]
    fn rectangle_geo_hash_nyc() {
        // data from https://www.titanwolf.org/Network/q/a98ba365-14c5-48f4-8839-86a0962e0ab9/y
        let near_nyc_circle = GeoRadius {
            center: NYC,
            radius: OrderedFloat(800.0),
        };

        let bounding_box = minimum_bounding_rectangle_for_circle(&near_nyc_circle);
        let rectangle = GeohashBoundingBox::try_from(bounding_box).unwrap();
        assert_eq!(rectangle.north_west, GeoHash::new(b"dr5ruj4477kd").unwrap());
        assert_eq!(rectangle.south_west, GeoHash::new(b"dr5ru46ne2ux").unwrap());
        assert_eq!(rectangle.south_east, GeoHash::new(b"dr5ru6ryw0cp").unwrap());
        assert_eq!(rectangle.north_east, GeoHash::new(b"dr5rumpfq534").unwrap());
    }

    #[test]
    fn top_level_rectangle_geo_area() {
        let rect = GeohashBoundingBox {
            north_west: GeoHash::new(b"u").unwrap(),
            south_west: GeoHash::new(b"s").unwrap(),
            south_east: GeoHash::new(b"t").unwrap(),
            north_east: GeoHash::new(b"v").unwrap(),
            crosses_antimeridian: false,
        };
        let mut geo_area = rect.geohash_regions(1, 100).unwrap();
        let mut expected = vec![
            GeoHash::new(b"u").unwrap(),
            GeoHash::new(b"s").unwrap(),
            GeoHash::new(b"v").unwrap(),
            GeoHash::new(b"t").unwrap(),
        ];

        geo_area.sort_unstable();
        expected.sort_unstable();
        assert_eq!(geo_area, expected);
    }

    #[test]
    fn nyc_rectangle_geo_area_high_precision() {
        let rect = GeohashBoundingBox {
            north_west: GeoHash::new(b"dr5ruj4477kd").unwrap(),
            south_west: GeoHash::new(b"dr5ru46ne2ux").unwrap(),
            south_east: GeoHash::new(b"dr5ru6ryw0cp").unwrap(),
            north_east: GeoHash::new(b"dr5rumpfq534").unwrap(),
            crosses_antimeridian: false,
        };

        // calling `rect.geohash_regions()` is too expensive
        assert!(rect.geohash_regions(12, 100).is_none());
    }

    #[test]
    fn nyc_rectangle_geo_area_medium_precision() {
        let rect = GeohashBoundingBox {
            north_west: GeoHash::new(b"dr5ruj4").unwrap(),
            south_west: GeoHash::new(b"dr5ru46").unwrap(),
            south_east: GeoHash::new(b"dr5ru6r").unwrap(),
            north_east: GeoHash::new(b"dr5rump").unwrap(),
            crosses_antimeridian: false,
        };

        let geo_area = rect.geohash_regions(7, 1000).unwrap();
        assert_eq!(14 * 12, geo_area.len());
    }

    #[test]
    fn nyc_rectangle_geo_area_low_precision() {
        let rect = GeohashBoundingBox {
            north_west: GeoHash::new(b"dr5ruj").unwrap(),
            south_west: GeoHash::new(b"dr5ru4").unwrap(),
            south_east: GeoHash::new(b"dr5ru6").unwrap(),
            north_east: GeoHash::new(b"dr5rum").unwrap(),
            crosses_antimeridian: false,
        };

        let mut geo_area = rect.geohash_regions(6, 100).unwrap();
        let mut expected = vec![
            GeoHash::new(b"dr5ru4").unwrap(),
            GeoHash::new(b"dr5ru5").unwrap(),
            GeoHash::new(b"dr5ru6").unwrap(),
            GeoHash::new(b"dr5ru7").unwrap(),
            GeoHash::new(b"dr5ruh").unwrap(),
            GeoHash::new(b"dr5ruj").unwrap(),
            GeoHash::new(b"dr5rum").unwrap(),
            GeoHash::new(b"dr5ruk").unwrap(),
        ];

        expected.sort_unstable();
        geo_area.sort_unstable();
        assert_eq!(geo_area, expected);
    }

    #[test]
    fn rectangle_hashes_nyc() {
        // conversion to lon/lat http://geohash.co/
        // "dr5ruj4477kd"
        let top_left = GeoPoint {
            lon: OrderedFloat(-74.00101399),
            lat: OrderedFloat(40.76517460),
        };

        // "dr5ru6ryw0cp"
        let bottom_right = GeoPoint {
            lon: OrderedFloat(-73.98201792),
            lat: OrderedFloat(40.75078539),
        };

        let near_nyc_rectangle = GeoBoundingBox {
            top_left,
            bottom_right,
        };

        let nyc_hashes_result = rectangle_hashes(&near_nyc_rectangle, 200);
        let nyc_hashes = nyc_hashes_result.unwrap();
        assert_eq!(nyc_hashes.len(), 168);
        assert!(nyc_hashes.iter().all(|h| h.len() == 7)); // geohash precision

        let mut nyc_hashes_result = rectangle_hashes(&near_nyc_rectangle, 10);
        nyc_hashes_result.as_mut().unwrap().sort_unstable();
        let mut expected = vec![
            GeoHash::new(b"dr5ruj").unwrap(),
            GeoHash::new(b"dr5ruh").unwrap(),
            GeoHash::new(b"dr5ru5").unwrap(),
            GeoHash::new(b"dr5ru4").unwrap(),
            GeoHash::new(b"dr5rum").unwrap(),
            GeoHash::new(b"dr5ruk").unwrap(),
            GeoHash::new(b"dr5ru7").unwrap(),
            GeoHash::new(b"dr5ru6").unwrap(),
        ];
        expected.sort_unstable();

        assert_eq!(nyc_hashes_result.unwrap(), expected);

        // Graphical proof using https://www.movable-type.co.uk/scripts/geohash.html

        // dr5rgy dr5run dr5ruq dr5ruw
        // dr5rgv dr5ruj dr5rum dr5rut
        // dr5rgu dr5ruh dr5ruk dr5rus
        // dr5rgg dr5ru5 dr5ru7 dr5rue
        // dr5rgf dr5ru4 dr5ru6 dr5rud
        // dr5rgc dr5ru1 dr5ru3 dr5ru9

        // XXXXXX XXXXXX XXXXXX XXXXXX
        // XXXXXX dr5ruj dr5rum XXXXXX
        // XXXXXX dr5ruh dr5ruk XXXXXX
        // XXXXXX dr5ru5 dr5ru7 XXXXXX
        // XXXXXX dr5ru4 Xr5ru6 XXXXXX
        // XXXXXX XXXXXX XXXXXX XXXXXX

        // falls back to finest region that encompasses the whole area
        let nyc_hashes_result = rectangle_hashes(&near_nyc_rectangle, 7);
        assert_eq!(
            nyc_hashes_result.unwrap(),
            [GeoHash::new(b"dr5ru").unwrap()],
        );
    }

    #[test]
    fn rectangle_hashes_crossing_antimeridian() {
        // conversion to lon/lat http://geohash.co/
        // "ztnv2hjxn03k"
        let top_left = GeoPoint {
            lat: OrderedFloat(74.071028),
            lon: OrderedFloat(167.0),
        };

        // "dr5ru7c02wnv"
        let bottom_right = GeoPoint {
            lat: OrderedFloat(40.75798),
            lon: OrderedFloat(-73.991516),
        };

        let crossing_usa_rectangle = GeoBoundingBox {
            top_left,
            bottom_right,
        };

        let usa_hashes_result = rectangle_hashes(&crossing_usa_rectangle, 200);
        let usa_hashes = usa_hashes_result.unwrap();
        assert_eq!(usa_hashes.len(), 84);
        assert!(usa_hashes.iter().all(|h| h.len() == 2)); // low geohash precision

        let mut usa_hashes_result = rectangle_hashes(&crossing_usa_rectangle, 10);
        usa_hashes_result.as_mut().unwrap().sort_unstable();
        let mut expected = vec![
            GeoHash::new(b"8").unwrap(),
            GeoHash::new(b"9").unwrap(),
            GeoHash::new(b"b").unwrap(),
            GeoHash::new(b"c").unwrap(),
            GeoHash::new(b"d").unwrap(),
            GeoHash::new(b"f").unwrap(),
            GeoHash::new(b"x").unwrap(),
            GeoHash::new(b"z").unwrap(),
        ];
        expected.sort_unstable();

        assert_eq!(usa_hashes_result.unwrap(), expected);

        // Graphical proof using https://www.movable-type.co.uk/scripts/geohash.html

        // n p 0 1 4 5
        // y z b c f g
        // w x 8 9 d e
        // q r 2 3 6 7

        // - - - - - -
        // | z b c f |
        // | x 8 9 d |
        // - - - - - -
    }

    /// Regression test for <https://github.com/qdrant/qdrant/issues/12195>.
    #[test]
    fn test_legacy_boundary_prefixes_len3() {
        let generated = legacy_boundary_prefixes(3);
        assert_eq!(generated.len(), 383);

        let mut expected = Vec::new();
        for &c0 in &GeoHash::BASE32 {
            for &c1 in &GeoHash::BASE32 {
                for &c2 in &GeoHash::BASE32 {
                    let hash = GeoHash::new([c0, c1, c2]).unwrap();
                    if may_contain_legacy_boundary(hash) {
                        expected.push(hash);
                    }
                }
            }
        }
        expected.sort_unstable();
        assert_eq!(generated, expected);
    }

    #[test]
    fn rectangle_hashes_at_lon_180_and_lat_90() {
        for (west, north, east, south) in [
            (-180.0, 60.0, 180.0, 30.0),
            (-180.0, 90.0, 180.0, -90.0),
            (-100.0, 90.0, 30.0, -60.0),
        ] {
            let rectangle = GeoBoundingBox {
                top_left: GeoPoint::new_unchecked(west, north),
                bottom_right: GeoPoint::new_unchecked(east, south),
            };
            let hashes = rectangle_hashes(&rectangle, 100).unwrap();
            for city in [BERLIN, NYC] {
                let city_hash = encode_max_precision(city.lon.0, city.lat.0).unwrap();
                assert!(hashes.iter().any(|&hash| city_hash.starts_with(hash)));
            }
        }
    }

    #[test]
    fn polygon_hashes_nyc() {
        // conversion to lon/lat http://geohash.co/
        // "dr5ruj4477kd"
        let near_nyc_polygon = build_polygon(vec![
            (-74.00101399, 40.76517460),
            (-73.98201792, 40.76517460),
            (-73.98201792, 40.75078539),
            (-74.00101399, 40.75078539),
            (-74.00101399, 40.76517460),
        ]);

        let nyc_hashes_result = polygon_hashes(&near_nyc_polygon, 200);
        let nyc_hashes = nyc_hashes_result.unwrap();
        assert_eq!(nyc_hashes.len(), 168);
        assert!(nyc_hashes.iter().all(|h| h.len() == 7)); // geohash precision

        let mut nyc_hashes_result = polygon_hashes(&near_nyc_polygon, 10);
        nyc_hashes_result.as_mut().unwrap().sort_unstable();
        let mut expected = vec![
            GeoHash::new(b"dr5ruj").unwrap(),
            GeoHash::new(b"dr5ruh").unwrap(),
            GeoHash::new(b"dr5ru5").unwrap(),
            GeoHash::new(b"dr5ru4").unwrap(),
            GeoHash::new(b"dr5rum").unwrap(),
            GeoHash::new(b"dr5ruk").unwrap(),
            GeoHash::new(b"dr5ru7").unwrap(),
            GeoHash::new(b"dr5ru6").unwrap(),
        ];
        expected.sort_unstable();

        assert_eq!(nyc_hashes_result.unwrap(), expected);

        // falls back to finest region that encompasses the whole area
        let nyc_hashes_result = polygon_hashes(&near_nyc_polygon, 7);
        assert_eq!(
            nyc_hashes_result.unwrap(),
            [GeoHash::new(b"dr5ru").unwrap()],
        );
    }

    #[test]
    fn random_circles() {
        let mut rnd = StdRng::seed_from_u64(42);
        for _ in 0..1000 {
            let r_meters = rnd.random_range(1.0..10000.0);
            let query = GeoRadius {
                center: GeoPoint::new_unchecked(
                    rnd.random_range(LON_RANGE),
                    rnd.random_range(LAT_RANGE),
                ),
                radius: OrderedFloat(r_meters),
            };
            let max_hashes = rnd.random_range(1..32);
            let hashes = circle_hashes(&query, max_hashes);
            assert!(hashes.unwrap().len() <= max_hashes);
        }
    }

    /// The circle reaches cell `p` only near its corner closest to the equator, which is farther
    /// from the cell center than the corner at the pole.
    #[test]
    fn circle_hashes_reach_far_corner_of_cell() {
        let circle = GeoRadius {
            center: GeoPoint::new_unchecked(-179.40514536957892, -21.031078274496252),
            radius: OrderedFloat(2_681_248.691_403_336_4),
        };
        let point = GeoPoint::new_unchecked(179.11954102160513, -45.01909400830443);
        assert!(circle.check_point(&point));

        let point_hash = encode_max_precision(point.lon.0, point.lat.0).unwrap();
        for max_regions in [10, 21, 50] {
            let hashes = circle_hashes(&circle, max_regions).unwrap();
            assert!(hashes.iter().any(|&hash| point_hash.starts_with(hash)));
        }
    }

    /// A point at latitude 90 is the north pole. Its hash must sit in the cells a small
    /// radius around that pole searches, not in the south-pole cells the encoder would
    /// otherwise emit. Regression test for a geo index that returns the point before
    /// indexing and nothing after.
    #[test]
    fn circle_at_north_pole_covers_the_pole() {
        let point_hash = encode_max_precision(0.0, 90.0).unwrap();
        let circle = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(0.0),
                lat: OrderedFloat(90.0),
            },
            radius: OrderedFloat(500.0),
        };
        assert!(circle.check_point(&GeoPoint {
            lon: OrderedFloat(0.0),
            lat: OrderedFloat(90.0),
        }));
        let hashes = circle_hashes(&circle, GeoHash::MAX_LEN).unwrap();
        assert!(
            hashes.iter().any(|&hash| point_hash.starts_with(hash)),
            "pole hash {point_hash} is outside {hashes:?}"
        );
    }

    #[test]
    fn coordinates_just_below_upper_bounds_use_inner_cells() {
        for steps in 0..4 {
            let mut lat: f64 = 90.0;
            let mut lon: f64 = 180.0;
            for _ in 0..steps {
                lat = lat.next_down();
                lon = lon.next_down();
            }
            let point_hash = encode_max_precision(0.0, lat).unwrap();
            assert_eq!(point_hash, encode_max_precision(0.0, 90.0).unwrap());
            let circle = GeoRadius {
                center: GeoPoint {
                    lon: OrderedFloat(0.0),
                    lat: OrderedFloat(90.0),
                },
                radius: OrderedFloat(500.0),
            };
            let hashes = circle_hashes(&circle, GeoHash::MAX_LEN).unwrap();
            assert!(hashes.iter().any(|&hash| point_hash.starts_with(hash)));

            let hash = encode_max_precision(lon, 0.0).unwrap();
            assert_eq!(hash, encode_max_precision(180.0, 0.0).unwrap());
        }
    }

    /// Every point inside a circle must fall into one of the circle's hashes.
    #[test]
    fn random_circles_cover_their_points() {
        let mut rnd = StdRng::seed_from_u64(42);
        for _ in 0..2000 {
            let circle = GeoRadius {
                center: GeoPoint::new_unchecked(
                    rnd.random_range(LON_RANGE),
                    rnd.random_range(LAT_RANGE),
                ),
                radius: OrderedFloat(rnd.random_range(1_000.0..3_000_000.0)),
            };
            let max_regions = rnd.random_range(1..64);
            let hashes = circle_hashes(&circle, max_regions).unwrap();

            // Sample around the circle, so that most points land near its edge
            let spread = (circle.radius.0 / EARTH_RADIUS_METERS).to_degrees() * 1.2;
            for _ in 0..200 {
                let lat = circle.center.lat.0 + rnd.random_range(-spread..spread);
                let lon = circle.center.lon.0 + rnd.random_range(-3.0 * spread..3.0 * spread);
                if !LAT_RANGE.contains(&lat) {
                    continue;
                }
                let point = GeoPoint::new_unchecked(sphere_lon(lon), lat);
                if !circle.check_point(&point) {
                    continue;
                }
                let point_hash = encode_max_precision(point.lon.0, point.lat.0).unwrap();
                assert!(
                    hashes.iter().any(|&hash| point_hash.starts_with(hash)),
                    "{circle:?} with {max_regions} regions misses {point:?}",
                );
            }
        }
    }

    #[test]
    fn test_check_polygon_intersection() {
        fn check_intersection(geohash: &str, polygon: &GeoPolygon, expected: bool) {
            let intersect = check_polygon_intersection(geohash, &polygon.convert().polygon);
            assert_eq!(intersect, expected);
        }

        // Create a geohash as (-56.2, 33.75), (-56.2, 39.375), (-45, 39.375), (-45, 33.75)
        let geohash = encode(Coord { x: -50.0, y: 35.0 }, 2).unwrap();

        // Test a polygon intersect with the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-60.0, 37.0),
                (-60.0, 45.0),
                (-50.0, 45.0),
                (-50.0, 37.0),
                (-60.0, 37.0),
            ]),
            true,
        );

        // Test a polygon does not intersect with the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-70.2, 50.8),
                (-70.2, 55.9),
                (-65.6, 55.9),
                (-65.6, 50.8),
                (-70.2, 50.8),
            ]),
            false,
        );

        // Test a polygon that overlap with the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-56.2, 33.75),
                (-56.2, 39.375),
                (-45.0, 39.375),
                (-45.0, 33.75),
                (-56.2, 33.75),
            ]),
            true,
        );

        // Test a polygon that only share one edge with the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-45.0, 39.375),
                (-45.0, 45.0),
                (-30.9, 45.0),
                (-30.9, 39.375),
                (-45.0, 39.375),
            ]),
            true,
        );

        // Test a polygon that is within the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-55.7, 34.3),
                (-55.7, 38.0),
                (-46.8, 38.0),
                (-46.8, 34.3),
                (-55.7, 34.3),
            ]),
            true,
        );

        // Test a polygon that contains the geohash
        check_intersection(
            &geohash,
            &build_polygon(vec![
                (-60.0, 33.0),
                (-60.0, 40.0),
                (-44.0, 40.0),
                (-44.0, 33.0),
                (-60.0, 33.0),
            ]),
            true,
        );

        // The geohash is in the exterior of the polygon
        check_intersection(
            &geohash,
            &build_polygon_with_interiors(
                vec![
                    (-70.0, 13.0),
                    (-70.0, 50.0),
                    (-34.0, 50.0),
                    (-34.0, 13.0),
                    (-70.0, 13.0),
                ],
                vec![vec![
                    (-60.0, 33.0),
                    (-60.0, 40.0),
                    (-44.0, 40.0),
                    (-44.0, 33.0),
                    (-60.0, 33.0),
                ]],
            ),
            false,
        );
    }

    #[test]
    fn test_lon_threshold() {
        let query = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(179.987181),
                lat: OrderedFloat(44.9811609411936),
            },
            radius: OrderedFloat(100000.),
        };

        let max_hashes = 10;
        let hashes = circle_hashes(&query, max_hashes);
        assert_eq!(
            hashes.unwrap(),
            vec![
                GeoHash::new(b"zbp").unwrap(),
                GeoHash::new(b"b00").unwrap(),
                GeoHash::new(b"xzz").unwrap(),
                GeoHash::new(b"8pb").unwrap(),
            ],
        );
    }

    #[test]
    fn wide_circle_meridian() {
        let query = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(-17.81718188959701),
                lat: OrderedFloat(89.9811609411936),
            },
            radius: OrderedFloat(9199.481636468849),
        };

        let max_hashes = 10;
        let hashes = circle_hashes(&query, max_hashes);
        let vec = hashes.unwrap();
        assert!(vec.len() <= max_hashes);
        assert_eq!(
            vec,
            [
                GeoHash::new(b"b").unwrap(),
                GeoHash::new(b"c").unwrap(),
                GeoHash::new(b"f").unwrap(),
                GeoHash::new(b"g").unwrap(),
                GeoHash::new(b"u").unwrap(),
                GeoHash::new(b"v").unwrap(),
                GeoHash::new(b"y").unwrap(),
                GeoHash::new(b"z").unwrap(),
            ],
        );
    }

    #[test]
    fn tight_circle_meridian() {
        let query = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(-17.81718188959701),
                lat: OrderedFloat(89.9811609411936),
            },
            radius: OrderedFloat(1000.0),
        };

        let max_hashes = 10;
        let hashes_result = circle_hashes(&query, max_hashes);
        let hashes = hashes_result.unwrap();
        assert!(hashes.len() <= max_hashes);
        assert_eq!(
            hashes,
            [
                GeoHash::new(b"fz").unwrap(),
                GeoHash::new(b"gp").unwrap(),
                GeoHash::new(b"gr").unwrap(),
                GeoHash::new(b"gx").unwrap(),
                GeoHash::new(b"gz").unwrap(),
                GeoHash::new(b"up").unwrap(),
            ],
        );
    }

    #[test]
    fn wide_circle_south_pole() {
        let query = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(155.85591760141335),
                lat: OrderedFloat(-74.19418872656166),
            },
            radius: OrderedFloat(7133.775526733084),
        };
        let max_hashes = 10;
        let hashes_result = circle_hashes(&query, max_hashes);
        let hashes = hashes_result.unwrap();
        assert!(hashes.len() <= max_hashes);
        assert_eq!(
            hashes,
            [
                GeoHash::new(b"p6yd").unwrap(),
                GeoHash::new(b"p6yf").unwrap(),
                GeoHash::new(b"p6y9").unwrap(),
                GeoHash::new(b"p6yc").unwrap(),
            ],
        );
    }

    #[test]
    fn tight_circle_south_pole() {
        let query = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(155.85591760141335),
                lat: OrderedFloat(-74.19418872656166),
            },
            radius: OrderedFloat(1000.0),
        };
        let max_hashes = 10;
        let hashes_result = circle_hashes(&query, max_hashes);
        let hashes = hashes_result.unwrap();
        assert!(hashes.len() <= max_hashes);
        assert_eq!(
            hashes,
            [
                GeoHash::new(b"p6ycc").unwrap(),
                GeoHash::new(b"p6ycf").unwrap(),
                GeoHash::new(b"p6ycg").unwrap(),
            ],
        );
    }

    #[test]
    fn circle_hashes_nyc() {
        let near_nyc_circle = GeoRadius {
            center: NYC,
            radius: OrderedFloat(800.0),
        };

        let nyc_hashes_result = circle_hashes(&near_nyc_circle, 200).unwrap();
        assert!(nyc_hashes_result.iter().all(|h| h.len() == 7)); // geohash precision

        let mut nyc_hashes_result = circle_hashes(&near_nyc_circle, 10);
        nyc_hashes_result.as_mut().unwrap().sort_unstable();
        let mut expected = [
            GeoHash::new(b"dr5ruj").unwrap(),
            GeoHash::new(b"dr5ruh").unwrap(),
            GeoHash::new(b"dr5ru5").unwrap(),
            GeoHash::new(b"dr5ru4").unwrap(),
            GeoHash::new(b"dr5rum").unwrap(),
            GeoHash::new(b"dr5ruk").unwrap(),
            GeoHash::new(b"dr5ru7").unwrap(),
            GeoHash::new(b"dr5ru6").unwrap(),
        ];
        expected.sort_unstable();
        assert_eq!(nyc_hashes_result.unwrap(), expected);

        // falls back to finest region that encompasses the whole area
        let nyc_hashes_result = circle_hashes(&near_nyc_circle, 7);
        assert_eq!(
            nyc_hashes_result.unwrap(),
            [GeoHash::new(b"dr5ru").unwrap()],
        );
    }

    #[test]
    fn go_north() {
        let mut geohash = sphere_neighbor(GeoHash::new(b"ww8p").unwrap(), Direction::N).unwrap();
        for _ in 0..1000 {
            geohash = sphere_neighbor(geohash, Direction::N).unwrap();
        }
    }

    #[test]
    fn go_west() {
        let starting_hash = GeoHash::new(b"ww8").unwrap();
        let mut geohash = sphere_neighbor(starting_hash, Direction::W).unwrap();
        let mut is_earth_round = false;
        for _ in 0..1000 {
            geohash = sphere_neighbor(geohash, Direction::W).unwrap();
            if geohash == starting_hash {
                is_earth_round = true;
            }
        }
        assert!(is_earth_round)
    }

    #[test]
    fn sphere_neighbor_corner_cases() {
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"z").unwrap(), Direction::NE).unwrap()),
            "b",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"zz").unwrap(), Direction::NE).unwrap()),
            "bp",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"0").unwrap(), Direction::SW).unwrap()),
            "p",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"00").unwrap(), Direction::SW).unwrap()),
            "pb",
        );

        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"8").unwrap(), Direction::W).unwrap()),
            "x",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"8h").unwrap(), Direction::W).unwrap()),
            "xu",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"r").unwrap(), Direction::E).unwrap()),
            "2",
        );
        assert_eq!(
            &EcoString::from(sphere_neighbor(GeoHash::new(b"ru").unwrap(), Direction::E).unwrap()),
            "2h",
        );

        assert_eq!(
            EcoString::from(
                sphere_neighbor(GeoHash::new(b"ww8p1r4t8").unwrap(), Direction::SE).unwrap()
            ),
            EcoString::from(&geohash::neighbor("ww8p1r4t8", Direction::SE).unwrap()),
        );
    }

    #[test]
    fn long_overflow_distance() {
        let dist = Haversine.distance(Point::new(-179.999, 66.0), Point::new(179.999, 66.0));
        eprintln!("dist` = {dist:#?}");
        assert_eq!(dist, 90.45422731917998);
        let dist = Haversine.distance(Point::new(0.99, 90.), Point::new(0.99, -90.0));
        assert_eq!(dist, 20015114.442035925);
    }

    #[test]
    fn turn_geo_hash_to_box() {
        let geo_box = geo_hash_to_box(GeoHash::new(b"dr5ruj4477kd").unwrap());
        let center = GeoPoint {
            lat: OrderedFloat(40.76517460),
            lon: OrderedFloat(-74.00101399),
        };
        assert!(geo_box.check_point(&center));
    }

    #[test]
    fn common_prefix() {
        let geo_hashes = vec![
            GeoHash::new(b"zbcd123").unwrap(),
            GeoHash::new(b"zbcd2233").unwrap(),
            GeoHash::new(b"zbcd3213").unwrap(),
            GeoHash::new(b"zbcd533").unwrap(),
        ];

        let common_prefix = common_hash_prefix(&geo_hashes).unwrap();
        println!("common_prefix = {:?}", EcoString::from(common_prefix));

        //assert_eq!(common_prefix, GeoHash::new("zbcd").unwrap());

        let geo_hashes = vec![
            GeoHash::new(b"zbcd123").unwrap(),
            GeoHash::new(b"bbcd2233").unwrap(),
            GeoHash::new(b"cbcd3213").unwrap(),
            GeoHash::new(b"dbcd533").unwrap(),
        ];

        let common_prefix = common_hash_prefix(&geo_hashes).unwrap();
        println!("common_prefix = {:?}", EcoString::from(common_prefix));

        assert_eq!(common_prefix, GeoHash::new(b"").unwrap());
    }

    #[test]
    fn max_regions_cannot_be_equal_to_zero() {
        let invalid_max_hashes = 0;

        // circle
        let sample_circle = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(179.987181),
                lat: OrderedFloat(44.9811609411936),
            },
            radius: OrderedFloat(100000.),
        };
        let circle_hashes = circle_hashes(&sample_circle, invalid_max_hashes);
        assert!(circle_hashes.is_err());

        // rectangle
        let top_left = GeoPoint {
            lon: OrderedFloat(-74.00101399),
            lat: OrderedFloat(40.76517460),
        };

        let bottom_right = GeoPoint {
            lon: OrderedFloat(-73.98201792),
            lat: OrderedFloat(40.75078539),
        };

        let sample_rectangle = GeoBoundingBox {
            top_left,
            bottom_right,
        };
        let rectangle_hashes = rectangle_hashes(&sample_rectangle, invalid_max_hashes);
        assert!(rectangle_hashes.is_err());

        // polygon
        let sample_polygon = build_polygon(vec![
            (-74.00101399, 40.76517460),
            (-73.98201792, 40.75078539),
        ]);

        let polygon_hashes = polygon_hashes(&sample_polygon, invalid_max_hashes);
        assert!(polygon_hashes.is_err());
    }

    #[test]
    fn geo_radius_zero_division() {
        let circle = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(45.0),
                lat: OrderedFloat(80.0),
            },
            radius: OrderedFloat(1000.0),
        };
        let hashes = circle_hashes(&circle, GeoHash::MAX_LEN);
        assert!(hashes.is_ok());

        let circle2 = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(45.0),
                lat: OrderedFloat(90.0),
            },
            radius: OrderedFloat(-1.0),
        };
        let hashes2 = circle_hashes(&circle2, GeoHash::MAX_LEN);
        assert!(hashes2.is_err());
    }

    /// Out-of-range coordinates in a query condition must give an error, not a panic, and
    /// the error must not quote the coordinates: it is returned to the client and logged.
    #[test]
    fn out_of_range_condition_is_error_without_coordinates() {
        const SECRET: f64 = 1234.5678;
        const MAX_REGIONS: usize = 12;
        let assert_redacted = |result: OperationResult<Vec<GeoHash>>| {
            let err = result.expect_err("out-of-range condition must be an error");
            assert!(
                matches!(err, OperationError::ValidationError { .. }),
                "{err:?}"
            );
            let message = err.to_string();
            assert!(!message.contains("1234"), "{message}");
            assert!(!message.contains("-179"), "{message}");
        };

        let rectangle = GeoBoundingBox {
            top_left: GeoPoint {
                lon: OrderedFloat(-74.0),
                lat: OrderedFloat(SECRET),
            },
            bottom_right: GeoPoint {
                lon: OrderedFloat(-73.9),
                lat: OrderedFloat(40.7),
            },
        };
        assert_redacted(rectangle_hashes(&rectangle, MAX_REGIONS));

        // A large negative radius turns the bounding box inside out, past the poles
        let circle = GeoRadius {
            center: GeoPoint {
                lon: OrderedFloat(0.0),
                lat: OrderedFloat(0.0),
            },
            radius: OrderedFloat(-20_000_000.0),
        };
        assert_redacted(circle_hashes(&circle, MAX_REGIONS));

        let polygon = build_polygon(vec![
            (-74.0, SECRET),
            (-73.9, 40.7),
            (-73.8, 40.8),
            (-74.0, SECRET),
        ]);
        assert_redacted(polygon_hashes(&polygon, MAX_REGIONS));
        assert!(polygon_hashes_estimation(&polygon, MAX_REGIONS).is_err());
    }
}
