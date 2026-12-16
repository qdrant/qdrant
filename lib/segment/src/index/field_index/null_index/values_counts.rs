//! Per-point value counts of a field, to serve `values_count` conditions from
//! the null index of an immutable segment.
//!
//! A `values_count` condition counts the raw payload values of a field: the
//! length of its array, or 1 for any other value, or 0 for `null` or a missing
//! field, see [`ValuesCount::check_count_from`]. The null index builder of an
//! immutable segment records that count for every point, by the same rule, and
//! stores them compressed, see [`ValuesCounts::to_bytes`]. In memory they are
//! the points of each non-zero count as a bitmap: points with count 0 are the
//! points without values, which the null index already knows.
//!
//! Only immutable segments have them: their payloads are never updated in place
//! (an update moves the point to an appendable segment), so the counts written
//! when the index is built stay right. Segments without them, appendable ones and
//! ones built by an older version, check `values_count` against the payload.
//!
//! The counts are read on the first `values_count` condition only, not when the
//! segment is opened.

use std::collections::BTreeMap;
use std::io::{Cursor, Read as _};
use std::path::{Path, PathBuf};

use common::mmap::{Advice, AdviceSetting};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkNotFound as _, OpenOptions, Populate, UniversalRead, UniversalReadFs,
};
use once_cell::sync::OnceCell;
use roaring::RoaringBitmap;
use serde_json::Value;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::json_path::{JsonPath, JsonPathItem};
use crate::types::ValuesCount;

/// File with the [`ValuesCounts`] of a null index, in its directory.
pub(super) const VALUES_COUNTS_FILE: &str = "values_counts.bin";

/// Version of the [`VALUES_COUNTS_FILE`] format.
const FORMAT_VERSION: u32 = 1;

/// Count byte of a point whose count is this or more, listed apart with its count.
const OVERFLOW: u8 = u8::MAX;

/// Within about 10-45% of level 19 in size, at a tenth of the time: the file is
/// written on every build of an immutable segment, for every indexed field.
const ZSTD_LEVEL: i32 = 9;

/// The points of a field by their non-zero `values_count` count.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ValuesCounts {
    by_count: BTreeMap<u32, RoaringBitmap>,
}

impl ValuesCounts {
    /// The count a `values_count` condition reads from `payload`, the values of
    /// the field for a point, as [`ValuesCount::check_count_from`] counts them.
    ///
    /// `None` if `payload` has several values, from a key with `[]`: the
    /// condition then matches if any of them has a matching count.
    pub fn payload_count(payload: &[&Value]) -> Option<u32> {
        match payload {
            [] => Some(0),
            [value] => {
                let count = match value {
                    Value::Null => 0,
                    Value::Array(values) => values.len(),
                    Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => 1,
                };
                Some(u32::try_from(count).unwrap_or(u32::MAX))
            }
            [_, _, ..] => None,
        }
    }

    /// Record the count of a point. Points are recorded once each, count 0 is not
    /// stored.
    pub fn insert(&mut self, point_id: PointOffsetType, count: u32) {
        if count > 0 {
            self.by_count.entry(count).or_default().insert(point_id);
        }
    }

    /// The points whose count matches `values_count`, among those with a
    /// non-zero count. Whether points with count 0 match is up to the caller,
    /// see [`ValuesCount::check_count`].
    pub fn matching_non_zero(&self, values_count: &ValuesCount) -> RoaringBitmap {
        self.by_count
            .iter()
            .filter(|&(&count, _)| values_count.check_count(count as usize))
            .map(|(_, points)| points)
            .fold(RoaringBitmap::new(), |acc, points| acc | points)
    }

    /// The file: one count byte per point, compressed, with counts above
    /// [`OVERFLOW`] listed apart.
    ///
    /// ```text
    /// u32 version | u32 points | u64 compressed length | zstd(u8 per point)
    /// | u32 overflows | (u32 point, u32 count) per overflow, by point
    /// ```
    ///
    /// Points past `points` have count 0. A byte per point, zeros included, compresses
    /// with zstd close to the entropy of the counts: about as small as listing the
    /// points with values apart, and self-contained.
    fn to_bytes(&self) -> OperationResult<Vec<u8>> {
        let Self { by_count } = self;
        let points = by_count
            .values()
            .filter_map(|points| points.max())
            .max()
            .map_or(0, |max| max as usize + 1);

        let mut counts = vec![0u8; points];
        let mut overflows = Vec::new();
        for (&count, points) in by_count {
            for point in points {
                counts[point as usize] = match u8::try_from(count) {
                    Ok(count) if count < OVERFLOW => count,
                    Ok(_) | Err(_) => {
                        overflows.push((point, count));
                        OVERFLOW
                    }
                };
            }
        }
        overflows.sort_unstable();
        let compressed = zstd::bulk::compress(&counts, ZSTD_LEVEL)?;

        let mut bytes = Vec::with_capacity(20 + compressed.len() + overflows.len() * 8);
        bytes.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(points as u32).to_le_bytes());
        bytes.extend_from_slice(&(compressed.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&compressed);
        bytes.extend_from_slice(&(overflows.len() as u32).to_le_bytes());
        for (point, count) in overflows {
            bytes.extend_from_slice(&point.to_le_bytes());
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        Ok(bytes)
    }

    fn from_bytes(bytes: &[u8]) -> OperationResult<Self> {
        let invalid = |what: &str| {
            OperationError::service_error(format!("Invalid {VALUES_COUNTS_FILE}: {what}"))
        };
        let mut reader = Cursor::new(bytes);
        let read_u32 = |reader: &mut Cursor<&[u8]>| -> OperationResult<u32> {
            let mut buf = [0; 4];
            reader
                .read_exact(&mut buf)
                .map_err(|_| invalid("truncated"))?;
            Ok(u32::from_le_bytes(buf))
        };

        let version = read_u32(&mut reader)?;
        if version != FORMAT_VERSION {
            return Err(invalid(&format!("unknown version {version}")));
        }
        let points = read_u32(&mut reader)? as usize;
        let mut compressed_len = [0; 8];
        reader
            .read_exact(&mut compressed_len)
            .map_err(|_| invalid("truncated"))?;
        let compressed_len = usize::try_from(u64::from_le_bytes(compressed_len))
            .map_err(|_| invalid("compressed length"))?;
        let start = reader.position() as usize;
        let compressed = bytes
            .get(start..start.saturating_add(compressed_len))
            .ok_or_else(|| invalid("truncated"))?;
        reader.set_position((start + compressed_len) as u64);

        let counts = zstd::bulk::decompress(compressed, points)
            .map_err(|err| invalid(&format!("counts: {err}")))?;
        if counts.len() != points {
            return Err(invalid("number of counts"));
        }

        // Points by count, in increasing order
        let mut by_count: BTreeMap<u32, Vec<PointOffsetType>> = BTreeMap::new();
        let mut overflow_points = Vec::new();
        for (point, &count) in counts.iter().enumerate() {
            match count {
                0 => {}
                OVERFLOW => overflow_points.push(point as PointOffsetType),
                count => by_count
                    .entry(u32::from(count))
                    .or_default()
                    .push(point as PointOffsetType),
            }
        }

        let overflows = read_u32(&mut reader)? as usize;
        if overflows != overflow_points.len() {
            return Err(invalid("number of overflows"));
        }
        for expected_point in overflow_points {
            let point = read_u32(&mut reader)?;
            let count = read_u32(&mut reader)?;
            if point != expected_point || count < u32::from(OVERFLOW) {
                return Err(invalid(&format!("overflow of point {point}")));
            }
            by_count.entry(count).or_default().push(point);
        }
        if reader.position() != bytes.len() as u64 {
            return Err(invalid("trailing bytes"));
        }

        let by_count = by_count
            .into_iter()
            .map(|(count, points)| {
                let points = RoaringBitmap::from_sorted_iter(points)
                    .map_err(|_| invalid("points out of order"))?;
                Ok((count, points))
            })
            .collect::<OperationResult<_>>()?;
        Ok(Self { by_count })
    }

    /// Write the counts of the null index in `dir`, replacing any.
    pub(super) fn save(&self, dir: &Path) -> OperationResult<()> {
        use common::universal_io::{MmapFs, UniversalWriteFs as _};
        MmapFs.atomic_save(&dir.join(VALUES_COUNTS_FILE), &self.to_bytes()?)?;
        Ok(())
    }
}

/// Options to open the [`VALUES_COUNTS_FILE`] with: cold, it is read whole on
/// the first `values_count` condition only.
fn open_options() -> OpenOptions {
    OpenOptions {
        writeable: false,
        need_sequential: false,
        populate: Populate::No,
        advice: AdviceSetting::Advice(Advice::Sequential),
    }
}

/// The [`ValuesCounts`] of a null index, read on first use.
///
/// The file is opened with the index, cold, and read whole on the first
/// `values_count` condition, the way other cold index files are.
pub struct LazyValuesCounts<S> {
    /// Cold handle of the file, `None` if the index has no counts: built for an
    /// appendable segment, or by a version before them.
    file: Option<S>,
    path: PathBuf,
    /// The counts decoded from `file`.
    ///
    /// A blocking [`OnceCell`] because the index is queried through `&self` from
    /// many threads: concurrent first users wait while one reads, and a failed
    /// read leaves the cell empty for the next one to retry.
    counts: OnceCell<ValuesCounts>,
}

impl<S: UniversalRead> LazyValuesCounts<S> {
    /// Schedule the open of the counts file of the null index in `dir`, if it has
    /// one, cold, so that [`Self::open`] takes it from the prefetch pool.
    pub fn preopen(fs: &impl CachedReadFs<File = S>, dir: &Path) -> OperationResult<()> {
        let path = dir.join(VALUES_COUNTS_FILE);
        if fs.exists(&path)? {
            fs.schedule_open(&path, Some(open_options()), None);
        }
        Ok(())
    }

    /// Open the counts file of the null index in `dir`, cold: reads nothing until
    /// [`Self::get`].
    pub fn open(fs: &impl UniversalReadFs<File = S>, dir: &Path) -> OperationResult<Self> {
        let path = dir.join(VALUES_COUNTS_FILE);
        let file = fs
            .open(&path, open_options(), Default::default())
            .ok_not_found()?;
        Ok(Self {
            file,
            path,
            counts: OnceCell::new(),
        })
    }

    /// The counts, read on the first call. `None` if the index has none.
    pub fn get(&self) -> OperationResult<Option<&ValuesCounts>> {
        let Some(file) = &self.file else {
            return Ok(None);
        };
        let counts = self.counts.get_or_try_init(|| {
            let counts = ValuesCounts::from_bytes(&file.read_whole::<u8>()?)?;
            // Decoded in memory, the bytes aren't needed anymore
            file.clear_ram_cache()?;
            Ok::<_, OperationError>(counts)
        })?;
        Ok(Some(counts))
    }

    /// The counts file, if this index has one.
    pub fn file_path(&self) -> Option<&Path> {
        self.file.as_ref().map(|_| self.path.as_path())
    }

    /// Whether the counts were read already.
    #[cfg(test)]
    pub fn is_loaded(&self) -> bool {
        self.counts.get().is_some()
    }
}

/// Whether the index can serve `values_count` on `key`: not with `[]`, where the
/// payload has several values for the key, and the condition matches if any of
/// them has a matching count.
pub fn serves_values_count_on(key: &JsonPath) -> bool {
    key.rest.iter().all(|item| match item {
        JsonPathItem::WildcardIndex => false,
        JsonPathItem::Key(_) | JsonPathItem::Index(_) => true,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_payload_count_matches_payload_check() {
        let values = [
            json!(null),
            json!([]),
            json!([null]),
            json!("a"),
            json!(1),
            json!(true),
            json!({"a": 1}),
            json!(["a", "a"]),
            json!(["a", 1, null]),
            json!([["a"], ["b", "c"]]),
        ];
        for value in &values {
            let count = ValuesCounts::payload_count(&[value]).unwrap();
            for bound in 0..4 {
                let values_count = ValuesCount::from_bounds(bound..=bound);
                assert_eq!(
                    values_count.check_count(count as usize),
                    values_count.check_count_from(value),
                    "{value} {bound}",
                );
            }
        }

        assert_eq!(ValuesCounts::payload_count(&[]), Some(0));
        assert_eq!(ValuesCounts::payload_count(&[&json!(1), &json!(2)]), None);
    }

    #[test]
    fn test_round_trip() {
        let mut counts = ValuesCounts::default();
        counts.insert(0, 2);
        counts.insert(1, 1);
        counts.insert(2, 0);
        counts.insert(3, 2);
        counts.insert(70_000, 300);
        // Around the byte limit, past it the count is listed apart
        counts.insert(5, 254);
        counts.insert(6, 255);
        counts.insert(7, u32::MAX);

        let bytes = counts.to_bytes().unwrap();
        assert_eq!(ValuesCounts::from_bytes(&bytes).unwrap(), counts);
        assert!(ValuesCounts::from_bytes(&bytes[..bytes.len() - 1]).is_err());
        let mut wrong_overflow = bytes.clone();
        let last = wrong_overflow.len() - 8;
        wrong_overflow[last] ^= 1;
        assert!(ValuesCounts::from_bytes(&wrong_overflow).is_err());

        let empty = ValuesCounts::default();
        assert_eq!(
            ValuesCounts::from_bytes(&empty.to_bytes().unwrap()).unwrap(),
            empty,
        );

        let two = ValuesCount::from_bounds(2..=2);
        assert_eq!(
            counts.matching_non_zero(&two).iter().collect::<Vec<_>>(),
            [0, 3],
        );
        let at_most_one = ValuesCount::from_bounds(..=1);
        assert_eq!(
            counts
                .matching_non_zero(&at_most_one)
                .iter()
                .collect::<Vec<_>>(),
            [1],
        );
        let many = ValuesCount::from_bounds(3..);
        assert_eq!(
            counts.matching_non_zero(&many).iter().collect::<Vec<_>>(),
            [5, 6, 7, 70_000],
        );
    }

    #[test]
    fn test_serves_values_count_on() {
        assert!(serves_values_count_on(&JsonPath::new("tags")));
        assert!(serves_values_count_on(&JsonPath::new("a.b[0].c")));
        assert!(!serves_values_count_on(&JsonPath::new("a[].b")));
        assert!(!serves_values_count_on(&JsonPath::new("tags[]")));
    }
}
