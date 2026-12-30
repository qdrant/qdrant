//! Per-point value counts of a field, to serve `values_count` conditions from
//! the null index of an immutable segment.
//!
//! A `values_count` condition counts the raw payload values of a field: the
//! length of its array, or 1 for any other value, or 0 for `null` or a missing
//! field, see [`ValuesCount::check_count_from`](crate::types::ValuesCount::check_count_from). The null index builder of an
//! immutable segment records that count for every point, by the same rule, see
//! [`payload_count`]. They are kept as a bit-packed dictionary code per point,
//! see [`counts`], and stored in the same layout, see [`format`].
//!
//! Only immutable segments have them: their payloads are never updated in place
//! (an update moves the point to an appendable segment), so the counts written
//! when the index is built stay right. Segments without them, appendable ones and
//! ones built by an older version, check `values_count` against the payload.
//!
//! The counts are read on the first `values_count` condition only, not when the
//! segment is opened.

mod counts;
mod format;

use std::path::{Path, PathBuf};

use common::mmap::{Advice, AdviceSetting};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkNotFound as _, OpenOptions, Populate, UniversalRead, UniversalReadFs,
};
pub use counts::{ValuesCountMatcher, ValuesCounts};
use once_cell::sync::OnceCell;
use serde_json::Value;

use crate::common::operation_error::{OperationError, OperationResult};
use crate::json_path::{JsonPath, JsonPathItem};

/// File with the [`ValuesCounts`] of a null index, in its directory.
pub(super) const VALUES_COUNTS_FILE: &str = "values_counts.bin";

/// The count a `values_count` condition reads from `payload`, the values of the
/// field for a point, as [`ValuesCount::check_count_from`](crate::types::ValuesCount::check_count_from) counts them.
///
/// `None` if `payload` has several values, from a key with `[]`: the condition
/// then matches if any of them has a matching count.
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

/// Collects the counts of the points of an index being built.
#[derive(Debug, Default)]
pub struct ValuesCountsBuilder {
    /// Count of each point, 0 for points not added.
    counts: Vec<u32>,
}

impl ValuesCountsBuilder {
    pub fn new(total_point_count: usize) -> Self {
        Self {
            counts: vec![0; total_point_count],
        }
    }

    /// Record the count of a point.
    pub fn insert(&mut self, point_id: PointOffsetType, count: u32) {
        let index = point_id as usize;
        if index >= self.counts.len() {
            self.counts.resize(index + 1, 0);
        }
        self.counts[index] = count;
    }

    /// Write the counts in `dir`, replacing any.
    pub fn save(self, dir: &Path) -> OperationResult<()> {
        use common::universal_io::{MmapFs, UniversalWriteFs as _};
        let Self { counts } = self;
        let bytes = ValuesCounts::from_counts(&counts).to_bytes();
        MmapFs.atomic_save(&dir.join(VALUES_COUNTS_FILE), &bytes)?;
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
    counts: OnceCell<Box<ValuesCounts>>,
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
            Ok::<_, OperationError>(Box::new(counts))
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
    use crate::types::ValuesCount;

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
            let count = payload_count(&[value]).unwrap();
            for bound in 0..4 {
                let values_count = ValuesCount::from_bounds(bound..=bound);
                assert_eq!(
                    values_count.check_count(count as usize),
                    values_count.check_count_from(value),
                    "{value} {bound}",
                );
            }
        }

        assert_eq!(payload_count(&[]), Some(0));
        assert_eq!(payload_count(&[&json!(1), &json!(2)]), None);
    }

    #[test]
    fn test_serves_values_count_on() {
        assert!(serves_values_count_on(&JsonPath::new("tags")));
        assert!(serves_values_count_on(&JsonPath::new("a.b[0].c")));
        assert!(!serves_values_count_on(&JsonPath::new("a[].b")));
        assert!(!serves_values_count_on(&JsonPath::new("tags[]")));
    }
}
