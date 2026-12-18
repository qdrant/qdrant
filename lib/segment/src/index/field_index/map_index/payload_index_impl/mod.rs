mod int;
mod str;
mod uuid;

use common::types::PointOffsetType;

use super::key::MapIndexKey;
use super::read_ops::MapIndexRead;
use crate::common::operation_error::OperationResult;
use crate::index::query_optimization::point_sink::PointSink;

/// [`PayloadFieldIndexRead::points_without_values_into`] for every map index variant:
/// [`MapIndexRead::has_values`] answers from memory in each of them.
///
/// [`PayloadFieldIndexRead::points_without_values_into`]: crate::index::field_index::PayloadFieldIndexRead::points_without_values_into
fn points_without_values_into<'a, N, T>(
    index: &T,
    total_points: usize,
    sink: &mut impl PointSink,
) -> OperationResult<bool>
where
    N: MapIndexKey + ?Sized + 'a,
    T: MapIndexRead<'a, N>,
{
    for point in 0..total_points as PointOffsetType {
        if !index.has_values(point)? {
            sink.push(point);
        }
    }
    Ok(true)
}
