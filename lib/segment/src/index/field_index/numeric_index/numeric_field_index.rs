use std::sync::atomic::AtomicBool;

use common::types::PointOffsetType;
use common::universal_io::UserData;
use itertools::{Either, Itertools};

use super::numeric_index_read::NumericIndexRead;
use super::{NumericIndexInner, ReadOnlyNumericIndexInner, StreamRange};
use crate::common::operation_error::OperationResult;
use crate::data_types::order_by::OrderValue;
use crate::types::{FloatPayloadType, IntPayloadType, RangeInterface};

/// Type-erased Int/Float numeric index view for order-by reads.
///
/// Generic over the two concrete storage backends — `I` serves the
/// `i64`-typed index, `F` the `f64`-typed one — so the writable and
/// read-only index hierarchies share one set of impls. Use the
/// [`NumericFieldIndex`] / [`ReadOnlyNumericFieldIndex`] aliases rather
/// than spelling out the backend types.
pub enum NumericFieldIndexView<'a, I, F> {
    IntIndex(&'a I),
    FloatIndex(&'a F),
}

/// [`NumericFieldIndexView`] over the writable storage enum.
pub type NumericFieldIndex<'a> = NumericFieldIndexView<
    'a,
    NumericIndexInner<IntPayloadType>,
    NumericIndexInner<FloatPayloadType>,
>;

/// [`NumericFieldIndexView`] over the read-only storage enum.
pub type ReadOnlyNumericFieldIndex<'a, S> = NumericFieldIndexView<
    'a,
    ReadOnlyNumericIndexInner<IntPayloadType, S>,
    ReadOnlyNumericIndexInner<FloatPayloadType, S>,
>;

impl<'a, I, F> StreamRange<OrderValue> for NumericFieldIndexView<'a, I, F>
where
    I: NumericIndexRead<IntPayloadType> + StreamRange<IntPayloadType>,
    F: NumericIndexRead<FloatPayloadType> + StreamRange<FloatPayloadType>,
{
    fn stream_range(
        &self,
        range: &RangeInterface,
    ) -> OperationResult<
        impl DoubleEndedIterator<Item = OperationResult<(OrderValue, PointOffsetType)>> + '_,
    > {
        Ok(match self {
            NumericFieldIndexView::IntIndex(index) => Either::Left(
                index
                    .stream_range(range)?
                    .map_ok(|(v, p)| (OrderValue::from(v), p)),
            ),
            NumericFieldIndexView::FloatIndex(index) => Either::Right(
                index
                    .stream_range(range)?
                    .map_ok(|(v, p)| (OrderValue::from(v), p)),
            ),
        })
    }
}

impl<'a, I, F> NumericFieldIndexView<'a, I, F>
where
    I: NumericIndexRead<IntPayloadType>,
    F: NumericIndexRead<FloatPayloadType>,
{
    pub fn for_each_ordering_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        mut f: impl FnMut(U, OrderValue),
    ) -> OperationResult<()> {
        match self {
            NumericFieldIndexView::IntIndex(index) => {
                index.for_each_value(items, is_stopped, |tag, value| {
                    f(tag, OrderValue::Int(value))
                })
            }
            NumericFieldIndexView::FloatIndex(index) => {
                index.for_each_value(items, is_stopped, |tag, value| {
                    f(tag, OrderValue::Float(value))
                })
            }
        }
    }
}

/// Read-only abstraction over a per-key numeric index.
///
/// Implemented by [`NumericFieldIndexView`] over any pair of storage
/// backends, so the writable and read-only index hierarchies (and a
/// future `ReadOnlySegment`) share one order-by implementation.
///
/// Returned iterators borrow from `&self` — callers hold them within the
/// scope of the borrow.
pub trait NumericFieldIndexRead {
    /// Calls `f` with each ordering value of each item.
    fn for_each_ordering_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, OrderValue),
    ) -> OperationResult<()>;

    fn stream_range(
        &self,
        range: &RangeInterface,
    ) -> OperationResult<
        impl DoubleEndedIterator<Item = OperationResult<(OrderValue, PointOffsetType)>> + '_,
    >;

    /// Whether no point has several values. `false` too if the index cannot tell.
    fn has_single_values(&self) -> bool;
}

impl<'a, I, F> NumericFieldIndexRead for NumericFieldIndexView<'a, I, F>
where
    I: NumericIndexRead<IntPayloadType> + StreamRange<IntPayloadType>,
    F: NumericIndexRead<FloatPayloadType> + StreamRange<FloatPayloadType>,
{
    fn for_each_ordering_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, OrderValue),
    ) -> OperationResult<()> {
        NumericFieldIndexView::for_each_ordering_value(self, items, is_stopped, f)
    }

    fn stream_range(
        &self,
        range: &RangeInterface,
    ) -> OperationResult<
        impl DoubleEndedIterator<Item = OperationResult<(OrderValue, PointOffsetType)>> + '_,
    > {
        StreamRange::stream_range(self, range)
    }

    fn has_single_values(&self) -> bool {
        let max_values = match self {
            NumericFieldIndexView::IntIndex(index) => index.get_max_values_per_point(),
            NumericFieldIndexView::FloatIndex(index) => index.get_max_values_per_point(),
        };
        max_values <= 1
    }
}
