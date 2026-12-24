use std::sync::atomic::AtomicBool;

use common::types::PointOffsetType;
use common::universal_io::UserData;
use itertools::Either;

use super::point_runs::PointRuns;
use super::{ElementMap, ElementMapRead};
use crate::common::operation_error::OperationResult;
use crate::data_types::order_by::OrderValue;
use crate::index::field_index::numeric_index::{NumericFieldIndex, NumericFieldIndexRead};
use crate::types::RangeInterface;

/// Order-by view of a per-element numeric index, over points.
///
/// `inner` is the numeric view of the inner index, keyed by the offsets of `element_map`.
pub struct NestedNumericView<'a, N, M> {
    inner: N,
    element_map: &'a M,
}

impl<'a, N, M> NestedNumericView<'a, N, M> {
    pub fn new(inner: N, element_map: &'a M) -> Self {
        Self { inner, element_map }
    }
}

impl<N: NumericFieldIndexRead, M: ElementMapRead> NumericFieldIndexRead
    for NestedNumericView<'_, N, M>
{
    fn for_each_ordering_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, OrderValue),
    ) -> OperationResult<()> {
        let elements = items.flat_map(|(tag, idx)| {
            let elements = self.element_map.point_elements(idx);
            elements.map(move |element| (tag, element))
        });
        self.inner.for_each_ordering_value(elements, is_stopped, f)
    }

    fn stream_range(
        &self,
        range: &RangeInterface,
    ) -> OperationResult<
        impl DoubleEndedIterator<Item = OperationResult<(OrderValue, PointOffsetType)>> + '_,
    > {
        Ok(PointRuns::new(
            self.inner.stream_range(range)?,
            self.element_map,
        ))
    }

    fn has_single_values(&self) -> bool {
        // The inner index knows the values of an element, not how many elements a point has
        false
    }
}

/// Order-by view of any field index: a flattened one, or a per-element one.
///
/// `N` is the numeric view of a flattened index, `M` the element map of a per-element
/// one. The defaults are those of writable segments.
pub enum NumericView<'a, N = NumericFieldIndex<'a>, M = ElementMap> {
    Plain(N),
    Nested(NestedNumericView<'a, N, M>),
}

impl<N: NumericFieldIndexRead, M: ElementMapRead> NumericFieldIndexRead for NumericView<'_, N, M> {
    fn for_each_ordering_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, OrderValue),
    ) -> OperationResult<()> {
        match self {
            NumericView::Plain(index) => index.for_each_ordering_value(items, is_stopped, f),
            NumericView::Nested(index) => index.for_each_ordering_value(items, is_stopped, f),
        }
    }

    fn stream_range(
        &self,
        range: &RangeInterface,
    ) -> OperationResult<
        impl DoubleEndedIterator<Item = OperationResult<(OrderValue, PointOffsetType)>> + '_,
    > {
        Ok(match self {
            NumericView::Plain(index) => {
                Either::Left(NumericFieldIndexRead::stream_range(index, range)?)
            }
            NumericView::Nested(index) => Either::Right(index.stream_range(range)?),
        })
    }

    fn has_single_values(&self) -> bool {
        match self {
            NumericView::Plain(index) => index.has_single_values(),
            NumericView::Nested(index) => index.has_single_values(),
        }
    }
}
