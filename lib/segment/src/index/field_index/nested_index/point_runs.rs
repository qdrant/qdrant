//! The `(value, point)` order of a per-element numeric index, restored from its
//! `(value, element)` order without collecting the whole range.

use std::collections::VecDeque;

use common::types::PointOffsetType;

use super::{ElementMapRead, ElementOffsetType};
use crate::common::operation_error::OperationResult;
use crate::data_types::order_by::OrderValue;

type ValuePoint = (OrderValue, PointOffsetType);
type ValueElement = (OrderValue, ElementOffsetType);

/// The `(value, point)` pairs of `(value, element)` pairs sorted by value, in the order
/// and with the uniqueness of the flattened index: by value, then by point, each pair
/// once.
///
/// Requires `inner` to be sorted by value, as the `stream_range` of a numeric index is.
/// Only the order within a value may be arbitrary. A run of equal values is then complete
/// as soon as a different value is read, since no later pair can have its value again.
/// With pairs not sorted by value, a value could start a second run, and the result would
/// have repeated pairs out of order.
///
/// Within a value the elements come in element order, which is not point order, and a
/// point can have the value in several of its elements. So every run of equal values is
/// buffered, then sorted and deduplicated by point before it is yielded.
///
/// Each end buffers a run of its own. A run is always taken whole from the pairs neither
/// end has taken yet, which are a sorted, contiguous part of `inner` (the pairs held in
/// `front_next` and `back_next` included), so a value never ends up in both runs.
///
/// An error reading `inner` is yielded once, and ends the iteration.
pub(super) struct PointRuns<'a, I, M> {
    inner: I,
    element_map: &'a M,
    /// Read from the front of `inner` past the end of the front run
    front_next: Option<ValueElement>,
    /// Read from the back of `inner` past the start of the back run
    back_next: Option<ValueElement>,
    /// The run being yielded by `next`, sorted
    front: VecDeque<ValuePoint>,
    /// The run being yielded by `next_back`, sorted
    back: VecDeque<ValuePoint>,
    /// Whether reading `inner` failed, which ends the iteration
    failed: bool,
}

impl<'a, I, M> PointRuns<'a, I, M>
where
    I: DoubleEndedIterator<Item = OperationResult<ValueElement>>,
    M: ElementMapRead,
{
    pub(super) fn new(inner: I, element_map: &'a M) -> Self {
        Self {
            inner,
            element_map,
            front_next: None,
            back_next: None,
            front: VecDeque::new(),
            back: VecDeque::new(),
            failed: false,
        }
    }

    /// The first pair not taken by either end yet.
    fn pop_front_pair(&mut self) -> OperationResult<Option<ValueElement>> {
        if let Some(pair) = self.front_next.take() {
            return Ok(Some(pair));
        }
        if let Some(pair) = self.inner.next() {
            return pair.map(Some);
        }
        Ok(self.back_next.take())
    }

    /// The last pair not taken by either end yet.
    fn pop_back_pair(&mut self) -> OperationResult<Option<ValueElement>> {
        if let Some(pair) = self.back_next.take() {
            return Ok(Some(pair));
        }
        if let Some(pair) = self.inner.next_back() {
            return pair.map(Some);
        }
        Ok(self.front_next.take())
    }

    /// Fill `front` with the next run, `false` if there is none left.
    fn fill_front(&mut self) -> OperationResult<bool> {
        let Some((value, element)) = self.pop_front_pair()? else {
            return Ok(false);
        };
        let mut run = std::mem::take(&mut self.front);
        self.push(&mut run, value, element);
        while let Some((next_value, element)) = self.pop_front_pair()? {
            if next_value != value {
                self.front_next = Some((next_value, element));
                break;
            }
            self.push(&mut run, value, element);
        }
        self.front = sorted_by_point(run);
        Ok(true)
    }

    /// Fill `back` with the previous run, `false` if there is none left.
    fn fill_back(&mut self) -> OperationResult<bool> {
        let Some((value, element)) = self.pop_back_pair()? else {
            return Ok(false);
        };
        let mut run = std::mem::take(&mut self.back);
        self.push(&mut run, value, element);
        while let Some((next_value, element)) = self.pop_back_pair()? {
            if next_value != value {
                self.back_next = Some((next_value, element));
                break;
            }
            self.push(&mut run, value, element);
        }
        self.back = sorted_by_point(run);
        Ok(true)
    }

    /// Stop yielding after an error.
    fn fail(&mut self) {
        self.failed = true;
        self.front_next = None;
        self.back_next = None;
        self.front.clear();
        self.back.clear();
    }

    /// Add the point that owns `element`, if any.
    fn push(&self, run: &mut VecDeque<ValuePoint>, value: OrderValue, element: ElementOffsetType) {
        if let Some(point) = self.element_map.element_point(element) {
            run.push_back((value, point));
        }
    }
}

/// A run of equal values, sorted by point and with each point once.
fn sorted_by_point(run: VecDeque<ValuePoint>) -> VecDeque<ValuePoint> {
    let mut run = Vec::from(run);
    run.sort_unstable_by_key(|&(_, point)| point);
    run.dedup_by_key(|&mut (_, point)| point);
    VecDeque::from(run)
}

impl<I, M> Iterator for PointRuns<'_, I, M>
where
    I: DoubleEndedIterator<Item = OperationResult<ValueElement>>,
    M: ElementMapRead,
{
    type Item = OperationResult<ValuePoint>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            if let Some(item) = self.front.pop_front() {
                return Some(Ok(item));
            }
            match self.fill_front() {
                Ok(true) => {}
                // Only the back run is left
                Ok(false) => return self.back.pop_front().map(Ok),
                Err(err) => {
                    self.fail();
                    return Some(Err(err));
                }
            }
        }
    }
}

impl<I, M> DoubleEndedIterator for PointRuns<'_, I, M>
where
    I: DoubleEndedIterator<Item = OperationResult<ValueElement>>,
    M: ElementMapRead,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            if let Some(item) = self.back.pop_back() {
                return Some(Ok(item));
            }
            match self.fill_back() {
                Ok(true) => {}
                Ok(false) => return self.front.pop_back().map(Ok),
                Err(err) => {
                    self.fail();
                    return Some(Err(err));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::common::operation_error::OperationError;
    use crate::index::field_index::nested_index::{ElementMap, ElementMapBuilder};
    use crate::index::payload_config::IndexMutability;

    /// Any interleaving of `next` and `next_back` yields the sorted, deduplicated pairs.
    #[test]
    fn point_runs_match_sorted_pairs_from_both_ends() {
        let dir = tempfile::tempdir().unwrap();
        let mut rng = StdRng::seed_from_u64(5);

        let mut builder = ElementMapBuilder::default();
        for point in 0..50 {
            builder.add(point, rng.random_range(0..5)).unwrap();
        }
        let map = ElementMap::create(
            dir.path().join("map"),
            IndexMutability::Immutable,
            &builder,
            0,
            true,
        )
        .unwrap();

        for _ in 0..200 {
            // Few distinct values, so runs are long and points repeat within them
            let mut pairs: Vec<(OrderValue, ElementOffsetType)> = (0..map.elements_count())
                .filter_map(|element| {
                    let value = OrderValue::Int(rng.random_range(0..6));
                    rng.random_bool(0.7)
                        .then_some((value, element as ElementOffsetType))
                })
                .collect();
            pairs.sort_by_key(|&(value, _)| value);

            let mut expected: Vec<ValuePoint> = pairs
                .iter()
                .filter_map(|&(value, element)| Some((value, map.element_point(element)?)))
                .collect();
            expected.sort_unstable();
            expected.dedup();

            let mut runs = PointRuns::new(pairs.into_iter().map(Ok), &map);
            let mut front = Vec::new();
            let mut back = Vec::new();
            loop {
                let item = if rng.random_bool(0.5) {
                    runs.next().map(|item| front.push(item.unwrap()))
                } else {
                    runs.next_back().map(|item| back.push(item.unwrap()))
                };
                if item.is_none() {
                    break;
                }
            }
            assert!(runs.next().is_none());
            back.reverse();
            front.extend(back);
            assert_eq!(front, expected);
        }
    }

    /// An error reading the pairs is yielded once, then the iteration ends.
    #[test]
    fn point_runs_end_after_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut builder = ElementMapBuilder::default();
        for point in 0..4 {
            builder.add(point, 1).unwrap();
        }
        let map = ElementMap::create(
            dir.path().join("map"),
            IndexMutability::Immutable,
            &builder,
            0,
            true,
        )
        .unwrap();

        let pairs = vec![
            Ok((OrderValue::Int(1), 0)),
            Err(OperationError::service_error("read failed")),
            Ok((OrderValue::Int(2), 1)),
            Ok((OrderValue::Int(3), 2)),
        ];
        let mut runs = PointRuns::new(pairs.into_iter(), &map);
        // The run of value 1 isn't complete until the pair after it is read
        assert!(runs.next().unwrap().is_err());
        assert!(runs.next().is_none());
        assert!(runs.next_back().is_none());
    }
}
