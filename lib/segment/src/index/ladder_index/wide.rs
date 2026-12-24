//! Filters that leave many points: where their answers come from.
//!
//! The payload index answers such a filter in one of two ways. It can list the points of every
//! condition, after which any point is checked in RAM, and the search knows how many points of the
//! filter each cell holds. Or it is asked about single candidates, two reads for each, whatever the
//! size of the base. A search takes the cheaper way. The second one goes by the share of all points
//! that pass; when fewer of the candidates near the query do, the points are listed after all.

use std::cell::OnceCell;

use ahash::AHashSet;

use super::env::WideAnswers;
use super::matching::{expected_to_ask, first_batch};
use super::search::REQUEST_BYTES;
use crate::common::operation_error::OperationResult;
use crate::index::PayloadIndexRead;
use crate::index::field_index::CardinalityEstimation;
use crate::index::field_index::numeric_index::NumericFieldIndexRead as _;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::types::{
    Condition, FieldCondition, Filter, MinShould, PayloadKeyType, Range, RangeInterface,
};

/// What the index reads for a point of a range (its value and offset), of a value (its offset) and
/// of a place on the map (its geohash, the range of its offsets, and the offset).
const RANGE_ENTRY_BYTES: usize = 16;
const VALUE_ENTRY_BYTES: usize = 4;
const PLACE_ENTRY_BYTES: usize = 20;

/// Reads to check a candidate by a condition: where its values are, and the values.
const READS_PER_CHECK: usize = 2;

/// Candidates are asked about if that is so many times cheaper than the lists: they may have to
/// be read after all.
const ASKING_MARGIN: f64 = 2.0;

/// How the points of a filter get known.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Reach {
    /// Every condition is answered from RAM or has a list. The bytes of the lists on storage.
    Listed(usize),
    /// Some condition is only answered point by point.
    ByPoint,
}

/// A filter that leaves many points, and what is known of them.
pub(super) struct WideFilter<'a, P> {
    index: &'a P,
    /// The filter in the form that is the cheapest to list.
    listed_form: &'a Filter,
    reach: Reach,
    /// Conditions on fields, and the candidates a search looks for.
    fields: usize,
    wanted: usize,
    /// Checks any point in RAM, once the lists are read.
    known: OnceCell<OptimizedFilter<'a>>,
    /// Checks candidates by the index; `None` when the lists are cheaper.
    asked: Option<OptimizedFilter<'a>>,
}

impl<'a, P: PayloadIndexRead> WideFilter<'a, P> {
    /// `listed_form` is the [`listed_form`] of `filter`. A search is about to look for `wanted`
    /// candidates that pass, and about the share `passing` of all points does.
    pub(super) fn new(
        index: &'a P,
        filter: &'a Filter,
        listed_form: &'a Filter,
        wanted: usize,
        passing: f64,
        answers: WideAnswers,
    ) -> OperationResult<Self> {
        let indexed: AHashSet<PayloadKeyType> = index.indexed_fields().into_keys().collect();
        let mut fields = 0usize;
        let reach = reach(index, &indexed, listed_form, &mut fields)?;
        let by_point = index.filter_context(filter)?;
        let known = OnceCell::new();
        let asked = match reach {
            Reach::Listed(_) if !by_point.reads_cold_index() => {
                // All of it is in RAM already
                let _ = known.set(by_point);
                None
            }
            Reach::Listed(list_bytes) => {
                let ask = match answers {
                    WideAnswers::Cheapest => asking(wanted, fields, passing) < list_bytes as f64,
                    WideAnswers::Listed => false,
                    WideAnswers::Asked => true,
                };
                ask.then_some(by_point)
            }
            Reach::ByPoint => Some(by_point),
        };
        Ok(Self {
            index,
            listed_form,
            reach,
            fields,
            wanted,
            known,
            asked,
        })
    }

    /// The filter to ask about candidates, if that is the way to begin with.
    pub(super) fn asked(&self) -> Option<&OptimizedFilter<'a>> {
        // What an earlier query had to list is free for the next one
        self.asked.as_ref().filter(|_| self.known.get().is_none())
    }

    /// Whether every condition has a list, see [`Self::known`].
    pub(super) fn can_list(&self) -> bool {
        match self.reach {
            Reach::Listed(_) => true,
            Reach::ByPoint => false,
        }
    }

    /// Whether it takes less than the lists to ask about candidates once more, now that the share
    /// `passing` of those around the query is known to pass.
    pub(super) fn is_cheaper_to_ask(&self, passing: f64) -> bool {
        match self.reach {
            Reach::Listed(list_bytes) => {
                passing > 0.0 && asking(self.wanted, self.fields, passing) < list_bytes as f64
            }
            Reach::ByPoint => true,
        }
    }

    /// The filter that checks any point in RAM. The first call reads the lists. `None` if some
    /// condition has none.
    pub(super) fn known(&self) -> OperationResult<Option<&OptimizedFilter<'a>>> {
        if !self.can_list() {
            return Ok(None);
        }
        if self.known.get().is_none() {
            let filter = self
                .index
                .filter_context_for_serial_checks(self.listed_form)?;
            let _ = self.known.set(filter);
        }
        Ok(self.known.get())
    }
}

/// The price of asking about candidates by conditions on `fields`, in bytes read: until `wanted`
/// pass, when the share `passing` of them does.
fn asking(wanted: usize, fields: usize, passing: f64) -> f64 {
    let checks = first_batch(wanted, passing) * fields.max(1);
    (checks * READS_PER_CHECK * REQUEST_BYTES) as f64 * ASKING_MARGIN
}

/// Whether a list of the points of `filter` takes more than asking about candidates does. Some
/// conditions have no lists, and the index checks every point that may match, two reads for each:
/// that is how it counts the values of a field.
///
/// A search looks for `wanted` candidates that pass, as about the share `passing` of the `points`
/// does.
pub(super) fn is_dear_to_list(
    index: &impl PayloadIndexRead,
    filter: &Filter,
    cardinality: &CardinalityEstimation,
    points: usize,
    wanted: usize,
    passing: f64,
) -> OperationResult<bool> {
    let indexed: AHashSet<PayloadKeyType> = index.indexed_fields().into_keys().collect();
    match reach(index, &indexed, filter, &mut 0)? {
        Reach::Listed(_) => Ok(false),
        Reach::ByPoint => {
            let checks = if cardinality.primary_clauses.is_empty() {
                points
            } else {
                cardinality
                    .primary_clauses
                    .iter()
                    .map(|clause| clause.exp)
                    .sum()
            };
            Ok(checks > expected_to_ask(wanted, passing)
                && index.filter_context(filter)?.reads_cold_index())
        }
    }
}

/// Every condition of `filter`, not looking into nested filters.
fn conditions(filter: &Filter) -> impl Iterator<Item = &Condition> {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let min_should = min_should.as_ref().map(
        |MinShould {
             conditions,
             min_count: _,
         }| conditions,
    );
    [
        should.as_ref(),
        min_should,
        must.as_ref(),
        must_not.as_ref(),
    ]
    .into_iter()
    .flatten()
    .flatten()
}

/// Points expected to pass `condition` alone.
fn expected_points(
    index: &impl PayloadIndexRead,
    condition: &FieldCondition,
) -> OperationResult<usize> {
    let filter = Filter::new_must(Condition::Field(condition.clone()));
    Ok(index.estimate_cardinality(&filter)?.exp)
}

/// How the points of `filter` get known. Adds the conditions on fields to `fields`.
fn reach(
    index: &impl PayloadIndexRead,
    indexed: &AHashSet<PayloadKeyType>,
    filter: &Filter,
    fields: &mut usize,
) -> OperationResult<Reach> {
    let mut bytes = 0usize;
    for condition in conditions(filter) {
        let of_condition = match condition {
            Condition::Field(condition) => {
                *fields += 1;
                if indexed.contains(&condition.key) {
                    reach_of_field(index, condition)?
                } else {
                    Reach::ByPoint
                }
            }
            Condition::Filter(filter) => reach(index, indexed, filter, fields)?,
            // An index of such points comes with any other one of the field, in RAM
            Condition::IsEmpty(condition) if indexed.contains(&condition.is_empty.key) => {
                Reach::Listed(0)
            }
            Condition::IsNull(condition) if indexed.contains(&condition.is_null.key) => {
                Reach::Listed(0)
            }
            Condition::IsEmpty(_) | Condition::IsNull(_) => Reach::ByPoint,
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => Reach::Listed(0),
            // The external id of every point, or the elements of an array
            Condition::Slice(_) | Condition::Nested(_) => Reach::ByPoint,
        };
        match of_condition {
            Reach::Listed(more) => bytes += more,
            Reach::ByPoint => return Ok(Reach::ByPoint),
        }
    }
    Ok(Reach::Listed(bytes))
}

fn reach_of_field(
    index: &impl PayloadIndexRead,
    condition: &FieldCondition,
) -> OperationResult<Reach> {
    let FieldCondition {
        key: _,
        r#match,
        range,
        geo_bounding_box,
        geo_radius,
        geo_polygon,
        values_count,
        is_empty,
        is_null,
    } = condition;
    if values_count.is_some() {
        return Ok(Reach::ByPoint);
    }
    let by_place = geo_bounding_box.is_some() || geo_radius.is_some() || geo_polygon.is_some();
    let entry_bytes = match (r#match, range) {
        (None, None) if by_place => PLACE_ENTRY_BYTES,
        (_, Some(_)) => RANGE_ENTRY_BYTES,
        (Some(_), None) => VALUE_ENTRY_BYTES,
        (None, None) if is_empty.is_some() || is_null.is_some() => return Ok(Reach::Listed(0)),
        (None, None) => return Ok(Reach::ByPoint),
    };
    Ok(Reach::Listed(
        expected_points(index, condition)?.saturating_mul(entry_bytes),
    ))
}

/// `filter` with every range that more than half of the `points` pass turned into what lies
/// outside of it: the list of those is shorter, and says the same.
pub(super) fn listed_form(
    index: &impl PayloadIndexRead,
    filter: &Filter,
    points: usize,
) -> OperationResult<Filter> {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let all = |conditions: &Vec<Condition>| -> OperationResult<Vec<Condition>> {
        conditions
            .iter()
            .map(|condition| match condition {
                Condition::Field(field) => {
                    Ok(outside(index, field, points)?.unwrap_or_else(|| condition.clone()))
                }
                Condition::Filter(filter) => {
                    Ok(Condition::Filter(listed_form(index, filter, points)?))
                }
                Condition::IsEmpty(_)
                | Condition::IsNull(_)
                | Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::Nested(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => Ok(condition.clone()),
            })
            .collect()
    };
    Ok(Filter {
        should: should.as_ref().map(all).transpose()?,
        min_should: match min_should {
            Some(MinShould {
                conditions,
                min_count,
            }) => Some(MinShould {
                conditions: all(conditions)?,
                min_count: *min_count,
            }),
            None => None,
        },
        must: must.as_ref().map(all).transpose()?,
        must_not: must_not.as_ref().map(all).transpose()?,
    })
}

/// A range that most of the `points` pass, as a filter against the values outside of it. `None`
/// if it is another condition, a narrow one, or if some point has no value or several: such a point
/// can be both in the range and outside of it, or neither.
fn outside(
    index: &impl PayloadIndexRead,
    condition: &FieldCondition,
    points: usize,
) -> OperationResult<Option<Condition>> {
    let FieldCondition {
        key,
        r#match: None,
        range: Some(range),
        geo_bounding_box: None,
        geo_radius: None,
        geo_polygon: None,
        values_count: None,
        is_empty: None,
        is_null: None,
    } = condition
    else {
        return Ok(None);
    };
    let one_value_each = index
        .numeric_index_for(key)
        .is_some_and(|index| index.has_single_values())
        && index.indexed_points(key)? == points;
    if !one_value_each || expected_points(index, condition)? <= points / 2 {
        return Ok(None);
    }
    let parts: Vec<RangeInterface> = match range {
        RangeInterface::Float(range) => beyond(range).map(RangeInterface::Float).collect(),
        RangeInterface::DateTime(range) => beyond(range).map(RangeInterface::DateTime).collect(),
    };
    let must_not = parts
        .into_iter()
        .map(|range| {
            let mut outside = condition.clone();
            outside.range = Some(range);
            Condition::Field(outside)
        })
        .collect();
    Ok(Some(Condition::Filter(Filter {
        should: None,
        min_should: None,
        must: None,
        must_not: Some(must_not),
    })))
}

/// The values that each bound of `range` keeps out.
fn beyond<T: Copy>(range: &Range<T>) -> impl Iterator<Item = Range<T>> + use<T> {
    let Range { lt, gt, gte, lte } = *range;
    let none = Range {
        lt: None,
        gt: None,
        gte: None,
        lte: None,
    };
    [
        lt.map(|bound| Range {
            gte: Some(bound),
            ..none
        }),
        gt.map(|bound| Range {
            lte: Some(bound),
            ..none
        }),
        gte.map(|bound| Range {
            lt: Some(bound),
            ..none
        }),
        lte.map(|bound| Range {
            gt: Some(bound),
            ..none
        }),
    ]
    .into_iter()
    .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_in_a_range_or_beyond_a_bound() {
        let bounds = [None, Some(2), Some(5)];
        for lt in bounds {
            for gt in bounds {
                for gte in bounds {
                    for lte in bounds {
                        let range = Range { lt, gt, gte, lte };
                        for value in 0..8 {
                            let within = |range: &Range<i32>| {
                                range.lt.is_none_or(|bound| value < bound)
                                    && range.gt.is_none_or(|bound| value > bound)
                                    && range.gte.is_none_or(|bound| value >= bound)
                                    && range.lte.is_none_or(|bound| value <= bound)
                            };
                            let beyond = beyond(&range).any(|range| within(&range));
                            assert_ne!(within(&range), beyond, "{value} in {range:?}");
                        }
                    }
                }
            }
        }
    }
}
