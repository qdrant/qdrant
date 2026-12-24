//! The form of a filter that is the cheapest to list.

use super::estimates::Estimates;
use crate::common::operation_error::OperationResult;
use crate::index::PayloadIndexRead;
use crate::index::field_index::numeric_index::NumericFieldIndexRead as _;
use crate::types::{
    Condition, FieldCondition, Filter, IsEmptyCondition, MinShould, PayloadField, Range,
    RangeInterface,
};

/// `filter` with every range that more than half of the `points` pass turned into what lies
/// outside of it: the list of those is shorter, and says the same.
pub(super) fn listed_form(
    estimates: &Estimates<'_, impl PayloadIndexRead>,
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
                    Ok(outside(estimates, field, points)?.unwrap_or_else(|| condition.clone()))
                }
                Condition::Filter(filter) => {
                    Ok(Condition::Filter(listed_form(estimates, filter, points)?))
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
    estimates: &Estimates<'_, impl PayloadIndexRead>,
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
    let index = estimates.index;
    let one_value_each = index
        .numeric_index_for(key)
        .is_some_and(|index| index.has_single_values())
        && index.indexed_points(key)? == points;
    if !one_value_each || estimates.of_field(condition)?.exp <= points / 2 {
        return Ok(None);
    }
    let parts: Vec<RangeInterface> = match range {
        RangeInterface::Float(range) => beyond(range).map(RangeInterface::Float).collect(),
        RangeInterface::DateTime(range) => beyond(range).map(RangeInterface::DateTime).collect(),
    };
    let mut must_not: Vec<Condition> = parts
        .into_iter()
        .map(|range| {
            let mut outside = condition.clone();
            outside.range = Some(range);
            Condition::Field(outside)
        })
        .collect();
    // The index may still count deleted points, and so hide that others have no value. Which ones
    // is known in RAM
    must_not.push(Condition::IsEmpty(IsEmptyCondition {
        is_empty: PayloadField { key: key.clone() },
    }));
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
