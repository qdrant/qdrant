//! The values a field condition rejects, as conditions an index can read postings for.
//!
//! A point that holds values, none of which a condition accepts, holds a value of the
//! conditions returned by [`rejected_values`]. Reading their postings, plus the points
//! without values, gives the points the condition rejects (see
//! [`materialize_plan`](super::materialize_plan)).

use crate::types::{
    AnyVariants, FieldCondition, Match, MatchAny, MatchExcept, MatchValue, Range, RangeInterface,
    ValueVariants,
};

/// Conditions whose postings together hold every point that has a value `condition`
/// rejects, and only such points: each value is accepted either by `condition` or by at
/// least one of the returned conditions, never by both.
///
/// `None` for a condition whose rejected values aren't a match or range an index reads
/// postings for: text, prefix, substring, geo, values count, `is_empty`, `is_null`, or a
/// condition combining several of these.
pub fn rejected_values(condition: &FieldCondition) -> Option<Vec<FieldCondition>> {
    let FieldCondition {
        key,
        r#match,
        range,
        geo_bounding_box,
        geo_radius,
        geo_polygon,
        values_count,
        is_empty,
        is_null,
    } = condition;
    if geo_bounding_box.is_some()
        || geo_radius.is_some()
        || geo_polygon.is_some()
        || values_count.is_some()
        || is_empty.is_some()
        || is_null.is_some()
    {
        return None;
    }
    match (r#match, range) {
        (Some(r#match), None) => rejected_match(r#match)
            .map(|r#match| vec![FieldCondition::new_match(key.clone(), r#match)]),
        (None, Some(range)) => {
            let ranges = match range {
                RangeInterface::Float(range) => {
                    if [range.lt, range.gt, range.gte, range.lte]
                        .iter()
                        .flatten()
                        .any(|bound| bound.0.is_nan())
                    {
                        return None;
                    }
                    rejected_range(range)?
                        .into_iter()
                        .map(RangeInterface::Float)
                        .collect::<Vec<_>>()
                }
                RangeInterface::DateTime(range) => rejected_range(range)?
                    .into_iter()
                    .map(RangeInterface::DateTime)
                    .collect(),
            };
            Some(
                ranges
                    .into_iter()
                    .map(|range| FieldCondition {
                        key: key.clone(),
                        r#match: None,
                        range: Some(range),
                        geo_bounding_box: None,
                        geo_radius: None,
                        geo_polygon: None,
                        values_count: None,
                        is_empty: None,
                        is_null: None,
                    })
                    .collect(),
            )
        }
        (None, None) | (Some(_), Some(_)) => None,
    }
}

/// The match accepting exactly the values `r#match` rejects.
fn rejected_match(r#match: &Match) -> Option<Match> {
    match r#match {
        Match::Value(MatchValue { value }) => Some(match value {
            ValueVariants::String(value) => Match::Except(MatchExcept {
                except: AnyVariants::Strings(std::iter::once(value.clone()).collect()),
            }),
            ValueVariants::Integer(value) => Match::Except(MatchExcept {
                except: AnyVariants::Integers(std::iter::once(*value).collect()),
            }),
            ValueVariants::Bool(value) => Match::Value(MatchValue {
                value: ValueVariants::Bool(!value),
            }),
        }),
        Match::Any(MatchAny { any }) => Some(Match::Except(MatchExcept {
            except: any.clone(),
        })),
        Match::Except(MatchExcept { except }) => Some(Match::Any(MatchAny {
            any: except.clone(),
        })),
        Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_) => None,
    }
}

/// Ranges holding exactly the values outside `range`: below its lower bound and above its
/// upper bound, as many as it has bounds.
///
/// `None` for a range with two lower or two upper bounds: an index reads only one of
/// them, so its complement isn't the index's complement.
fn rejected_range<T: Copy>(range: &Range<T>) -> Option<Vec<Range<T>>> {
    let Range { lt, gt, gte, lte } = *range;
    let below = match (gt, gte) {
        (Some(_), Some(_)) => return None,
        // Not above `gt`: at most `gt`.
        (Some(gt), None) => Some(Range {
            lt: None,
            gt: None,
            gte: None,
            lte: Some(gt),
        }),
        // Not at least `gte`: below `gte`.
        (None, Some(gte)) => Some(Range {
            lt: Some(gte),
            gt: None,
            gte: None,
            lte: None,
        }),
        (None, None) => None,
    };
    let above = match (lt, lte) {
        (Some(_), Some(_)) => return None,
        (Some(lt), None) => Some(Range {
            lt: None,
            gt: None,
            gte: Some(lt),
            lte: None,
        }),
        (None, Some(lte)) => Some(Range {
            lt: None,
            gt: Some(lte),
            gte: None,
            lte: None,
        }),
        (None, None) => None,
    };
    Some(below.into_iter().chain(above).collect())
}

#[cfg(test)]
mod tests {
    use ordered_float::OrderedFloat;

    use super::*;
    use crate::json_path::JsonPath;
    use crate::types::FloatPayloadType;

    fn float_range(range: Range<FloatPayloadType>) -> FieldCondition {
        FieldCondition::new_range(JsonPath::new("x"), range.map(OrderedFloat))
    }

    fn rejected_ranges(condition: &FieldCondition) -> Option<Vec<Range<FloatPayloadType>>> {
        Some(
            rejected_values(condition)?
                .into_iter()
                .map(|condition| match condition.range {
                    Some(RangeInterface::Float(range)) => range.map(|bound| bound.0),
                    other => panic!("not a float range: {other:?}"),
                })
                .collect(),
        )
    }

    /// Every value is accepted either by the range or by its rejected ranges, never both.
    #[test]
    fn rejected_ranges_partition_the_values() {
        let none = Range {
            lt: None,
            gt: None,
            gte: None,
            lte: None,
        };
        let ranges = [
            Range {
                gte: Some(2.0),
                ..none
            },
            Range {
                gt: Some(2.0),
                ..none
            },
            Range {
                lt: Some(2.0),
                ..none
            },
            Range {
                lte: Some(2.0),
                ..none
            },
            Range {
                gte: Some(1.5),
                lt: Some(4.0),
                ..none
            },
            Range {
                gt: Some(1.0),
                lte: Some(4.0),
                ..none
            },
            Range {
                gte: Some(5.0),
                lte: Some(1.0),
                ..none
            },
            none,
        ];
        for range in ranges {
            let rejected = rejected_ranges(&float_range(range)).unwrap();
            for value in [-1.0, 0.0, 1.0, 1.5, 2.0, 2.5, 4.0, 4.5, 5.0, 9.0] {
                let accepted = range.check_range(value);
                let rejecting = rejected.iter().any(|r| r.check_range(value));
                assert_ne!(accepted, rejecting, "{range:?} at {value}: {rejected:?}");
            }
        }
        // Two lower bounds: the index reads one of them only.
        assert!(
            rejected_ranges(&float_range(Range {
                gt: Some(1.0),
                gte: Some(2.0),
                ..none
            }))
            .is_none()
        );
        assert!(
            rejected_ranges(&float_range(Range {
                gte: Some(f64::NAN),
                ..none
            }))
            .is_none()
        );
    }

    #[test]
    fn rejected_matches_are_the_other_values() {
        let key = JsonPath::new("x");
        let cond = |r#match| FieldCondition::new_match(key.clone(), r#match);
        let strings =
            AnyVariants::Strings(["a".to_string(), "b".to_string()].into_iter().collect());
        let rejected = |condition: &FieldCondition| {
            let mut rejected = rejected_values(condition).unwrap();
            assert_eq!(rejected.len(), 1);
            rejected.pop().unwrap().r#match.unwrap()
        };
        assert_eq!(
            rejected(&cond(Match::new_any(strings.clone()))),
            Match::new_except(strings.clone()),
        );
        assert_eq!(
            rejected(&cond(Match::new_except(strings.clone()))),
            Match::new_any(strings),
        );
        assert_eq!(
            rejected(&cond(Match::new_value(ValueVariants::Integer(7)))),
            Match::new_except(AnyVariants::Integers([7].into_iter().collect())),
        );
        assert_eq!(
            rejected(&cond(Match::new_value(ValueVariants::Bool(true)))),
            Match::new_value(ValueVariants::Bool(false)),
        );
        assert!(rejected_values(&cond(Match::new_text("a"))).is_none());
        assert!(rejected_values(&cond(Match::new_prefix("a"))).is_none());
    }
}
