use std::iter;
use std::path::PathBuf;
use std::str::FromStr;

use blobstore::Blob;
use common::types::PointOffsetType;
use indexmap::IndexSet;
use uuid::Uuid;

use super::super::MapIndex;
use super::super::key::MapIndexKey;
use super::super::read_only::ReadOnlyMapIndex;
use super::super::read_ops::{MapConditionChecker, MapIndexRead};
use super::is_except;
use crate::common::Flusher;
use crate::common::operation_error::OperationResult;
use crate::index::UniversalReadExt;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndex, PayloadFieldIndexRead,
    PrimaryCondition,
};
use crate::index::query_estimator::combine_should_estimations;
use crate::index::query_optimization::except_plan::ExceptSizes;
use crate::index::query_optimization::point_set::PointSetContext;
use crate::index::query_optimization::point_sink::{PointSink, push_filtered};
use crate::types::{
    AnyVariants, FieldCondition, Match, MatchAny, MatchExcept, MatchValue, PayloadKeyType,
    UuidIntType, ValueVariants,
};

impl PayloadFieldIndex for MapIndex<UuidIntType> {
    fn wipe(self) -> OperationResult<()> {
        self.wipe()
    }

    fn flusher(&self) -> Flusher {
        MapIndex::flusher(self)
    }

    fn files(&self) -> Vec<PathBuf> {
        self.files()
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        self.immutable_files()
    }
}

impl PayloadFieldIndexRead for MapIndex<UuidIntType> {
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(MapIndexRead::get_indexed_points(self))
    }

    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        filter_impl(self, condition)
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        Ok(push_filtered(self.filter(condition)?, sink))
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        estimate_cardinality_impl(self, condition)
    }

    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        for_each_payload_block_impl(self, threshold, key, f)
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        Ok(condition_checker_impl(self, condition).map(ConditionCheckerEnum::MapUuidWritable))
    }

    fn except_checker<'a>(
        &'a self,
        condition: &FieldCondition,
        plan: &mut dyn FnMut(ExceptSizes) -> Option<PointSetContext>,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        if !is_except(condition) {
            return Ok(None);
        }
        let Some(checker) = condition_checker_impl(self, condition) else {
            return Ok(None);
        };
        Ok(checker
            .read_excluded(self.is_cold(), plan)?
            .map(ConditionCheckerEnum::MapUuidWritable))
    }
}

impl<S: UniversalReadExt> PayloadFieldIndexRead for ReadOnlyMapIndex<UuidIntType, S>
where
    Vec<<UuidIntType as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(MapIndexRead::get_indexed_points(self))
    }

    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        filter_impl(self, condition)
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        Ok(push_filtered(self.filter(condition)?, sink))
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        estimate_cardinality_impl(self, condition)
    }

    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        for_each_payload_block_impl(self, threshold, key, f)
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        Ok(condition_checker_impl(self, condition).map(S::condition_checker_map_uuid))
    }

    fn except_checker<'a>(
        &'a self,
        condition: &FieldCondition,
        plan: &mut dyn FnMut(ExceptSizes) -> Option<PointSetContext>,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        if !is_except(condition) {
            return Ok(None);
        }
        let Some(checker) = condition_checker_impl(self, condition) else {
            return Ok(None);
        };
        Ok(checker
            .read_excluded(self.is_cold(), plan)?
            .map(S::condition_checker_map_uuid))
    }
}

// Shared bodies for `MapIndex<UuidIntType>` and
// `ReadOnlyMapIndex<UuidIntType, S>`.

fn filter_impl<'a, T: MapIndexRead<'a, UuidIntType>>(
    index: &'a T,
    condition: &'a FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
    let result: Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>> = match &condition.r#match {
        Some(Match::Value(MatchValue { value })) => match value {
            ValueVariants::String(uuid_string) => {
                let Ok(uuid) = Uuid::from_str(uuid_string) else {
                    return Ok(None);
                };
                Some(index.get_iterator(&uuid.as_u128())?)
            }
            ValueVariants::Integer(_) => None,
            ValueVariants::Bool(_) => None,
        },
        Some(Match::Any(MatchAny { any: any_variant })) => match any_variant {
            AnyVariants::Strings(uuids_string) => {
                let Ok(uuids) = uuids_string
                    .iter()
                    .map(|uuid_string| Uuid::from_str(uuid_string).map(|x| x.as_u128()))
                    .collect::<Result<IndexSet<u128>, _>>()
                else {
                    return Ok(None);
                };

                Some(index.iter_for_values(uuids.into_iter())?)
            }
            AnyVariants::Integers(integers) => {
                if integers.is_empty() {
                    Some(Box::new(iter::empty()))
                } else {
                    None
                }
            }
        },
        Some(Match::Except(MatchExcept { except })) => match except {
            AnyVariants::Strings(uuids_string) => {
                let Ok(excluded_uuids) = uuids_string
                    .iter()
                    .map(|uuid_string| Uuid::from_str(uuid_string).map(|x| x.as_u128()))
                    .collect::<Result<IndexSet<u128>, _>>()
                else {
                    return Ok(None);
                };
                Some(index.except_set(&excluded_uuids)?)
            }
            AnyVariants::Integers(_) => None,
        },
        _ => None,
    };

    Ok(result)
}

fn estimate_cardinality_impl<'a, T: MapIndexRead<'a, UuidIntType>>(
    index: &'a T,
    condition: &FieldCondition,
) -> OperationResult<Option<CardinalityEstimation>> {
    Ok(match &condition.r#match {
        Some(Match::Value(MatchValue { value })) => match value {
            ValueVariants::String(uuid_string) => {
                let Some(uuid) = Uuid::from_str(uuid_string).ok() else {
                    return Ok(None);
                };
                let mut estimation = index.match_cardinality(&uuid.as_u128())?;
                estimation
                    .push_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone())));
                Some(estimation)
            }
            ValueVariants::Integer(_) => None,
            ValueVariants::Bool(_) => None,
        },
        Some(Match::Any(MatchAny { any: any_variant })) => match any_variant {
            AnyVariants::Strings(uuids_string) => {
                let uuids: Result<IndexSet<u128>, _> = uuids_string
                    .iter()
                    .map(|uuid_string| Uuid::from_str(uuid_string).map(|x| x.as_u128()))
                    .collect();

                let Some(uuids) = uuids.ok() else {
                    return Ok(None);
                };

                let mut estimations = Vec::with_capacity(uuids.len());
                index.count_for_values_batch(uuids.iter(), |count| {
                    estimations.push(CardinalityEstimation::exact(count.unwrap_or(0)));
                })?;
                let estimation = if estimations.is_empty() {
                    CardinalityEstimation::exact(0)
                } else {
                    combine_should_estimations(&estimations, index.get_indexed_points())
                };
                Some(
                    estimation.with_primary_clause(PrimaryCondition::Condition(Box::new(
                        condition.clone(),
                    ))),
                )
            }
            AnyVariants::Integers(integers) => {
                if integers.is_empty() {
                    Some(CardinalityEstimation::exact(0).with_primary_clause(
                        PrimaryCondition::Condition(Box::new(condition.clone())),
                    ))
                } else {
                    None
                }
            }
        },
        Some(Match::Except(MatchExcept { except })) => match except {
            AnyVariants::Strings(uuids_string) => {
                let uuids: Result<IndexSet<u128>, _> = uuids_string
                    .iter()
                    .map(|uuid_string| Uuid::from_str(uuid_string).map(|x| x.as_u128()))
                    .collect();

                let Some(excluded_uuids) = uuids.ok() else {
                    return Ok(None);
                };

                Some(index.except_cardinality(&excluded_uuids)?)
            }
            AnyVariants::Integers(_) => None,
        },
        _ => None,
    })
}

fn for_each_payload_block_impl<'a, T: MapIndexRead<'a, UuidIntType>>(
    index: &'a T,
    threshold: usize,
    key: PayloadKeyType,
    f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
) -> OperationResult<()> {
    index.for_each_value(|value| {
        let count = index.get_count_for_value(value)?.unwrap_or(0);
        if count >= threshold {
            f(PayloadBlockCondition {
                condition: FieldCondition::new_match(
                    key.clone(),
                    Uuid::from_u128(*value).to_string().into(),
                ),
                cardinality: count,
            })?;
        }
        Ok(())
    })
}

fn condition_checker_impl<'a, T: MapIndexRead<'a, UuidIntType> + 'a>(
    index: &'a T,
    condition: &FieldCondition,
) -> Option<MapConditionChecker<'a, UuidIntType, T>> {
    // Destructure explicitly (no `..`) so a new field added to
    // `FieldCondition` forces this method to be revisited.
    let FieldCondition {
        key: _,
        r#match,
        range: _,
        geo_radius: _,
        geo_bounding_box: _,
        geo_polygon: _,
        values_count: _,
        is_empty: _,
        is_null: _,
    } = condition;

    let cond_match = r#match.as_ref()?;
    match cond_match {
        Match::Value(MatchValue {
            value: ValueVariants::String(keyword),
        }) => {
            let uuid = Uuid::parse_str(keyword).map(|u| u.as_u128()).ok()?;
            Some(index.match_value_checker(uuid))
        }
        Match::Any(MatchAny {
            any: AnyVariants::Strings(list),
        }) => {
            let list = list
                .iter()
                .map(|s| Uuid::parse_str(s).map(|u| u.as_u128()).ok())
                .collect::<Option<IndexSet<_>>>()?;
            Some(index.match_any_checker(list, false))
        }
        Match::Except(MatchExcept {
            except: AnyVariants::Strings(list),
        }) => {
            let list = list
                .iter()
                .map(|s| Uuid::parse_str(s).map(|u| u.as_u128()).ok())
                .collect::<Option<IndexSet<_>>>()?;
            Some(index.match_any_checker(list, true))
        }
        // Conditions this index can't serve.
        Match::Value(MatchValue {
            value: ValueVariants::Integer(_) | ValueVariants::Bool(_),
        })
        | Match::Any(MatchAny {
            any: AnyVariants::Integers(_),
        })
        | Match::Except(MatchExcept {
            except: AnyVariants::Integers(_),
        })
        | Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_) => None,
    }
}
