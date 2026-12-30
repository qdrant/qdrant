use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ahash::{AHashMap, AHashSet};
use atomic_refcell::AtomicRefCell;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select, default_check_batched};
use common::generic_consts::AccessPattern;
use common::iterator_ext::IteratorExt;
use common::types::{DeferredBehavior, PointOffsetType, ScoreType, ScoredPointOffset};
use fs_err as fs;
use schemars::_serde_json::Value;

use super::field_index::FieldIndex;
use super::payload_config::PayloadFieldSchemaWithIndexType;
use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::query_context::{TextFieldStats, TextQueryContext};
use crate::id_tracker::{IdTrackerEnum, IdTrackerRead};
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::facet_index::FacetIndexEnum;
use crate::index::field_index::full_text_index::{Bm25Accept, Bm25Params};
use crate::index::field_index::numeric_index::{NumericFieldIndex, NumericFieldIndexRead};
use crate::index::field_index::{CardinalityEstimation, FacetIndex, PayloadBlockCondition};
use crate::index::payload_config::PayloadConfig;
use crate::index::query_optimization::filter_io::FilterIo;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::index::query_optimization::rescore_formula::FormulaScorer;
use crate::index::query_optimization::rescore_formula::parsed_formula::ParsedFormula;
use crate::index::{BuildIndexResult, FilterCandidates, PayloadIndex, PayloadIndexRead};
use crate::json_path::JsonPath;
use crate::payload_storage::query_checker::SimpleConditionChecker;
use crate::telemetry::PayloadIndexTelemetry;
use crate::types::{
    Condition, Filter, Payload, PayloadFieldSchema, PayloadKeyType, PayloadKeyTypeRef,
};

/// Implementation of `PayloadIndex` which does not really indexes anything.
///
/// Used for small segments, which are easier to keep simple for faster updates,
/// rather than spend time for index re-building
pub struct PlainPayloadIndex {
    condition_checker: Arc<SimpleConditionChecker>,
    id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
    config: PayloadConfig,
    path: PathBuf,
}

impl PlainPayloadIndex {
    fn config_path(&self) -> PathBuf {
        PayloadConfig::get_config_path(&self.path)
    }

    fn save_config(&self) -> OperationResult<()> {
        let config_path = self.config_path();
        self.config.save(&config_path)
    }

    pub fn open(
        condition_checker: Arc<SimpleConditionChecker>,
        id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
        path: &Path,
    ) -> OperationResult<Self> {
        fs::create_dir_all(path)?;
        let config_path = PayloadConfig::get_config_path(path);
        let config = if config_path.exists() {
            PayloadConfig::load(&config_path)?
        } else {
            PayloadConfig::default()
        };

        let index = PlainPayloadIndex {
            condition_checker,
            id_tracker,
            config,
            path: path.to_owned(),
        };

        if !index.config_path().exists() {
            index.save_config()?;
        }

        Ok(index)
    }
}

impl PayloadIndexRead for PlainPayloadIndex {
    fn indexed_fields(&self) -> HashMap<PayloadKeyType, PayloadFieldSchema> {
        self.config.indices.to_schemas()
    }

    fn estimate_cardinality(&self, _query: &Filter) -> OperationResult<CardinalityEstimation> {
        let available_points = self.id_tracker.borrow().available_point_count();
        Ok(CardinalityEstimation {
            primary_clauses: vec![],
            min: 0,
            exp: available_points / 2,
            max: available_points,
        })
    }

    fn materialization_cost(&self, _estimation: &CardinalityEstimation) -> OperationResult<usize> {
        // No primary clauses: every point is a candidate
        Ok(self.id_tracker.borrow().available_point_count())
    }

    fn filter_io(&self, _filter: &Filter, _estimation: &CardinalityEstimation) -> Option<FilterIo> {
        // No field indexes: checks read the payload storage, which isn't priced as cold
        None
    }

    /// Forward to non nested implementation.
    fn estimate_nested_cardinality(
        &self,
        query: &Filter,
        _nested_path: &JsonPath,
    ) -> OperationResult<CardinalityEstimation> {
        self.estimate_cardinality(query)
    }

    fn query_points(
        &self,
        filter: &Filter,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<PointOffsetType>> {
        let filter_context = self.filter_context(filter)?;
        let id_tracker = self.id_tracker.borrow();
        let point_mappings = id_tracker.point_mappings();
        let all_points_iter = point_mappings.iter_internal_visible();
        all_points_iter
            .stop_if(is_stopped)
            .try_filter(|id| filter_context.check(*id))
            .collect()
    }

    fn indexed_points(&self, _field: PayloadKeyTypeRef) -> OperationResult<usize> {
        Ok(0) // No points are indexed in the plain index
    }

    fn filter_context<'a>(&'a self, filter: &'a Filter) -> OperationResult<OptimizedFilter<'a>> {
        Ok(OptimizedFilter::from_checker(ConditionCheckerEnum::Plain(
            PlainFilterContext {
                filter,
                condition_checker: self.condition_checker.clone(),
            },
        )))
    }

    fn filter_context_for_serial_checks<'a>(
        &'a self,
        filter: &'a Filter,
    ) -> OperationResult<OptimizedFilter<'a>> {
        // No field indexes, so no posting lists to read up front.
        self.filter_context(filter)
    }

    fn lazy_checks_hit_disk(&self, filter: &Filter) -> bool {
        self.condition_checker.payload_is_cold() && filter_reads_payload(filter)
    }

    fn for_each_payload_block(
        &self,
        _field: PayloadKeyTypeRef,
        _threshold: usize,
        _f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        // No blocks for un-indexed payload
        Ok(())
    }

    fn get_payload(&self, _point_id: PointOffsetType) -> OperationResult<Payload> {
        unreachable!()
    }

    fn get_payload_sequential(&self, _point_id: PointOffsetType) -> OperationResult<Payload> {
        unreachable!()
    }

    fn read_payloads<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        _point_ids: impl Iterator<Item = (U, PointOffsetType)>,
        _callback: impl FnMut(U, Payload) -> OperationResult<()>,
    ) -> OperationResult<()> {
        unimplemented!()
    }

    fn read_payloads_raw<P: AccessPattern, U: common::universal_io::UserData>(
        &self,
        _point_ids: impl Iterator<Item = (U, PointOffsetType)>,
        _callback: impl FnMut(U, Option<&[u8]>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        unimplemented!()
    }

    fn numeric_index_for(&self, _key: &PayloadKeyType) -> Option<impl NumericFieldIndexRead + '_> {
        // Plain index has no field indexes; the type tag is just a placeholder.
        None::<NumericFieldIndex<'_>>
    }

    fn facet_index_for(&self, _key: &JsonPath) -> Option<impl FacetIndex + '_> {
        // Plain index has no field indexes; the type tag is just a placeholder.
        None::<FacetIndexEnum<'_>>
    }

    fn fill_text_statistics(
        &self,
        _field: PayloadKeyTypeRef,
        _stats: &mut TextFieldStats,
        _is_stopped: &AtomicBool,
    ) -> OperationResult<()> {
        // Plain index has no field indexes, so no text statistics either.
        Ok(())
    }

    fn score_bm25(
        &self,
        _field: PayloadKeyTypeRef,
        _terms: &[String],
        _context: &TextQueryContext<'_>,
        _params: Bm25Params,
        _accept: &Bm25Accept<'_, '_>,
        _limit: usize,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        // Plain index has no text index to score with.
        Ok(Vec::new())
    }

    fn get_telemetry_data(&self) -> OperationResult<Vec<PayloadIndexTelemetry>> {
        // Plain index has no field indexes to report telemetry for.
        Ok(Vec::new())
    }

    fn formula_scorer<'q>(
        &'q self,
        _parsed_formula: &'q ParsedFormula,
        _prefetches_scores: &'q [AHashMap<PointOffsetType, ScoreType>],
        _queried_points: &AHashSet<PointOffsetType>,
    ) -> OperationResult<FormulaScorer<'q>> {
        Err(OperationError::service_error(
            "Formula scoring is not supported by PlainPayloadIndex",
        ))
    }

    fn iter_filtered_points_first<'a>(
        &'a self,
        filter: &'a Filter,
        _query_cardinality: &'a CardinalityEstimation,
        is_stopped: &'a AtomicBool,
        deferred_behavior: DeferredBehavior,
        first: Option<usize>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        let filter_context = self.filter_context(filter)?;
        // `self.id_tracker` is an `Arc<AtomicRefCell<_>>`, so the mapping borrow is
        // local; collect eagerly to detach the iterator from the borrow.
        let matched: Vec<PointOffsetType> = self
            .id_tracker
            .borrow()
            .point_mappings()
            .iter_internal_with_behavior(deferred_behavior)
            .stop_if(is_stopped)
            .try_filter(|id| filter_context.check(*id))
            .take(first.unwrap_or(usize::MAX))
            .collect::<OperationResult<_>>()?;
        Ok(matched.into_iter())
    }

    fn filter_candidates(
        &self,
        _filter: &Filter,
        _query_cardinality: &CardinalityEstimation,
        _max_points: usize,
        _is_stopped: &AtomicBool,
        _deferred_behavior: DeferredBehavior,
    ) -> OperationResult<Option<FilterCandidates>> {
        // No field indexes, so no primary clauses
        Ok(None)
    }
}

impl PayloadIndex for PlainPayloadIndex {
    fn build_index(
        &self,
        _field: PayloadKeyTypeRef,
        _payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<BuildIndexResult> {
        Ok(BuildIndexResult::AlreadyBuilt) // No index to build
    }

    fn apply_index(
        &mut self,
        field: PayloadKeyType,
        payload_schema: PayloadFieldSchema,
        field_index: Vec<FieldIndex>,
    ) -> OperationResult<()> {
        let new_schema = PayloadFieldSchemaWithIndexType::new(
            payload_schema,
            field_index
                .iter()
                .map(|i| i.get_full_index_type())
                .collect(),
        );

        let prev_schema = self.config.indices.insert(field, new_schema.clone());

        if let Some(prev_schema) = prev_schema {
            // the field is already present with the same schema, no need to save the config
            if prev_schema == new_schema {
                return Ok(());
            }
        }
        self.save_config()?;

        Ok(())
    }

    fn set_indexed(
        &mut self,
        field: PayloadKeyTypeRef,
        payload_schema: impl Into<PayloadFieldSchema>,
    ) -> OperationResult<()> {
        // No need to build index, just set the field as indexed
        self.apply_index(field.clone(), payload_schema.into(), vec![])
    }

    fn drop_index(&mut self, field: PayloadKeyTypeRef) -> OperationResult<bool> {
        let is_removed = self.config.indices.remove(field).is_some();
        self.save_config()?;
        Ok(is_removed)
    }

    fn drop_index_if_incompatible(
        &mut self,
        field: PayloadKeyTypeRef,
        _new_payload_schema: &PayloadFieldSchema,
    ) -> OperationResult<bool> {
        // Just always drop the index, as we don't have any indexes
        self.drop_index(field)
    }

    fn overwrite_payload(
        &mut self,
        _point_id: PointOffsetType,
        _payload: &Payload,
    ) -> OperationResult<()> {
        unreachable!()
    }

    fn set_payload(
        &mut self,
        _point_id: PointOffsetType,
        _payload: &Payload,
        _key: &Option<JsonPath>,
    ) -> OperationResult<()> {
        unreachable!()
    }

    fn delete_payload(
        &mut self,
        _point_id: PointOffsetType,
        _key: PayloadKeyTypeRef,
    ) -> OperationResult<Vec<Value>> {
        unreachable!()
    }

    fn clear_payload(&mut self, _point_id: PointOffsetType) -> OperationResult<()> {
        unreachable!()
    }

    fn flusher(&self) -> Flusher {
        unreachable!()
    }

    fn files(&self) -> Vec<PathBuf> {
        vec![self.config_path()]
    }
}

pub struct PlainFilterContext<'a> {
    condition_checker: Arc<SimpleConditionChecker>,
    filter: &'a Filter,
}

impl ConditionChecker for PlainFilterContext<'_> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        Ok(self.condition_checker.check(point_id, self.filter))
    }

    fn check_batched<K>(&self, ids: &mut [K], select: Select, rest: Rest) -> OperationResult<usize>
    where
        K: CheckItem,
    {
        default_check_batched(ids, select, rest, |id| self.check(id))
    }
}

/// Whether checking `filter` through `PlainPayloadIndex` reads from payload storage.
fn filter_reads_payload(filter: &Filter) -> bool {
    filter.iter_conditions().any(|condition| match condition {
        Condition::Filter(sub_filter) => filter_reads_payload(sub_filter),
        Condition::Field(_)
        | Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::Nested(_) => true,
        Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => false,
    })
}
