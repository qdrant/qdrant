// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::borrow::Cow;
use std::collections::HashMap;

use common::validation::{validate_range_generic, validate_shard_different_peers};
use segment::data_types::index::{validate_integer_index_params, validate_text_index_params};
use validator::{Validate, ValidationError, ValidationErrors};

use super::qdrant as grpc;
use crate::rest::schema::{validate_finite_vector, validate_non_empty_dense};

const TIMESTAMP_MIN_SECONDS: i64 = -62_135_596_800; // 0001-01-01T00:00:00Z
const TIMESTAMP_MAX_SECONDS: i64 = 253_402_300_799; // 9999-12-31T23:59:59Z

pub trait ValidateExt {
    fn validate(&self) -> Result<(), ValidationErrors>;
}

impl Validate for dyn ValidateExt {
    #[inline]
    fn validate(&self) -> Result<(), ValidationErrors> {
        ValidateExt::validate(self)
    }
}

impl<V> ValidateExt for ::core::option::Option<V>
where
    V: Validate,
{
    #[inline]
    fn validate(&self) -> Result<(), ValidationErrors> {
        (&self).validate()
    }
}

impl<V> ValidateExt for &::core::option::Option<V>
where
    V: Validate,
{
    #[inline]
    fn validate(&self) -> Result<(), ValidationErrors> {
        self.as_ref().map(Validate::validate).unwrap_or(Ok(()))
    }
}

impl<K, V> ValidateExt for HashMap<K, V>
where
    V: Validate,
{
    #[inline]
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self.values().find_map(|v| v.validate().err()) {
            Some(err) => ValidationErrors::merge(Err(Default::default()), "[]", Err(err)),
            None => Ok(()),
        }
    }
}

impl Validate for grpc::vectors_config::Config {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::vectors_config::Config;
        match self {
            Config::Params(params) => params.validate(),
            Config::ParamsMap(params_map) => params_map.validate(),
        }
    }
}

impl Validate for grpc::vectors_config_diff::Config {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::vectors_config_diff::Config;
        match self {
            Config::Params(params) => params.validate(),
            Config::ParamsMap(params_map) => params_map.validate(),
        }
    }
}

impl Validate for grpc::create_vector_name_request::VectorConfig {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::create_vector_name_request::VectorConfig;
        match self {
            VectorConfig::DenseConfig(dense) => dense.validate(),
            VectorConfig::SparseConfig(sparse) => sparse.validate(),
        }
    }
}

impl Validate for grpc::quantization_config::Quantization {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::quantization_config::Quantization;
        match self {
            Quantization::Scalar(scalar) => scalar.validate(),
            Quantization::Product(product) => product.validate(),
            Quantization::Binary(binary) => binary.validate(),
            Quantization::Turboquant(turbo) => turbo.validate(),
        }
    }
}

impl Validate for grpc::quantization_config_diff::Quantization {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::quantization_config_diff::Quantization;
        match self {
            Quantization::Scalar(scalar) => scalar.validate(),
            Quantization::Product(product) => product.validate(),
            Quantization::Binary(binary) => binary.validate(),
            Quantization::Turboquant(turbo) => turbo.validate(),
            Quantization::Disabled(_) => Ok(()),
        }
    }
}

impl Validate for grpc::update_collection_cluster_setup_request::Operation {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::update_collection_cluster_setup_request::Operation;
        match self {
            Operation::MoveShard(op) => op.validate(),
            Operation::ReplicateShard(op) => op.validate(),
            Operation::AbortTransfer(op) => op.validate(),
            Operation::DropReplica(op) => op.validate(),
            Operation::CreateShardKey(op) => op.validate(),
            Operation::DeleteShardKey(op) => op.validate(),
            Operation::RestartTransfer(op) => op.validate(),
            Operation::ReplicatePoints(op) => op.validate(),
        }
    }
}

impl Validate for grpc::MoveShard {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_shard_different_peers(
            self.from_peer_id,
            self.to_peer_id,
            self.shard_id,
            self.to_shard_id,
        )
    }
}

impl Validate for grpc::ReplicateShard {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_shard_different_peers(
            self.from_peer_id,
            self.to_peer_id,
            self.shard_id,
            self.to_shard_id,
        )
    }
}

impl Validate for crate::grpc::qdrant::AbortShardTransfer {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_shard_different_peers(
            self.from_peer_id,
            self.to_peer_id,
            self.shard_id,
            self.to_shard_id,
        )
    }
}

impl Validate for grpc::CreateShardKey {
    fn validate(&self) -> Result<(), ValidationErrors> {
        if self.replication_factor == Some(0) {
            let mut errors = ValidationErrors::new();
            errors.add(
                "replication_factor",
                ValidationError::new("Replication factor must be greater than 0"),
            );
            return Err(errors);
        }

        if self.shards_number == Some(0) {
            let mut errors = ValidationErrors::new();
            errors.add(
                "shards_number",
                ValidationError::new("Shards number must be greater than 0"),
            );
            return Err(errors);
        }

        Ok(())
    }
}

impl Validate for grpc::DeleteShardKey {
    fn validate(&self) -> Result<(), ValidationErrors> {
        Ok(())
    }
}

impl Validate for grpc::RestartTransfer {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_shard_different_peers(
            self.from_peer_id,
            self.to_peer_id,
            self.shard_id,
            self.to_shard_id,
        )
    }
}

impl Validate for grpc::ReplicatePoints {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::ReplicatePoints {
            from_shard_key,
            to_shard_key,
            filter,
        } = self;

        let mut errors = ValidationErrors::new();
        if from_shard_key == to_shard_key {
            errors.add(
                "to_shard_key",
                validator::ValidationError::new("must be different from from_shard_key"),
            );
        }
        errors.merge_self("filter", filter.validate());

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

impl Validate for grpc::condition::ConditionOneOf {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::condition::ConditionOneOf;
        match self {
            ConditionOneOf::Field(field_condition) => field_condition.validate(),
            ConditionOneOf::Nested(nested) => nested.validate(),
            ConditionOneOf::Filter(filter) => filter.validate(),
            ConditionOneOf::IsEmpty(_) => Ok(()),
            ConditionOneOf::HasId(_) => Ok(()),
            ConditionOneOf::IsNull(_) => Ok(()),
            ConditionOneOf::HasVector(_) => Ok(()),
            ConditionOneOf::Slice(slice_condition) => slice_condition.validate(),
        }
    }
}

impl Validate for grpc::SliceCondition {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::SliceCondition { total, index } = self;
        let mut errors = ValidationErrors::new();
        if *total == 0 {
            errors.add("total", ValidationError::new("must be greater than 0"));
        } else if index >= total {
            errors.add(
                "index",
                ValidationError::new("must be less than the total number of slices"),
            );
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

impl Validate for grpc::update_operation::Update {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::update_operation::Update;
        match self {
            Update::Sync(op) => op.validate(),
            Update::Upsert(op) => op.validate(),
            Update::Delete(op) => op.validate(),
            Update::UpdateVectors(op) => op.validate(),
            Update::DeleteVectors(op) => op.validate(),
            Update::SetPayload(op) => op.validate(),
            Update::OverwritePayload(op) => op.validate(),
            Update::DeletePayload(op) => op.validate(),
            Update::ClearPayload(op) => op.validate(),
            Update::CreateFieldIndex(op) => op.validate(),
            Update::DeleteFieldIndex(op) => op.validate(),
            Update::CreateVectorName(op) => op.validate(),
            Update::DeleteVectorName(op) => op.validate(),
        }
    }
}

impl Validate for grpc::FieldCondition {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let all_fields_none = matches!(
            self,
            grpc::FieldCondition {
                key: _,
                r#match: None,
                range: None,
                datetime_range: None,
                geo_bounding_box: None,
                geo_radius: None,
                geo_polygon: None,
                values_count: None,
                is_empty: None,
                is_null: None,
            },
        );

        let mut errors = ValidationErrors::new();

        if all_fields_none {
            errors.add(
                "match",
                ValidationError::new("At least one field condition must be specified"),
            );
        }

        let grpc::FieldCondition {
            key: _,
            r#match: _,
            range,
            datetime_range: _,
            geo_bounding_box,
            geo_radius,
            geo_polygon,
            values_count: _,
            is_empty: _,
            is_null: _,
        } = self;

        errors.merge_self("range", range.validate());
        errors.merge_self("geo_bounding_box", geo_bounding_box.validate());
        errors.merge_self("geo_radius", geo_radius.validate());
        errors.merge_self("geo_polygon", geo_polygon.validate());

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

impl Validate for grpc::Vector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        #[expect(deprecated)]
        let grpc::Vector {
            data,
            indices,
            vectors_count,
            vector,
        } = self;

        if let Some(vector) = vector {
            vector.validate()?;
        }

        validate_finite_vector(data)?;

        match (indices, vectors_count) {
            (Some(_), Some(_)) => {
                let mut errors = ValidationErrors::new();
                errors.add(
                    "indices",
                    ValidationError::new("`indices` and `vectors_count` cannot be both specified"),
                );
                Err(errors)
            }
            (Some(indices), None) => {
                sparse::common::sparse_vector::validate_sparse_vector_impl(&indices.data, data)
            }
            (None, Some(vectors_count)) => {
                common::validation::validate_multi_vector_len(*vectors_count, data)
            }
            (None, None) => Ok(()),
        }
    }
}

impl Validate for grpc::vector::Vector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::vector::Vector::Dense(dense) => {
                validate_non_empty_dense(&dense.data)?;
                validate_finite_vector(&dense.data)
            }
            grpc::vector::Vector::Sparse(sparse) => {
                sparse.validate()?;
                validate_finite_vector(&sparse.values)
            }
            grpc::vector::Vector::MultiDense(multi) => {
                multi.validate()?;
                validate_finite_vector(multi.vectors.iter().flat_map(|vector| &vector.data))
            }
            grpc::vector::Vector::Document(document) => document.validate(),
            grpc::vector::Vector::Image(image) => image.validate(),
            grpc::vector::Vector::Object(object) => object.validate(),
        }
    }
}

impl Validate for grpc::SparseVector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::SparseVector { indices, values } = self;
        sparse::common::sparse_vector::validate_sparse_vector_impl(indices, values)
    }
}

impl Validate for grpc::MultiDenseVector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::MultiDenseVector { vectors } = self;
        let multivec_length: Vec<_> = vectors.iter().map(|v| v.data.len()).collect();
        common::validation::validate_multi_vector_by_length(&multivec_length)
    }
}

impl Validate for super::qdrant::vectors::VectorsOptions {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            super::qdrant::vectors::VectorsOptions::Vector(v) => v.validate(),
            super::qdrant::vectors::VectorsOptions::Vectors(v) => v.validate(),
        }
    }
}

impl Validate for super::qdrant::query_enum::Query {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            super::qdrant::query_enum::Query::NearestNeighbors(q) => q.validate(),
            super::qdrant::query_enum::Query::RecommendBestScore(q) => q.validate(),
            super::qdrant::query_enum::Query::RecommendSumScores(q) => q.validate(),
            super::qdrant::query_enum::Query::Discover(q) => q.validate(),
            super::qdrant::query_enum::Query::Context(q) => q.validate(),
        }
    }
}

impl Validate for super::qdrant::query::Variant {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::query::Variant::Nearest(q) => q.validate(),
            grpc::query::Variant::NearestWithMmr(q) => q.validate(),
            grpc::query::Variant::Recommend(q) => q.validate(),
            grpc::query::Variant::Discover(q) => q.validate(),
            grpc::query::Variant::Context(q) => q.validate(),
            grpc::query::Variant::Formula(q) => q.validate(),
            grpc::query::Variant::Rrf(q) => q.validate(),
            grpc::query::Variant::Dbsf(_) => Ok(()),
            grpc::query::Variant::RelevanceFeedback(q) => q.validate(),
            grpc::query::Variant::Text(q) => q.validate(),
            grpc::query::Variant::Sample(_) | grpc::query::Variant::Fusion(_) => Ok(()),
            grpc::query::Variant::OrderBy(q) => q.validate(),
        }
    }
}

impl Validate for super::qdrant::vector_input::Variant {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::vector_input::Variant::Id(_) | grpc::vector_input::Variant::Dense(_) => Ok(()),
            grpc::vector_input::Variant::Document(document) => document.validate(),
            grpc::vector_input::Variant::Image(image) => image.validate(),
            grpc::vector_input::Variant::Object(object) => object.validate(),
            grpc::vector_input::Variant::Sparse(sparse_vector) => sparse_vector.validate(),
            grpc::vector_input::Variant::MultiDense(multi_dense_vector) => {
                multi_dense_vector.validate()
            }
        }
    }
}

impl Validate for super::qdrant::expression::Variant {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::expression::Variant::Constant(_) => Ok(()),
            grpc::expression::Variant::Variable(_) => Ok(()),
            grpc::expression::Variant::Condition(condition) => condition.validate(),
            grpc::expression::Variant::GeoDistance(geo_distance) => geo_distance.validate(),
            grpc::expression::Variant::Datetime(_) => Ok(()),
            grpc::expression::Variant::DatetimeKey(_) => Ok(()),
            grpc::expression::Variant::Mult(mult_expression) => mult_expression.validate(),
            grpc::expression::Variant::Sum(sum_expression) => sum_expression.validate(),
            grpc::expression::Variant::Max(max_expression) => max_expression.validate(),
            grpc::expression::Variant::Min(min_expression) => min_expression.validate(),
            grpc::expression::Variant::Div(div_expression) => div_expression.validate(),
            grpc::expression::Variant::Neg(expression) => expression.validate(),
            grpc::expression::Variant::Abs(expression) => expression.validate(),
            grpc::expression::Variant::Sqrt(expression) => expression.validate(),
            grpc::expression::Variant::Pow(pow_expression) => pow_expression.validate(),
            grpc::expression::Variant::Exp(expression) => expression.validate(),
            grpc::expression::Variant::Log10(expression) => expression.validate(),
            grpc::expression::Variant::Ln(expression) => expression.validate(),
            grpc::expression::Variant::Acosh(expression) => expression.validate(),
            grpc::expression::Variant::ExpDecay(decay_params_expression) => {
                decay_params_expression.validate()
            }
            grpc::expression::Variant::GaussDecay(decay_params_expression) => {
                decay_params_expression.validate()
            }
            grpc::expression::Variant::LinDecay(decay_params_expression) => {
                decay_params_expression.validate()
            }
        }
    }
}

impl Validate for grpc::text_query::Scoring {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::text_query::Scoring::Bm25(params) => params.validate(),
        }
    }
}

impl Validate for grpc::feedback_strategy::Variant {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::feedback_strategy::Variant::Naive(naive_feedback_strategy) => {
                naive_feedback_strategy.validate()
            }
        }
    }
}

/// Reject `exact` together with `max_sparse_dims`, as the REST API does.
pub fn validate_search_params(params: &grpc::SearchParams) -> Result<(), ValidationError> {
    let grpc::SearchParams {
        hnsw_ef: _,
        exact,
        quantization: _,
        indexed_only: _,
        acorn: _,
        idf: _,
        max_sparse_dims,
    } = params;
    if exact.unwrap_or(false) && max_sparse_dims.is_some() {
        return Err(
            ValidationError::new("exact_with_max_sparse_dims").with_message(Cow::Borrowed(
                "`max_sparse_dims` cannot be used together with `exact`",
            )),
        );
    }
    Ok(())
}

/// Require at least one vector name to delete, as the REST API does.
pub fn validate_vectors_to_delete(vectors: &grpc::VectorsSelector) -> Result<(), ValidationError> {
    let grpc::VectorsSelector { names } = vectors;
    if names.is_empty() {
        return Err(ValidationError::new("length")
            .with_message(Cow::Borrowed("must specify vector names to delete")));
    }
    Ok(())
}

/// Validate that GeoLineString has at least 4 points and is closed.
pub fn validate_geo_polygon_line_helper(line: &grpc::GeoLineString) -> Result<(), ValidationError> {
    let points = &line.points;
    let min_length = 4;
    if points.len() < min_length {
        let mut err: ValidationError = ValidationError::new("min_line_length");
        err.add_param(Cow::from("length"), &points.len());
        err.add_param(Cow::from("min_length"), &min_length);
        return Err(err);
    }

    let first_point = &points[0];
    let last_point = &points[points.len() - 1];
    if first_point != last_point {
        return Err(ValidationError::new("closed_line"));
    }

    Ok(())
}

pub fn validate_geo_polygon_exterior(line: &grpc::GeoLineString) -> Result<(), ValidationError> {
    if line.points.is_empty() {
        return Err(ValidationError::new("not_empty"));
    }
    validate_geo_polygon_line_helper(line)?;
    Ok(())
}

pub fn validate_geo_polygon_interiors(
    lines: &Vec<grpc::GeoLineString>,
) -> Result<(), ValidationError> {
    for line in lines {
        validate_geo_polygon_line_helper(line)?;
    }
    Ok(())
}

/// Reject the TurboQuant datatypes on sparse vector configs.
/// `validator` unwraps `Option<i32>` before calling, so we receive `&i32`.
/// Unknown values pass here; the datatype conversion rejects them.
pub fn validate_sparse_datatype(datatype: &i32) -> Result<(), ValidationError> {
    let Ok(datatype) = grpc::Datatype::try_from(*datatype) else {
        return Ok(());
    };
    match datatype {
        grpc::Datatype::Turbo1 => Err(common::validation::sparse_turbo1_unsupported_error()),
        grpc::Datatype::Turbo2 => Err(common::validation::sparse_turbo2_unsupported_error()),
        grpc::Datatype::Turbo4 => Err(common::validation::sparse_turbo4_unsupported_error()),
        grpc::Datatype::Turbo8 => Err(common::validation::sparse_turbo8_unsupported_error()),
        grpc::Datatype::Turbo16 => Err(common::validation::sparse_turbo16_unsupported_error()),
        grpc::Datatype::Default
        | grpc::Datatype::Float32
        | grpc::Datatype::Uint8
        | grpc::Datatype::Float16 => Ok(()),
    }
}

/// Validate that the timestamp is within the range specified in the protobuf docs.
/// <https://protobuf.dev/reference/protobuf/google.protobuf/#timestamp>
pub fn validate_timestamp(ts: &prost_wkt_types::Timestamp) -> Result<(), ValidationError> {
    validate_range_generic(
        ts.seconds,
        Some(TIMESTAMP_MIN_SECONDS),
        Some(TIMESTAMP_MAX_SECONDS),
    )?;
    validate_range_generic(ts.nanos, Some(0), Some(999_999_999))?;
    Ok(())
}

impl Validate for super::qdrant::payload_index_params::IndexParams {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::payload_index_params::IndexParams::KeywordIndexParams(_) => Ok(()),
            grpc::payload_index_params::IndexParams::IntegerIndexParams(integer_index_params) => {
                integer_index_params.validate()
            }
            grpc::payload_index_params::IndexParams::FloatIndexParams(_) => Ok(()),
            grpc::payload_index_params::IndexParams::GeoIndexParams(_) => Ok(()),
            grpc::payload_index_params::IndexParams::TextIndexParams(text_index_params) => {
                text_index_params.validate()
            }
            grpc::payload_index_params::IndexParams::BoolIndexParams(_) => Ok(()),
            grpc::payload_index_params::IndexParams::DatetimeIndexParams(_) => Ok(()),
            grpc::payload_index_params::IndexParams::UuidIndexParams(_) => Ok(()),
        }
    }
}

impl Validate for super::qdrant::IntegerIndexParams {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let super::qdrant::IntegerIndexParams {
            lookup,
            range,
            is_principal: _,
            on_disk: _,
            enable_hnsw: _,
            memory: _,
            nested: _,
        } = &self;
        validate_integer_index_params(lookup, range)
    }
}

impl Validate for super::qdrant::TextIndexParams {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let super::qdrant::TextIndexParams {
            tokenizer: _,
            lowercase: _,
            min_token_len,
            max_token_len,
            on_disk: _,
            stopwords: _,
            phrase_matching: _,
            stemmer: _,
            ascii_folding: _,
            enable_hnsw: _,
            memory: _,
            scoring: _,
            nested: _,
        } = &self;
        validate_text_index_params(min_token_len, max_token_len)
    }
}

impl Validate for super::qdrant::points_selector::PointsSelectorOneOf {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            grpc::points_selector::PointsSelectorOneOf::Points(_) => Ok(()),
            grpc::points_selector::PointsSelectorOneOf::Filter(filter) => filter.validate(),
        }
    }
}

/// Validate point selectors and filters in a batch operation, like the single operation
/// endpoints do. Points and vectors are not validated here, which would be expensive, except for
/// vectors to infer.
impl Validate for grpc::points_update_operation::Operation {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::points_update_operation::{
            ClearPayload, DeletePayload, DeletePoints, DeleteVectors, Operation, OverwritePayload,
            PointStructList, SetPayload, UpdateVectors,
        };

        match self {
            Operation::Upsert(PointStructList {
                points,
                shard_key_selector: _,
                update_filter,
                update_mode: _,
            }) => {
                update_filter.validate()?;
                points
                    .iter()
                    .filter_map(|point| point.vectors.as_ref())
                    .try_for_each(validate_vectors_to_infer)
            }
            Operation::DeleteDeprecated(points_selector) => points_selector.validate(),
            Operation::SetPayload(SetPayload {
                payload: _,
                points_selector,
                shard_key_selector: _,
                key: _,
            }) => points_selector.validate(),
            Operation::OverwritePayload(OverwritePayload {
                payload: _,
                points_selector,
                shard_key_selector: _,
                key: _,
            }) => points_selector.validate(),
            Operation::DeletePayload(DeletePayload {
                keys: _,
                points_selector,
                shard_key_selector: _,
            }) => points_selector.validate(),
            Operation::ClearPayloadDeprecated(points_selector) => points_selector.validate(),
            Operation::UpdateVectors(UpdateVectors {
                points,
                shard_key_selector: _,
                update_filter,
            }) => {
                update_filter.validate()?;
                points
                    .iter()
                    .filter_map(|point| point.vectors.as_ref())
                    .try_for_each(validate_vectors_to_infer)
            }
            Operation::DeleteVectors(DeleteVectors {
                points_selector,
                vectors: _,
                shard_key_selector: _,
            }) => points_selector.validate(),
            Operation::DeletePoints(DeletePoints {
                points,
                shard_key_selector: _,
            }) => points.validate(),
            Operation::ClearPayload(ClearPayload {
                points,
                shard_key_selector: _,
            }) => points.validate(),
        }
    }
}

/// Validate only the vectors that have to be inferred, without reading the data of others.
fn validate_vectors_to_infer(vectors: &grpc::Vectors) -> Result<(), ValidationErrors> {
    use grpc::vector::Vector;
    use grpc::vectors::VectorsOptions;

    let validate = |vector: &grpc::Vector| match &vector.vector {
        Some(Vector::Document(document)) => document.validate(),
        Some(Vector::Image(image)) => image.validate(),
        Some(Vector::Object(object)) => object.validate(),
        Some(Vector::Dense(_) | Vector::Sparse(_) | Vector::MultiDense(_)) | None => Ok(()),
    };

    match &vectors.vectors_options {
        Some(VectorsOptions::Vector(vector)) => validate(vector),
        Some(VectorsOptions::Vectors(named)) => named.vectors.values().try_for_each(validate),
        None => Ok(()),
    }
}

/// Reject NaN. The `range` validator lets it through, because every comparison with NaN is false.
pub fn validate_not_nan(value: &f64) -> Result<(), ValidationError> {
    if value.is_nan() {
        return Err(ValidationError::new("nan").with_message(Cow::Borrowed("must not be NaN")));
    }
    Ok(())
}

/// Reject NaN bounds, they would panic in the numeric index. Infinity is a valid open bound.
impl Validate for grpc::Range {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::Range { lt, gt, gte, lte } = self;
        let mut errors = ValidationErrors::new();
        for (field, bound) in [("lt", lt), ("gt", gt), ("gte", gte), ("lte", lte)] {
            if let Some(bound) = bound
                && let Err(err) = validate_not_nan(bound)
            {
                errors.add(field, err);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

/// Reject a NaN `start_from`, it would panic in the numeric index. Infinity is a valid open start.
impl Validate for grpc::start_from::Value {
    fn validate(&self) -> Result<(), ValidationErrors> {
        use grpc::start_from::Value;
        match self {
            Value::Float(float) => validate_not_nan(float).map_err(|err| {
                let mut errors = ValidationErrors::new();
                errors.add("float", err);
                errors
            }),
            Value::Integer(_) | Value::Timestamp(_) | Value::Datetime(_) => Ok(()),
        }
    }
}

impl Validate for grpc::GeoPoint {
    fn validate(&self) -> Result<(), ValidationErrors> {
        let grpc::GeoPoint { lon, lat } = self;
        segment::types::GeoPoint::validate(*lon, *lat).map_err(|err| {
            let error = ValidationError::new("geo_point").with_message(Cow::Owned(err.to_string()));
            let mut errors = ValidationErrors::new();
            errors.add("geo", error);
            errors
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use validator::Validate;

    use crate::grpc::qdrant::{
        Condition, CreateCollection, CreateFieldIndexCollection, CreateVectorNameRequest,
        DeletePointVectors, DeletePoints, DenseVector, DenseVectorCreationConfig, Document,
        Expression, FeedbackItem, FeedbackStrategy, FieldCondition, Filter, Formula,
        GeoBoundingBox, GeoDistance, GeoLineString, GeoPoint, GeoPolygon, GeoRadius, Image,
        InferenceObject, MinShould, MultiDenseVector, NaiveFeedbackStrategy, NamedVectors,
        OptimizersConfigDiff, OrderBy, PayloadIndexParams, PointStruct, PointVectors,
        PointsSelector, PointsUpdateOperation, Query, QueryPoints, Range, RelevanceFeedbackInput,
        ReplicatePoints, ScrollPoints, SearchParams, SearchPoints, ShardKey, SparseVector,
        StartFrom, SumExpression, TextIndexParams, UpdateBatchPoints, UpdateCollection,
        UpdatePointVectors, UpsertPoints, Vector, VectorInput, Vectors, VectorsSelector, condition,
        create_vector_name_request, expression, feedback_strategy, payload_index_params,
        points_selector, query, shard_key, start_from, vector, vector_input, vectors,
    };
    use crate::rest::validate::MAX_FEEDBACK_ITEMS;

    #[test]
    fn test_dense_vector_rejects_empty_data() {
        // A non-empty dense vector passes, consistent with sparse/multi-dense.
        let valid = vector::Vector::Dense(DenseVector {
            data: vec![1.0, 2.0, 3.0],
        });
        assert!(valid.validate().is_ok());

        // An empty dense vector must be rejected the same way empty sparse and
        // multi-dense vectors already are; otherwise it reaches storage code
        // that assumes non-zero length (see qdrant/qdrant#9045, #7967).
        let empty = vector::Vector::Dense(DenseVector { data: vec![] });
        assert!(empty.validate().is_err());
    }

    /// Same as REST, for queries and for points to upsert or update.
    #[test]
    fn test_inference_rejects_empty_model() {
        use crate::grpc::qdrant::points_update_operation::{
            Operation, PointStructList, UpdateVectors,
        };

        for (model, is_valid) in [("", false), ("some/model", true)] {
            let document = Document {
                text: "hello".to_string(),
                model: model.to_string(),
                options: HashMap::new(),
            };
            let image = Image {
                image: None,
                model: model.to_string(),
                options: HashMap::new(),
            };
            let object = InferenceObject {
                object: None,
                model: model.to_string(),
                options: HashMap::new(),
            };

            for variant in [
                vector_input::Variant::Document(document.clone()),
                vector_input::Variant::Image(image.clone()),
                vector_input::Variant::Object(object.clone()),
            ] {
                let request = QueryPoints {
                    collection_name: "test".to_string(),
                    query: Some(Query {
                        variant: Some(query::Variant::Nearest(VectorInput {
                            variant: Some(variant),
                        })),
                    }),
                    ..Default::default()
                };
                assert_eq!(request.validate().is_ok(), is_valid, "{request:?}");
            }

            for vector in [
                vector::Vector::Document(document),
                vector::Vector::Image(image),
                vector::Vector::Object(object),
            ] {
                #[expect(deprecated)]
                let vector = Vector {
                    data: vec![],
                    indices: None,
                    vectors_count: None,
                    vector: Some(vector),
                };
                let single = vectors::VectorsOptions::Vector(vector.clone());
                let named = vectors::VectorsOptions::Vectors(NamedVectors {
                    vectors: HashMap::from([("name".to_string(), vector)]),
                });

                for vectors_options in [single, named] {
                    let vectors = Some(Vectors {
                        vectors_options: Some(vectors_options),
                    });
                    let point = PointStruct {
                        id: None,
                        payload: HashMap::new(),
                        vectors: vectors.clone(),
                    };
                    let point_vectors = PointVectors { id: None, vectors };

                    let request = UpsertPoints {
                        collection_name: "test".to_string(),
                        points: vec![point.clone()],
                        ..Default::default()
                    };
                    assert_eq!(request.validate().is_ok(), is_valid, "{request:?}");

                    let request = UpdatePointVectors {
                        collection_name: "test".to_string(),
                        points: vec![point_vectors.clone()],
                        ..Default::default()
                    };
                    assert_eq!(request.validate().is_ok(), is_valid, "{request:?}");

                    for operation in [
                        Operation::Upsert(PointStructList {
                            points: vec![point],
                            ..Default::default()
                        }),
                        Operation::UpdateVectors(UpdateVectors {
                            points: vec![point_vectors],
                            ..Default::default()
                        }),
                    ] {
                        let request = UpdateBatchPoints {
                            collection_name: "test".to_string(),
                            operations: vec![PointsUpdateOperation {
                                operation: Some(operation),
                            }],
                            ..Default::default()
                        };
                        assert_eq!(request.validate().is_ok(), is_valid, "{request:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_vector_rejects_non_finite_values() {
        for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let dense = vector::Vector::Dense(DenseVector {
                data: vec![1.0, bad],
            });
            assert!(dense.validate().is_err(), "dense with {bad}");

            let sparse = vector::Vector::Sparse(SparseVector {
                indices: vec![1, 2],
                values: vec![1.0, bad],
            });
            assert!(sparse.validate().is_err(), "sparse with {bad}");

            let multi = vector::Vector::MultiDense(MultiDenseVector {
                vectors: vec![
                    DenseVector {
                        data: vec![1.0, 2.0],
                    },
                    DenseVector {
                        data: vec![1.0, bad],
                    },
                ],
            });
            assert!(multi.validate().is_err(), "multi-dense with {bad}");

            // Deprecated layout: values in `data`
            #[expect(deprecated)]
            let legacy = Vector {
                data: vec![1.0, bad],
                indices: None,
                vectors_count: None,
                vector: None,
            };
            assert!(legacy.validate().is_err(), "deprecated data with {bad}");
        }

        // Large finite values are allowed
        let large = vector::Vector::Dense(DenseVector {
            data: vec![f32::MAX, f32::MIN],
        });
        assert!(large.validate().is_ok());
    }

    #[test]
    fn test_geo_field_condition_rejects_out_of_range_coordinates() {
        // Valid coordinates pass.
        let valid = FieldCondition {
            geo_radius: Some(GeoRadius {
                center: Some(GeoPoint {
                    lat: 52.5,
                    lon: 13.4,
                }),
                radius: 1000.0,
            }),
            ..Default::default()
        };
        assert!(valid.validate().is_ok());

        // Latitude out of range (> 90) is rejected instead of panicking in the
        // geo index during geohash encoding.
        let bad_radius = FieldCondition {
            geo_radius: Some(GeoRadius {
                center: Some(GeoPoint {
                    lat: 200.0,
                    lon: 13.4,
                }),
                radius: 1000.0,
            }),
            ..Default::default()
        };
        assert!(bad_radius.validate().is_err());

        // Longitude out of range (< -180) in a bounding-box corner is rejected.
        let bad_box = FieldCondition {
            geo_bounding_box: Some(GeoBoundingBox {
                top_left: Some(GeoPoint {
                    lat: 50.0,
                    lon: -190.0,
                }),
                bottom_right: Some(GeoPoint {
                    lat: 40.0,
                    lon: 13.4,
                }),
            }),
            ..Default::default()
        };
        assert!(bad_box.validate().is_err());

        // A well-formed polygon (>= 4 points, closed ring) whose coordinates are
        // out of range is rejected; shape validation alone would accept it.
        let bad_polygon = FieldCondition {
            geo_polygon: Some(GeoPolygon {
                exterior: Some(GeoLineString {
                    points: vec![
                        GeoPoint { lat: 0.0, lon: 0.0 },
                        GeoPoint {
                            lat: 100.0,
                            lon: 0.0,
                        },
                        GeoPoint { lat: 1.0, lon: 1.0 },
                        GeoPoint { lat: 0.0, lon: 0.0 },
                    ],
                }),
                interiors: vec![],
            }),
            ..Default::default()
        };
        assert!(bad_polygon.validate().is_err());
    }

    #[test]
    fn test_good_request() {
        let bad_request = CreateCollection {
            collection_name: "test_collection".into(),
            timeout: Some(10),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_ok(),
            "good collection request should not error on validation"
        );

        // Collection name validation must not be strict on non-creation. On Windows a
        // backslash is a path separator, so there the same name is a path — it is rejected,
        // Collection name validation must not be strict on non-creation.
        // Backslash is a path separator on Windows and rejected in collection names there,
        // so that `no\path` can't be interpreted as a path (see `check_plain_dir_name`).
        let bad_request = UpdateCollection {
            collection_name: "no\\path".into(),
            ..Default::default()
        };
        if cfg!(windows) {
            assert!(
                bad_request.validate().is_err(),
                "backslash collection name is a path on Windows and must error on validation"
            );
        } else {
            assert!(
                bad_request.validate().is_ok(),
                "good collection request should not error on validation"
            );
        }

        // Collection name validation must not be strict on non-creation
        let bad_request = UpdateCollection {
            collection_name: "no*path".into(),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_ok(),
            "good collection request should not error on validation"
        );
    }

    #[test]
    fn test_bad_collection_request() {
        let bad_request = CreateCollection {
            collection_name: "".into(),
            timeout: Some(0),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad collection request should error on validation"
        );

        // Collection name validation must be strict on creation
        let bad_request = CreateCollection {
            collection_name: "no/path".into(),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad collection request should error on validation"
        );

        // Collection name validation must be strict on creation
        let bad_request = CreateCollection {
            collection_name: "no*path".into(),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad collection request should error on validation"
        );

        // Collection name validation must still disallow some characters on update
        let bad_request = UpdateCollection {
            collection_name: "no/path".into(),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad collection request should error on validation"
        );
    }

    #[test]
    fn test_text_index_rejects_min_token_len_above_max() {
        let request = |min_token_len, max_token_len| CreateFieldIndexCollection {
            collection_name: "test".into(),
            field_name: "description".into(),
            field_index_params: Some(PayloadIndexParams {
                index_params: Some(payload_index_params::IndexParams::TextIndexParams(
                    TextIndexParams {
                        min_token_len,
                        max_token_len,
                        ..Default::default()
                    },
                )),
            }),
            ..Default::default()
        };

        assert!(request(Some(10), Some(5)).validate().is_err());
        assert!(request(Some(5), Some(5)).validate().is_ok());
        assert!(request(Some(2), Some(20)).validate().is_ok());
        assert!(request(None, Some(5)).validate().is_ok());
        assert!(request(Some(10), None).validate().is_ok());
    }

    #[test]
    fn test_bad_index_request() {
        let bad_request = CreateFieldIndexCollection {
            collection_name: "".into(),
            field_name: "".into(),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad index request should error on validation"
        );
    }

    #[test]
    fn test_delete_vectors_requires_vector_names() {
        let request = |names: Vec<String>| DeletePointVectors {
            collection_name: "test".into(),
            vectors: Some(VectorsSelector { names }),
            ..Default::default()
        };
        assert!(request(vec![]).validate().is_err());
        assert!(request(vec!["image".into()]).validate().is_ok());
    }

    #[test]
    fn test_bad_search_request() {
        let bad_request = SearchPoints {
            collection_name: "".into(),
            limit: 0,
            vector_name: Some("".into()),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad search request should error on validation"
        );

        let bad_request = SearchPoints {
            limit: 0,
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad search request should error on validation"
        );

        let bad_request = SearchPoints {
            vector_name: Some("".into()),
            ..Default::default()
        };
        assert!(
            bad_request.validate().is_err(),
            "bad search request should error on validation"
        );
    }

    #[test]
    fn test_update_batch_validates_filters() {
        use crate::grpc::qdrant::points_update_operation::*;

        // An empty `min_should` with `min_count: 0` matches every point, see #11860
        let filter = |min_count| Filter {
            min_should: Some(MinShould {
                conditions: vec![],
                min_count,
            }),
            ..Default::default()
        };
        let selector = |min_count| PointsSelector {
            points_selector_one_of: Some(points_selector::PointsSelectorOneOf::Filter(filter(
                min_count,
            ))),
        };

        let operations = |min_count| {
            vec![
                Operation::Upsert(PointStructList {
                    update_filter: Some(filter(min_count)),
                    ..Default::default()
                }),
                Operation::DeleteDeprecated(selector(min_count)),
                Operation::SetPayload(SetPayload {
                    points_selector: Some(selector(min_count)),
                    ..Default::default()
                }),
                Operation::OverwritePayload(OverwritePayload {
                    points_selector: Some(selector(min_count)),
                    ..Default::default()
                }),
                Operation::DeletePayload(DeletePayload {
                    points_selector: Some(selector(min_count)),
                    ..Default::default()
                }),
                Operation::ClearPayloadDeprecated(selector(min_count)),
                Operation::UpdateVectors(UpdateVectors {
                    update_filter: Some(filter(min_count)),
                    ..Default::default()
                }),
                Operation::DeleteVectors(DeleteVectors {
                    points_selector: Some(selector(min_count)),
                    ..Default::default()
                }),
                Operation::DeletePoints(DeletePoints {
                    points: Some(selector(min_count)),
                    ..Default::default()
                }),
                Operation::ClearPayload(ClearPayload {
                    points: Some(selector(min_count)),
                    ..Default::default()
                }),
            ]
        };

        let batch = |operation| UpdateBatchPoints {
            collection_name: "test".into(),
            operations: vec![PointsUpdateOperation {
                operation: Some(operation),
            }],
            ..Default::default()
        };

        for operation in operations(0) {
            assert!(batch(operation).validate().is_err());
        }
        for operation in operations(1) {
            assert!(batch(operation).validate().is_ok());
        }
    }

    #[test]
    fn test_geo_polygon() {
        let bad_polygon = GeoPolygon {
            exterior: Some(GeoLineString { points: vec![] }),
            interiors: vec![],
        };
        assert!(
            bad_polygon.validate().is_err(),
            "bad polygon should error on validation"
        );

        let bad_polygon = GeoPolygon {
            exterior: Some(GeoLineString {
                points: vec![
                    GeoPoint { lat: 1., lon: 1. },
                    GeoPoint { lat: 2., lon: 2. },
                    GeoPoint { lat: 3., lon: 3. },
                ],
            }),
            interiors: vec![],
        };
        assert!(
            bad_polygon.validate().is_err(),
            "bad polygon should error on validation"
        );

        let bad_polygon = GeoPolygon {
            exterior: Some(GeoLineString {
                points: vec![
                    GeoPoint { lat: 1., lon: 1. },
                    GeoPoint { lat: 2., lon: 2. },
                    GeoPoint { lat: 3., lon: 3. },
                    GeoPoint { lat: 4., lon: 4. },
                ],
            }),
            interiors: vec![],
        };

        assert!(
            bad_polygon.validate().is_err(),
            "bad polygon should error on validation"
        );

        let bad_polygon = GeoPolygon {
            exterior: Some(GeoLineString {
                points: vec![
                    GeoPoint { lat: 1., lon: 1. },
                    GeoPoint { lat: 2., lon: 2. },
                    GeoPoint { lat: 3., lon: 3. },
                    GeoPoint { lat: 1., lon: 1. },
                ],
            }),
            interiors: vec![GeoLineString {
                points: vec![
                    GeoPoint { lat: 1., lon: 1. },
                    GeoPoint { lat: 2., lon: 2. },
                    GeoPoint { lat: 3., lon: 3. },
                    GeoPoint { lat: 2., lon: 2. },
                ],
            }],
        };

        assert!(
            bad_polygon.validate().is_err(),
            "bad polygon should error on validation"
        );

        let good_polygon = GeoPolygon {
            exterior: Some(GeoLineString {
                points: vec![
                    GeoPoint { lat: 1., lon: 1. },
                    GeoPoint { lat: 2., lon: 2. },
                    GeoPoint { lat: 3., lon: 3. },
                    GeoPoint { lat: 1., lon: 1. },
                ],
            }),
            interiors: vec![],
        };
        assert!(
            good_polygon.validate().is_ok(),
            "good polygon should not error on validation"
        );
    }

    #[test]
    fn test_field_condition_validates_geo_polygon() {
        // FieldCondition::validate only checks that at least one field is set; it
        // must also reject a malformed geo polygon, otherwise the invalid shape
        // reaches the geo index and panics. An empty exterior is invalid.
        let bad = FieldCondition {
            key: "location".into(),
            geo_polygon: Some(GeoPolygon {
                exterior: Some(GeoLineString { points: vec![] }),
                interiors: vec![],
            }),
            ..Default::default()
        };
        assert!(
            bad.validate().is_err(),
            "field condition with an empty polygon exterior should error"
        );

        // A well-formed polygon still passes.
        let good = FieldCondition {
            key: "location".into(),
            geo_polygon: Some(GeoPolygon {
                exterior: Some(GeoLineString {
                    points: vec![
                        GeoPoint { lat: 1., lon: 1. },
                        GeoPoint { lat: 2., lon: 2. },
                        GeoPoint { lat: 3., lon: 3. },
                        GeoPoint { lat: 1., lon: 1. },
                    ],
                }),
                interiors: vec![],
            }),
            ..Default::default()
        };
        assert!(good.validate().is_ok());
    }

    #[test]
    fn test_create_vector_name_request() {
        let request_with_zero_size = CreateVectorNameRequest {
            collection_name: "test".into(),
            vector_name: "vec".into(),
            vector_config: Some(create_vector_name_request::VectorConfig::DenseConfig(
                DenseVectorCreationConfig {
                    size: 0,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(request_with_zero_size.validate().is_err());

        let request_with_oversize = CreateVectorNameRequest {
            collection_name: "test".into(),
            vector_name: "vec".into(),
            vector_config: Some(create_vector_name_request::VectorConfig::DenseConfig(
                DenseVectorCreationConfig {
                    size: 65537,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(request_with_oversize.validate().is_err());

        let good_request = CreateVectorNameRequest {
            collection_name: "test".into(),
            vector_name: "vec".into(),
            vector_config: Some(create_vector_name_request::VectorConfig::DenseConfig(
                DenseVectorCreationConfig {
                    size: 768,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        assert!(good_request.validate().is_ok());
    }

    /// `exact` and `max_sparse_dims` contradict each other, so they are rejected together.
    #[test]
    fn test_search_params_exact_with_max_sparse_dims() {
        let rejected = SearchParams {
            exact: Some(true),
            max_sparse_dims: Some(4),
            ..Default::default()
        };
        let error = rejected.validate().unwrap_err().to_string();
        assert!(error.contains("max_sparse_dims"), "{error}");

        // Each one is fine on its own, and `exact = false` does not conflict.
        for params in [
            SearchParams {
                exact: Some(true),
                ..Default::default()
            },
            SearchParams {
                max_sparse_dims: Some(4),
                ..Default::default()
            },
            SearchParams {
                exact: Some(false),
                max_sparse_dims: Some(4),
                ..Default::default()
            },
        ] {
            assert!(params.validate().is_ok());
        }
    }

    #[test]
    fn test_formula_geo_distance_rejects_out_of_range_coordinates() {
        let make_query = |lon: f64, lat: f64| QueryPoints {
            collection_name: "geof".into(),
            query: Some(Query {
                variant: Some(query::Variant::Formula(Formula {
                    expression: Some(Expression {
                        variant: Some(expression::Variant::Sum(SumExpression {
                            sum: vec![
                                Expression {
                                    variant: Some(expression::Variant::Variable("$score".into())),
                                },
                                Expression {
                                    variant: Some(expression::Variant::GeoDistance(GeoDistance {
                                        origin: Some(GeoPoint { lon, lat }),
                                        to: "loc".into(),
                                    })),
                                },
                            ],
                        })),
                    }),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };

        assert!(make_query(1.0, 2.0).validate().is_ok());
        assert!(make_query(180.0, -90.0).validate().is_ok());
        assert!(make_query(-180.0, 90.0).validate().is_ok());

        for (lon, lat) in [
            (1000.0, 1000.0),
            (180.1, 0.0),
            (-180.1, 0.0),
            (0.0, 90.1),
            (0.0, -90.1),
            (f64::NAN, 0.0),
            (0.0, f64::INFINITY),
        ] {
            let err = make_query(lon, lat).validate().unwrap_err().to_string();
            assert!(
                err.contains("[-90;90]") && err.contains("[-180;180]"),
                "expected coordinate range error for ({lon}, {lat}), got: {err}"
            );
        }
    }

    fn dense_input() -> VectorInput {
        VectorInput {
            variant: Some(vector_input::Variant::Dense(DenseVector {
                data: vec![1.0, 2.0, 3.0],
            })),
        }
    }

    fn feedback_query(feedback: Vec<FeedbackItem>) -> Query {
        Query {
            variant: Some(query::Variant::RelevanceFeedback(RelevanceFeedbackInput {
                target: Some(dense_input()),
                feedback,
                strategy: Some(FeedbackStrategy {
                    variant: Some(feedback_strategy::Variant::Naive(NaiveFeedbackStrategy {
                        a: 1.0,
                        b: 1.0,
                        c: 1.0,
                    })),
                }),
            })),
        }
    }

    #[test]
    fn test_relevance_feedback_item_count() {
        let item = FeedbackItem {
            example: Some(dense_input()),
            score: 1.0,
        };

        assert!(feedback_query(vec![]).validate().is_err());
        assert!(
            feedback_query(vec![item.clone(); MAX_FEEDBACK_ITEMS])
                .validate()
                .is_ok(),
        );
        assert!(
            feedback_query(vec![item; MAX_FEEDBACK_ITEMS + 1])
                .validate()
                .is_err(),
        );
    }

    #[test]
    fn test_relevance_feedback_items_are_validated() {
        // A sparse vector with more indices than values is invalid.
        let invalid = FeedbackItem {
            example: Some(VectorInput {
                variant: Some(vector_input::Variant::Sparse(SparseVector {
                    values: vec![1.0],
                    indices: vec![1, 2],
                })),
            }),
            score: 1.0,
        };

        assert!(feedback_query(vec![invalid]).validate().is_err());
    }

    #[test]
    fn test_delete_points_validates_filter() {
        // An empty `min_should` with `min_count: 0` matches every point, see #11860
        let delete = |min_count| DeletePoints {
            collection_name: "test".into(),
            points: Some(PointsSelector {
                points_selector_one_of: Some(points_selector::PointsSelectorOneOf::Filter(
                    Filter {
                        min_should: Some(MinShould {
                            conditions: vec![],
                            min_count,
                        }),
                        ..Default::default()
                    },
                )),
            }),
            ..Default::default()
        };
        assert!(delete(0).validate().is_err());
        assert!(delete(1).validate().is_ok());
    }

    #[test]
    fn test_replicate_points_validates_filter() {
        let key = |k: &str| {
            Some(ShardKey {
                key: Some(shard_key::Key::Keyword(k.into())),
            })
        };
        let op = |to: &str, bound: Option<f64>| ReplicatePoints {
            from_shard_key: key("default"),
            to_shard_key: key(to),
            filter: bound.map(|b| Filter {
                must: vec![Condition {
                    condition_one_of: Some(condition::ConditionOneOf::Field(FieldCondition {
                        key: "score".into(),
                        range: Some(Range {
                            lt: Some(b),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            }),
        };
        assert!(op("tenant1", None).validate().is_ok());
        assert!(op("tenant1", Some(1.0)).validate().is_ok());
        assert!(op("tenant1", Some(f64::NAN)).validate().is_err());
        assert!(op("default", Some(1.0)).validate().is_err());
    }

    #[test]
    fn test_range_rejects_nan_bounds() {
        let validate = |range| {
            FieldCondition {
                key: "price".into(),
                range: Some(range),
                ..Default::default()
            }
            .validate()
        };
        let ranges = |bound| {
            [
                Range {
                    lt: Some(bound),
                    ..Default::default()
                },
                Range {
                    gt: Some(bound),
                    ..Default::default()
                },
                Range {
                    gte: Some(bound),
                    ..Default::default()
                },
                Range {
                    lte: Some(bound),
                    ..Default::default()
                },
            ]
        };

        for range in ranges(f64::NAN) {
            assert!(validate(range).is_err(), "{range:?}");
        }
        for bound in [1.5, -0.0, 1e20, -1e20, f64::INFINITY, f64::NEG_INFINITY] {
            for range in ranges(bound) {
                assert!(validate(range).is_ok(), "{range:?}");
            }
        }
    }

    #[test]
    fn test_optimizers_config_rejects_nan_deleted_threshold() {
        let config = |deleted_threshold| {
            Some(OptimizersConfigDiff {
                deleted_threshold: Some(deleted_threshold),
                ..Default::default()
            })
        };
        let create = |deleted_threshold| CreateCollection {
            collection_name: "test".into(),
            optimizers_config: config(deleted_threshold),
            ..Default::default()
        };
        let update = |deleted_threshold| UpdateCollection {
            collection_name: "test".into(),
            optimizers_config: config(deleted_threshold),
            ..Default::default()
        };

        for bad in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
            assert!(create(bad).validate().is_err(), "create {bad}");
            assert!(update(bad).validate().is_err(), "update {bad}");
        }
        for good in [0.0, 0.2, 1.0] {
            assert!(create(good).validate().is_ok(), "create {good}");
            assert!(update(good).validate().is_ok(), "update {good}");
        }
    }

    #[test]
    fn test_order_by_rejects_nan_start_from() {
        let order_by = |value| OrderBy {
            key: "price".into(),
            direction: None,
            start_from: Some(StartFrom { value: Some(value) }),
        };
        let scroll = |value| ScrollPoints {
            collection_name: "test".into(),
            order_by: Some(order_by(value)),
            ..Default::default()
        };
        let query = |value| QueryPoints {
            collection_name: "test".into(),
            query: Some(Query {
                variant: Some(query::Variant::OrderBy(order_by(value))),
            }),
            ..Default::default()
        };

        let nan = start_from::Value::Float(f64::NAN);
        assert!(scroll(nan.clone()).validate().is_err());
        assert!(query(nan).validate().is_err());

        for good in [
            start_from::Value::Float(1.5),
            start_from::Value::Float(f64::MAX),
            start_from::Value::Float(f64::INFINITY),
            start_from::Value::Float(f64::NEG_INFINITY),
            start_from::Value::Integer(42),
        ] {
            assert!(scroll(good.clone()).validate().is_ok(), "scroll {good:?}");
            assert!(query(good.clone()).validate().is_ok(), "query {good:?}");
        }
    }
}
