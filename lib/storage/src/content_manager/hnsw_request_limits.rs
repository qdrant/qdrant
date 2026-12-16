//! Upper bounds for HNSW parameters in collection create and update requests.
//!
//! A very large `ef_construct`, alone or with a very large `m`, makes building the index cost
//! memory and time that grow with the square of the segment size. The bounds are far above any
//! useful value: the documentation gives `m` from 8 to 64 and `ef_construct` from 100 to 500.
//!
//! They are not part of `Validate` on [`HnswConfigDiff`], because stored configs are validated
//! too: when a snapshot is restored into a new collection, and when a node moves from standalone
//! to cluster mode. A collection created before the bounds existed must keep working there. So
//! only [`CreateCollectionOperation::new`] and [`UpdateCollectionOperation::new`] check them,
//! which every create and update request goes through.
//!
//! [`CreateCollectionOperation::new`]: super::collection_meta_ops::CreateCollectionOperation::new
//! [`UpdateCollectionOperation::new`]: super::collection_meta_ops::UpdateCollectionOperation::new

use std::borrow::Cow;

use collection::operations::config_diff::HnswConfigDiff;
use collection::operations::types::{VectorsConfig, VectorsConfigDiff};
use segment::types::VectorName;
use validator::{Validate, ValidationErrors, ValidationErrorsKind};

use super::collection_meta_ops::{CreateCollection, UpdateCollection};

/// Maximum for `m` and `payload_m`.
pub const MAX_HNSW_M: usize = 2048;

/// Maximum for `ef_construct`.
pub const MAX_HNSW_EF_CONSTRUCT: usize = 10_000;

#[derive(Validate)]
struct HnswLimits {
    #[validate(range(max = MAX_HNSW_M))]
    m: Option<usize>,
    #[validate(range(max = MAX_HNSW_EF_CONSTRUCT))]
    ef_construct: Option<usize>,
    #[validate(range(max = MAX_HNSW_M))]
    payload_m: Option<usize>,
}

impl HnswLimits {
    fn check(config: Option<&HnswConfigDiff>) -> Result<(), ValidationErrors> {
        let Some(config) = config else {
            return Ok(());
        };
        #[expect(deprecated, reason = "`on_disk` is deprecated, and has no limit")]
        let HnswConfigDiff {
            m,
            ef_construct,
            full_scan_threshold: _,
            max_indexing_threads: _,
            on_disk: _,
            memory: _,
            payload_m,
            inline_storage: _,
            indexing_algorithm: _,
            indexing_effort: _,
        } = *config;
        Self {
            m,
            ef_construct,
            payload_m,
        }
        .validate()
    }
}

impl CreateCollection {
    /// Check the HNSW parameters against the limits for new requests, see the
    /// [module documentation](self).
    pub fn validate_hnsw_limits(&self) -> Result<(), ValidationErrors> {
        #[expect(
            deprecated,
            reason = "`on_disk_payload` is deprecated, and has no HNSW params"
        )]
        let CreateCollection {
            vectors,
            shard_number: _,
            sharding_method: _,
            replication_factor: _,
            write_consistency_factor: _,
            on_disk_payload: _,
            payload: _,
            id_tracker: _,
            rescoring_strategy: _,
            hnsw_config,
            wal_config: _,
            optimizers_config: _,
            quantization_config: _,
            sparse_vectors: _,
            strict_mode_config: _,
            uuid: _,
            metadata: _,
            created_at: _,
        } = self;

        let vectors = match vectors {
            VectorsConfig::Single(params) => nested(
                "hnsw_config",
                HnswLimits::check(params.hnsw_config.as_ref()),
            ),
            VectorsConfig::Multi(params) => per_vector(
                params
                    .iter()
                    .map(|(name, params)| (name.as_str(), params.hnsw_config.as_ref())),
            ),
        };

        let mut errors = ValidationErrors::new();
        add_nested(
            &mut errors,
            "hnsw_config",
            HnswLimits::check(hnsw_config.as_ref()),
        );
        add_nested(&mut errors, "vectors", vectors);
        into_result(errors)
    }
}

impl UpdateCollection {
    /// Check the HNSW parameters against the limits for new requests, see the
    /// [module documentation](self).
    pub fn validate_hnsw_limits(&self) -> Result<(), ValidationErrors> {
        let UpdateCollection {
            vectors,
            optimizers_config: _,
            params: _,
            hnsw_config,
            quantization_config: _,
            sparse_vectors: _,
            strict_mode_config: _,
            metadata: _,
            rescoring_strategy: _,
        } = self;

        let vectors = match vectors {
            Some(VectorsConfigDiff(params)) => per_vector(
                params
                    .iter()
                    .map(|(name, params)| (name.as_str(), params.hnsw_config.as_ref())),
            ),
            None => Ok(()),
        };

        let mut errors = ValidationErrors::new();
        add_nested(
            &mut errors,
            "hnsw_config",
            HnswLimits::check(hnsw_config.as_ref()),
        );
        add_nested(&mut errors, "vectors", vectors);
        into_result(errors)
    }
}

/// Check the HNSW config of each named vector. Errors are keyed by vector name.
fn per_vector<'a>(
    configs: impl Iterator<Item = (&'a VectorName, Option<&'a HnswConfigDiff>)>,
) -> Result<(), ValidationErrors> {
    let mut errors = ValidationErrors::new();
    for (name, config) in configs {
        add_nested(
            &mut errors,
            name.to_string(),
            nested("hnsw_config", HnswLimits::check(config)),
        );
    }
    into_result(errors)
}

/// Put `child` under `field`.
fn nested(
    field: &'static str,
    child: Result<(), ValidationErrors>,
) -> Result<(), ValidationErrors> {
    let mut errors = ValidationErrors::new();
    add_nested(&mut errors, field, child);
    into_result(errors)
}

/// Add the errors of `child`, if any, to `errors` under `field`. Unlike
/// [`ValidationErrors::merge_self`], `field` can be a runtime value, like a vector name.
fn add_nested(
    errors: &mut ValidationErrors,
    field: impl Into<Cow<'static, str>>,
    child: Result<(), ValidationErrors>,
) {
    if let Err(child) = child {
        errors
            .errors_mut()
            .insert(field.into(), ValidationErrorsKind::Struct(Box::new(child)));
    }
}

fn into_result(errors: ValidationErrors) -> Result<(), ValidationErrors> {
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::content_manager::collection_meta_ops::{
        CreateCollectionOperation, UpdateCollectionOperation,
    };

    fn create(body: Value) -> CreateCollection {
        serde_json::from_value(body).unwrap()
    }

    fn update(body: Value) -> UpdateCollection {
        serde_json::from_value(body).unwrap()
    }

    fn create_error(body: Value) -> String {
        CreateCollectionOperation::new("test".into(), create(body))
            .unwrap_err()
            .to_string()
    }

    fn update_error(body: Value) -> String {
        UpdateCollectionOperation::new("test".into(), update(body))
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn values_at_the_limits_are_accepted() {
        let hnsw = json!({"m": MAX_HNSW_M, "ef_construct": MAX_HNSW_EF_CONSTRUCT, "payload_m": MAX_HNSW_M});

        let body = json!({
            "vectors": {"image": {"size": 4, "distance": "Cosine", "hnsw_config": hnsw}},
            "hnsw_config": hnsw,
        });
        CreateCollectionOperation::new("test".into(), create(body)).unwrap();

        let body = json!({
            "vectors": {"image": {"hnsw_config": hnsw}},
            "hnsw_config": hnsw,
        });
        UpdateCollectionOperation::new("test".into(), update(body)).unwrap();
    }

    #[test]
    fn create_over_the_limits_is_rejected() {
        let vector = json!({"size": 4, "distance": "Cosine"});
        let cases = [
            (
                json!({"vectors": vector, "hnsw_config": {"m": 2049}}),
                "hnsw_config.m: value 2049 invalid, must be 2048 or smaller",
            ),
            (
                json!({"vectors": vector, "hnsw_config": {"ef_construct": 10001}}),
                "hnsw_config.ef_construct: value 10001 invalid, must be 10000 or smaller",
            ),
            (
                json!({"vectors": vector, "hnsw_config": {"payload_m": 2049}}),
                "hnsw_config.payload_m: value 2049 invalid, must be 2048 or smaller",
            ),
            (
                json!({"vectors": {"size": 4, "distance": "Cosine", "hnsw_config": {"m": 50000}}}),
                "vectors.hnsw_config.m: value 50000 invalid, must be 2048 or smaller",
            ),
            (
                json!({"vectors": {
                    "text": vector,
                    "image": {"size": 4, "distance": "Cosine", "hnsw_config": {"ef_construct": 1_000_000_000}},
                }}),
                "vectors.image.hnsw_config.ef_construct: value 1000000000 invalid, must be 10000 or smaller",
            ),
        ];
        for (body, expected) in cases {
            let error = create_error(body.clone());
            assert!(error.contains(expected), "{body}: {error}");
        }
    }

    #[test]
    fn update_over_the_limits_is_rejected() {
        let cases = [
            (
                json!({"hnsw_config": {"m": 50000}}),
                "hnsw_config.m: value 50000 invalid, must be 2048 or smaller",
            ),
            (
                json!({"vectors": {"image": {"hnsw_config": {"ef_construct": 10001}}}}),
                "vectors.image.hnsw_config.ef_construct: value 10001 invalid, must be 10000 or smaller",
            ),
            (
                json!({"vectors": {"": {"hnsw_config": {"payload_m": 2049}}}}),
                "hnsw_config.payload_m: value 2049 invalid, must be 2048 or smaller",
            ),
        ];
        for (body, expected) in cases {
            let error = update_error(body.clone());
            assert!(error.contains(expected), "{body}: {error}");
        }
    }

    /// Snapshot recovery and moving to cluster mode recreate a collection that exists already.
    /// It may exceed the limits, but the checks that applied before must still apply.
    #[test]
    fn existing_collection_skips_only_the_limits() {
        let body = json!({
            "vectors": {"size": 4, "distance": "Cosine", "hnsw_config": {"m": 1_000_000}},
            "hnsw_config": {"m": 1_000_000, "ef_construct": 1_000_000_000},
        });
        CreateCollectionOperation::for_existing_collection("test".into(), create(body)).unwrap();

        let body = json!({
            "vectors": {"size": 4, "distance": "Cosine"},
            "hnsw_config": {"ef_construct": 3},
        });
        let error = CreateCollectionOperation::for_existing_collection("test".into(), create(body))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("hnsw_config.ef_construct: value 3 invalid, must be 4 or larger"),
            "{error}",
        );
    }
}
