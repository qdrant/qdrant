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
