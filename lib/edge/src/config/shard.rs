//! Edge shard configuration: user-facing params and conversion to/from SegmentConfig.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use common::fs::{atomic_save_json, read_json};
use segment::common::operation_error::{OperationError, OperationResult};
use segment::segment_constructor::cache_after_build::CacheAfterBuild;
use segment::types::{
    Distance, HnswConfig, Memory, PayloadStorageType, QuantizationConfig, SegmentConfig,
    VectorName, VectorNameBuf,
};
use serde::{Deserialize, Serialize};
use shard::operations::optimization::OptimizerThresholds;
use shard::optimizers::config::DenseVectorOptimizerConfig;
use wal::WalOptions;

use super::optimizers::EdgeOptimizersConfig;
use super::vectors::{EdgeSparseVectorParams, EdgeVectorParams};

/// File name for the persisted edge shard config.
pub(crate) const EDGE_CONFIG_FILE: &str = "edge_config.json";

/// Full configuration for an edge shard.
///
/// `vectors` and `sparse_vectors` define the stored data: when loading an existing shard they are
/// validated for compatibility against the segments if provided (non-empty), or taken from the
/// persisted config / the segments themselves if not.
///
/// Everything else is tunable and `None` means "not specified": when loading an existing shard
/// each parameter resolves through provided → persisted → derived from segments → default (see
/// [`EdgeConfig::fill_unspecified_from`]), so leaving a parameter unspecified keeps the shard as
/// it is, while a `Some` value explicitly overwrites it and existing segments converge to it
/// through the optimizers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct EdgeConfig {
    /// Deprecated: use `payload_memory` instead.
    /// If true, payload is stored on disk (mmap); otherwise in RAM. Same as
    /// `CollectionParams::on_disk_payload`. `None` defaults to on-disk when
    /// `payload_memory` is also unset — see [`EdgeConfig::payload_memory_placement`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[deprecated(since = "1.19.0", note = "Use `payload_memory` instead")]
    pub on_disk_payload: Option<bool>,
    /// Memory placement of the payload storage. Overrides the deprecated
    /// `on_disk_payload` flag if both are set. `pinned` is not supported for
    /// payload storage (defensively mapped to `cached`). Default: `cold`
    /// (`cached` if `on_disk_payload` is set to false).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_memory: Option<Memory>,
    /// Memory placement of the point id tracker in non-appendable segments.
    /// Unset means the deployment default (`pinned`, or `cold` in
    /// serverless-compatible mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_tracker_memory: Option<Memory>,
    /// Dense vector params per vector name.
    #[serde(default)]
    pub vectors: HashMap<VectorNameBuf, EdgeVectorParams>,
    /// Sparse vector params per vector name.
    #[serde(default)]
    pub sparse_vectors: HashMap<VectorNameBuf, EdgeSparseVectorParams>,
    /// Global HNSW config; per-vector override is in `vectors[].hnsw_config`.
    /// `None` defaults to [`HnswConfig::default`], see [`EdgeConfig::hnsw_config`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hnsw_config: Option<HnswConfig>,
    /// Global quantization config for all vectors
    /// Per-vector override in `vectors[].quantization_config`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization_config: Option<QuantizationConfig>,
    /// `None` defaults to [`EdgeOptimizersConfig::default`], see [`EdgeConfig::optimizers`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimizers: Option<EdgeOptimizersConfig>,
    /// WAL options for the shard. `None` keeps the WAL crate's defaults
    /// (32 MiB segment capacity). Override for embedded/mobile deployments
    /// where the default segment size is too large.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_options: Option<WalOptions>,
    /// Whether updates are written to a WAL. `None` means enabled. Fixed when the shard is
    /// created: loading with a different value fails.
    ///
    /// Without a WAL, updates are durable only once [`EdgeShard::flush`](crate::EdgeShard::flush)
    /// returns; a crash loses every update since the last flush. `wal_options` is ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_enabled: Option<bool>,
    /// Number of threads in the shard's search thread pool. The pool executes per-segment reads
    /// (search, scroll, count, facet, ...) in parallel and loads segments in parallel. `None` (the
    /// default) derives the count from the number of CPUs, matching the core search runtime — see
    /// [`EdgeConfig::search_thread_count`].
    /// Unless pools are supplied externally, read-only followers create a separate load pool
    /// with this thread count for open and live reload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_search_threads: Option<usize>,
    /// Pin every thread of this shard's search pool to the given CPU core: bounds the shard's
    /// search compute to one core while keeping the pool's IO overlap. Best-effort. `None` (the
    /// default) leaves thread placement to the OS scheduler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_pool_core: Option<usize>,
}

impl EdgeConfig {
    /// Reject config the engine can't build. Call on config for a new shard or a new vector.
    pub(crate) fn validate(&self) -> OperationResult<()> {
        for (name, params) in &self.sparse_vectors {
            params.validate(name)?;
        }
        Ok(())
    }

    /// Start building an [`EdgeConfig`] with a fluent API.
    pub fn builder() -> crate::builders::EdgeConfigBuilder {
        crate::builders::EdgeConfigBuilder::new()
    }

    /// Effective payload storage location: on-disk unless explicitly set to `false`
    /// via `on_disk_payload`, or overridden by `payload_memory`.
    pub fn on_disk_payload(&self) -> bool {
        self.payload_memory_placement().is_cold()
    }

    /// Effective memory placement of the payload storage: [`Self::requested_payload_memory`],
    /// defaulting to `cold` (on-disk) when neither parameter is set.
    pub fn payload_memory_placement(&self) -> Memory {
        self.requested_payload_memory().unwrap_or(Memory::Cold)
    }

    /// Requested memory placement of the payload storage, resolving `payload_memory` against
    /// the deprecated `on_disk_payload` flag. `None` if neither is set.
    #[allow(deprecated)]
    pub fn requested_payload_memory(&self) -> Option<Memory> {
        Memory::resolve(
            self.payload_memory,
            self.on_disk_payload.map(Memory::from_on_disk),
        )
    }

    /// Effective global HNSW config: [`HnswConfig::default`] unless explicitly set.
    pub fn hnsw_config(&self) -> HnswConfig {
        self.hnsw_config.unwrap_or_default()
    }

    /// Effective WAL mode: enabled unless explicitly disabled.
    pub fn wal_enabled(&self) -> bool {
        self.wal_enabled.unwrap_or(true)
    }

    /// Effective optimizers config: [`EdgeOptimizersConfig::default`] unless explicitly set.
    pub fn optimizers(&self) -> EdgeOptimizersConfig {
        self.optimizers.clone().unwrap_or_default()
    }

    /// Fill parameters left unspecified from `base`, keeping explicitly provided values.
    ///
    /// Chained over the fallback layers of [`EdgeShard::load`](crate::EdgeShard::load):
    /// provided → persisted → derived from segments → default.
    ///
    /// For tunables, unspecified means `None`. For `vectors` and `sparse_vectors` it means an
    /// empty map: a non-empty map is taken as-is (never merged element-wise) — those define the
    /// stored data, so the load path validates them against existing segments instead of
    /// converging via the optimizers like the tunables do.
    #[allow(deprecated)]
    pub fn fill_unspecified_from(self, base: &EdgeConfig) -> Self {
        let Self {
            on_disk_payload,
            payload_memory,
            id_tracker_memory,
            vectors,
            sparse_vectors,
            hnsw_config,
            quantization_config,
            optimizers,
            wal_options,
            wal_enabled,
            max_search_threads,
            search_pool_core,
        } = self;
        // The legacy flag and its replacement describe one setting: take both from whichever
        // layer specifies either, so a base `payload_memory` never overrides a provided
        // `on_disk_payload`.
        let (on_disk_payload, payload_memory) =
            if on_disk_payload.is_some() || payload_memory.is_some() {
                (on_disk_payload, payload_memory)
            } else {
                (base.on_disk_payload, base.payload_memory)
            };
        Self {
            on_disk_payload,
            payload_memory,
            id_tracker_memory: id_tracker_memory.or(base.id_tracker_memory),
            vectors: if vectors.is_empty() {
                base.vectors.clone()
            } else {
                vectors
            },
            sparse_vectors: if sparse_vectors.is_empty() {
                base.sparse_vectors.clone()
            } else {
                sparse_vectors
            },
            hnsw_config: hnsw_config.or(base.hnsw_config),
            quantization_config: quantization_config.or_else(|| base.quantization_config.clone()),
            optimizers: optimizers.or_else(|| base.optimizers.clone()),
            wal_options: wal_options.or_else(|| base.wal_options.clone()),
            wal_enabled: wal_enabled.or(base.wal_enabled),
            max_search_threads: max_search_threads.or(base.max_search_threads),
            search_pool_core: search_pool_core.or(base.search_pool_core),
        }
    }

    /// Accumulate the config derived from one more segment into `acc`.
    ///
    /// Building block for the "derived from segments" layer of the config fallback chain: fold
    /// this over *all* segments, so that a segment carrying no information about a parameter
    /// (e.g. a plain appendable segment says nothing about HNSW) never masks one that does (an
    /// indexed segment carries the actual build parameters). Fold in a deterministic segment
    /// order: when segments disagree on a parameter, the first one providing it wins.
    pub(crate) fn fold_from_segment_config(acc: Option<Self>, segment: &SegmentConfig) -> Self {
        let derived = Self::from_segment_config(segment);
        match acc {
            Some(acc) => acc.fill_unspecified_from(&derived),
            None => derived,
        }
    }

    /// Build from existing segment config. Fills all parameters that can be inferred.
    #[allow(deprecated)]
    pub fn from_segment_config(segment: &SegmentConfig) -> Self {
        let SegmentConfig {
            vector_data,
            sparse_vector_data,
            payload_storage_type,
            id_tracker_memory,
        } = segment;

        let vectors = vector_data
            .iter()
            .map(|(name, v)| (name.clone(), EdgeVectorParams::from_vector_data_config(v)))
            .collect();

        let sparse_vectors = sparse_vector_data
            .iter()
            .map(|(name, s)| {
                (
                    name.clone(),
                    EdgeSparseVectorParams::from_sparse_vector_data_config(s),
                )
            })
            .collect();

        let on_disk_payload = payload_storage_type.is_cold();

        // Infer global hnsw_config from per-vector HNSW configs when all agree
        let hnsw_configs: Vec<HnswConfig> = vector_data
            .values()
            .filter_map(|v| match &v.index {
                segment::types::Indexes::Plain {} => None,
                segment::types::Indexes::Hnsw(h) => Some(*h),
            })
            .collect();
        let hnsw_config = hnsw_configs.first().and_then(|first| {
            if hnsw_configs.iter().all(|h| h == first) {
                Some(*first)
            } else {
                None
            }
        });

        Self {
            on_disk_payload: Some(on_disk_payload),
            payload_memory: Some(payload_storage_type.memory()),
            id_tracker_memory: *id_tracker_memory,
            vectors,
            sparse_vectors,
            hnsw_config,
            quantization_config: None,
            optimizers: None,
            wal_options: None,
            wal_enabled: None,
            max_search_threads: None,
            search_pool_core: None,
        }
    }

    /// Resolve the configured [`max_search_threads`](Self::max_search_threads) into a concrete
    /// thread count. `None` derives the count from the number of CPUs, matching the core search
    /// runtime (`common::defaults::search_thread_count`).
    pub fn search_thread_count(&self) -> usize {
        common::defaults::search_thread_count(self.max_search_threads.unwrap_or(0))
    }

    /// Check compatibility with a segment config (e.g. loaded segment).
    pub fn check_compatible_with_segment_config(
        &self,
        other: &SegmentConfig,
    ) -> Result<(), String> {
        self.plain_segment_config().check_compatible(other)
    }

    /// Segment config for creating appendable segments only.
    /// Does not contain any HNSW configuration (plain index only).
    pub fn plain_segment_config(&self) -> SegmentConfig {
        self.segment_optimizer_config().plain_segment_config()
    }

    /// All vector names (dense and sparse) currently present in this config.
    ///
    /// Must cover both kinds: a segment's `vector_data` holds dense and sparse vectors together,
    /// so the optimizer merge consults this set for both.
    pub fn vector_names(&self) -> HashSet<VectorNameBuf> {
        self.vectors
            .keys()
            .chain(self.sparse_vectors.keys())
            .cloned()
            .collect()
    }

    /// Build segment optimizer config from this config (for blocking optimizers).
    /// Use this instead of converting to SegmentConfig first.
    pub fn segment_optimizer_config(&self) -> shard::optimizers::config::SegmentOptimizerConfig {
        use shard::optimizers::config::SegmentOptimizerConfig;

        let dense_vectors = self
            .vectors
            .iter()
            .map(|(name, p)| (name.clone(), self.dense_vector_optimizer_config(p)))
            .collect();

        let sparse_vectors = self
            .sparse_vectors
            .iter()
            .map(|(name, p)| (name.clone(), p.to_sparse_vector_optimizer_config()))
            .collect();

        SegmentOptimizerConfig {
            payload_storage_type: PayloadStorageType::from_memory(self.payload_memory_placement()),
            id_tracker_memory: self.id_tracker_memory,
            dense_vectors,
            sparse_vectors,
            live_vector_names: None,
            payload_schema: None,
            large_segment: None,
            // The serverless indexer reads the built segment to meter and upload it, then deletes
            // it. Evicting its cache would only make both reads go to disk.
            cache_after_build: if cfg!(feature = "serverless") {
                CacheAfterBuild::Keep
            } else {
                CacheAfterBuild::Drop
            },
            temp_segment_absorb_max_points: 0,
        }
    }

    pub(super) fn dense_vector_optimizer_config(
        &self,
        params: &EdgeVectorParams,
    ) -> DenseVectorOptimizerConfig {
        params.to_dense_vector_optimizer_config(
            &self.hnsw_config(),
            self.quantization_config.as_ref(),
        )
    }

    /// Return vector data config for a named vector (for read-only use, e.g. query).
    /// Uses plain index; for optimizer/segment creation use segment_optimizer_config or plain_segment_config.
    pub fn vector_data_config(
        &self,
        name: &VectorNameBuf,
    ) -> Option<segment::types::VectorDataConfig> {
        self.vectors
            .get(name)
            .map(|p| self.dense_vector_optimizer_config(p).plain())
    }

    /// Distance of a named vector, mirroring `CollectionParams::get_distance`:
    /// sparse vectors always score with `Dot`.
    pub fn get_distance(&self, vector_name: &VectorName) -> OperationResult<Distance> {
        if let Some(params) = self.vectors.get(vector_name) {
            Ok(params.distance)
        } else if self.sparse_vectors.contains_key(vector_name) {
            Ok(Distance::Dot)
        } else {
            Err(OperationError::vector_name_not_exists(vector_name))
        }
    }

    pub fn optimizer_thresholds(&self, num_indexing_threads: usize) -> OptimizerThresholds {
        let optimizers = self.optimizers();
        OptimizerThresholds {
            memmap_threshold_kb: usize::MAX,
            indexing_threshold_kb: optimizers.get_indexing_threshold_kb(),
            max_segment_size_kb: optimizers.get_max_segment_size_kb(num_indexing_threads),
            deferred_internal_id: None,
        }
    }

    pub fn save(&self, path: &Path) -> OperationResult<()> {
        let config_path = path.join(EDGE_CONFIG_FILE);
        atomic_save_json(&config_path, self).map_err(|e| {
            OperationError::service_error(format!(
                "failed to write {}: {}",
                config_path.display(),
                e
            ))
        })
    }

    pub fn load(path: &Path) -> Option<OperationResult<Self>> {
        let config_path = path.join(EDGE_CONFIG_FILE);
        match fs_err::exists(&config_path) {
            Ok(false) => return None,
            Err(e) => return Some(Err(OperationError::from(e))),
            Ok(true) => {}
        }
        Some(read_json(&config_path).map_err(OperationError::from))
    }

    pub fn set_hnsw_config(&mut self, hnsw_config: HnswConfig) {
        self.hnsw_config = Some(hnsw_config);
    }

    pub fn set_vector_hnsw_config(
        &mut self,
        vector_name: &str,
        hnsw_config: HnswConfig,
    ) -> OperationResult<()> {
        let name = VectorNameBuf::from(vector_name);
        let params = self
            .vectors
            .get_mut(&name)
            .ok_or_else(|| OperationError::vector_name_not_exists(vector_name))?;
        params.hnsw_config = Some(hnsw_config);
        Ok(())
    }

    pub fn set_optimizers_config(&mut self, optimizers: EdgeOptimizersConfig) {
        self.optimizers = Some(optimizers);
    }
}

#[cfg(test)]
mod tests {
    use segment::types::{Distance, Indexes, VectorDataConfig, VectorStorageType};

    use super::*;

    fn segment_config(index: Indexes) -> SegmentConfig {
        SegmentConfig {
            vector_data: HashMap::from([(
                "vec".to_string(),
                VectorDataConfig {
                    size: 4,
                    distance: Distance::Dot,
                    storage_type: VectorStorageType::ChunkedMmap,
                    index,
                    quantization_config: None,
                    multivector_config: None,
                    datatype: None,
                },
            )]),
            sparse_vector_data: HashMap::new(),
            payload_storage_type: PayloadStorageType::from_on_disk_payload(true),
            id_tracker_memory: None,
        }
    }

    /// A plain (appendable) segment carries no HNSW parameters; folding must not let it mask an
    /// indexed segment's actual build parameters, regardless of segment order.
    #[test]
    fn fold_derives_hnsw_from_indexed_segment_regardless_of_order() {
        let hnsw = HnswConfig {
            m: 32,
            ..HnswConfig::default()
        };
        let plain = segment_config(Indexes::Plain {});
        let indexed = segment_config(Indexes::Hnsw(hnsw));

        for segments in [[&plain, &indexed], [&indexed, &plain]] {
            let derived = segments
                .into_iter()
                .fold(None, |acc, segment| {
                    Some(EdgeConfig::fold_from_segment_config(acc, segment))
                })
                .unwrap();
            assert_eq!(derived.hnsw_config, Some(hnsw));
            assert!(derived.vectors.contains_key("vec"));
        }
    }

    #[test]
    #[allow(deprecated)]
    fn memory_overrides_legacy_on_disk_flags() {
        let config = EdgeConfig {
            on_disk_payload: Some(true),
            payload_memory: Some(Memory::Cached),
            id_tracker_memory: Some(Memory::Cold),
            vectors: HashMap::from([(
                "vec".to_string(),
                EdgeVectorParams {
                    size: 4,
                    distance: Distance::Dot,
                    on_disk: Some(true),
                    memory: Some(Memory::Cached),
                    multivector_config: None,
                    datatype: None,
                    quantization_config: None,
                    hnsw_config: None,
                },
            )]),
            sparse_vectors: HashMap::from([(
                "sp".to_string(),
                EdgeSparseVectorParams {
                    full_scan_threshold: None,
                    on_disk: Some(true),
                    memory: Some(Memory::Cached),
                    modifier: None,
                    datatype: None,
                },
            )]),
            hnsw_config: None,
            quantization_config: None,
            optimizers: None,
            wal_options: None,
            wal_enabled: None,
            max_search_threads: None,
            search_pool_core: None,
        };

        assert_eq!(config.payload_memory_placement(), Memory::Cached);
        assert!(!config.on_disk_payload());

        let dense = config
            .vectors
            .get("vec")
            .unwrap()
            .to_dense_vector_optimizer_config(&HnswConfig::default(), None);
        assert_eq!(dense.memory_placement(), Some(Memory::Cached));

        let sparse = config
            .sparse_vectors
            .get("sp")
            .unwrap()
            .to_sparse_vector_optimizer_config();
        assert_eq!(sparse.memory_placement(), Some(Memory::Cached));

        let optimizer = config.segment_optimizer_config();
        assert_eq!(
            optimizer.payload_storage_type,
            PayloadStorageType::from_memory(Memory::Cached)
        );
        assert_eq!(optimizer.id_tracker_memory, Some(Memory::Cold));
    }

    #[test]
    #[allow(deprecated)]
    fn legacy_on_disk_still_resolves_when_memory_unset() {
        let config = EdgeConfig {
            on_disk_payload: Some(false),
            payload_memory: None,
            id_tracker_memory: None,
            vectors: HashMap::from([(
                "vec".to_string(),
                EdgeVectorParams {
                    size: 4,
                    distance: Distance::Dot,
                    on_disk: Some(true),
                    memory: None,
                    multivector_config: None,
                    datatype: None,
                    quantization_config: None,
                    hnsw_config: None,
                },
            )]),
            sparse_vectors: HashMap::new(),
            hnsw_config: None,
            quantization_config: None,
            optimizers: None,
            wal_options: None,
            wal_enabled: None,
            max_search_threads: None,
            search_pool_core: None,
        };

        assert_eq!(config.payload_memory_placement(), Memory::Cached);
        let dense = config
            .vectors
            .get("vec")
            .unwrap()
            .to_dense_vector_optimizer_config(&HnswConfig::default(), None);
        assert_eq!(dense.memory_placement(), Some(Memory::Cold));
    }
}
