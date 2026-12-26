use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::types::{PointOffsetType, ScoredPointOffset, TelemetryDetail};
use common::universal_io::{MmapFile, MmapFs};
use parking_lot::Mutex;
use sparse::common::types::DimId;

use super::build::build_ladder;
use super::config::{LadderConfig, ladder_files};
use super::data::LadderData;
use super::env::{kept_block_bytes, ladder_enabled, search_knobs};
use super::final_order::blocks_of_tenants;
use super::search::{IdSource, search};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::common::operation_time_statistics::OperationDurationsAggregator;
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::{QueryVector, VectorRef};
use crate::id_tracker::IdTrackerEnum;
use crate::index::field_index::CardinalityEstimation;
use crate::index::plain_vector_index::PlainVectorIndex;
use crate::index::query_optimization::filter_checks::FilterChecks;
use crate::index::struct_payload_index::StructPayloadIndex;
use crate::index::{VectorIndex, VectorIndexRead};
use crate::telemetry::VectorIndexSearchesTelemetry;
use crate::types::{Distance, Filter, SearchParams, VectorDataConfig};
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead};

/// Segments below this size keep their HNSW index: the ladder needs enough points for its
/// principal directions and leaves.
const MIN_POINTS: usize = 1_000;

/// Whether an index build of `vector_config` over `available_vectors` vectors should make a
/// ladder index where the config asks for HNSW.
pub fn ladder_build_wanted(vector_config: &VectorDataConfig, available_vectors: usize) -> bool {
    let VectorDataConfig {
        size: _,
        distance,
        storage_type: _,
        index: _,
        quantization_config: _,
        multivector_config,
        datatype: _,
    } = vector_config;
    // Estimates are dot products
    let distance_supported = match distance {
        Distance::Cosine | Distance::Dot => true,
        Distance::Euclid | Distance::Manhattan => false,
    };
    ladder_enabled()
        && distance_supported
        && multivector_config.is_none()
        && available_vectors >= MIN_POINTS
}

pub struct LadderIndexOpenArgs<'a> {
    pub path: &'a Path,
    pub id_tracker: Arc<AtomicRefCell<IdTrackerEnum>>,
    pub vector_storage: Arc<AtomicRefCell<VectorStorageEnum>>,
    pub quantized_vectors: Arc<AtomicRefCell<Option<QuantizedVectors>>>,
    pub payload_index: Arc<AtomicRefCell<StructPayloadIndex>>,
}

/// Ladder index of a local segment. See the [module](super) docs.
#[derive(Debug)]
pub struct LadderIndex {
    /// Serves what the ladder does not.
    plain: PlainVectorIndex,
    vector_storage: Arc<AtomicRefCell<VectorStorageEnum>>,
    path: PathBuf,
    /// Boxed: the coders make it much larger than the other indexes.
    data: Box<LadderData<MmapFile>>,
    searches_telemetry: Arc<Mutex<OperationDurationsAggregator>>,
}

impl LadderIndex {
    /// Whether the vector index directory `path` holds a complete ladder index.
    pub fn exists(path: &Path) -> bool {
        LadderConfig::get_config_path(path).exists()
    }

    pub fn open(args: LadderIndexOpenArgs<'_>) -> OperationResult<Self> {
        let LadderIndexOpenArgs {
            path,
            id_tracker,
            vector_storage,
            quantized_vectors,
            payload_index,
        } = args;
        let data = Box::new(LadderData::open(&MmapFs, path)?);
        Ok(Self {
            plain: PlainVectorIndex::new(
                id_tracker,
                vector_storage.clone(),
                quantized_vectors,
                payload_index,
            ),
            vector_storage,
            path: path.to_owned(),
            data,
            searches_telemetry: OperationDurationsAggregator::new(),
        })
    }

    /// Builds the index on `num_threads` threads, then opens it.
    pub fn build(
        args: LadderIndexOpenArgs<'_>,
        num_threads: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<Self> {
        if Self::exists(args.path) {
            log::warn!(
                "Ladder index already exists at {:?}, skipping building",
                args.path
            );
            debug_assert!(false);
            return Self::open(args);
        }

        let pool = rayon::ThreadPoolBuilder::new()
            .thread_name(|idx| format!("ladder-build-{idx}"))
            .num_threads(num_threads.max(1))
            .build()?;
        {
            let id_tracker = args.id_tracker.borrow();
            let vector_storage = args.vector_storage.borrow();
            let slots = vector_storage.total_vector_count();
            let blocks = blocks_of_tenants(&args.payload_index.borrow(), slots)?;
            let kept_block_bytes = kept_block_bytes();
            pool.install(|| {
                build_ladder(
                    args.path,
                    &*vector_storage,
                    &*id_tracker,
                    &blocks,
                    kept_block_bytes,
                    stopped,
                )
            })?;
        }
        Self::open(args)
    }

    pub fn config(&self) -> &LadderConfig {
        self.data.config()
    }

    /// Heap RAM of the coder and the leaf table, in bytes.
    pub fn ram_bytes(&self) -> usize {
        self.data.ram_bytes()
    }
}

impl VectorIndexRead for LadderIndex {
    fn search(
        &self,
        vectors: &[&QueryVector],
        filter: Option<&Filter>,
        top: usize,
        params: Option<&SearchParams>,
        query_context: &VectorQueryContext,
    ) -> OperationResult<Vec<Vec<ScoredPointOffset>>> {
        let knobs = search_knobs();
        self.plain.with_view(|view| {
            search(
                &self.data,
                &view,
                &knobs,
                // The versions of a segment open for writes move on after the build
                IdSource::Tracker,
                &self.searches_telemetry,
                vectors,
                filter,
                top,
                params,
                query_context,
            )
        })
    }

    fn filter_checks(
        &self,
        query_vectors: &[QueryVector],
        cardinality: &CardinalityEstimation,
        top: usize,
        params: Option<&SearchParams>,
    ) -> OperationResult<FilterChecks> {
        // Filtered queries go through the plain scan
        self.plain
            .filter_checks(query_vectors, cardinality, top, params)
    }

    fn get_telemetry_data(&self, detail: TelemetryDetail) -> VectorIndexSearchesTelemetry {
        let mut telemetry = self.plain.get_telemetry_data(detail);
        // No slot of its own in the telemetry: reported as the indexed unfiltered search
        telemetry.unfiltered_hnsw = self.searches_telemetry.lock().get_statistics(detail);
        telemetry
    }

    fn indexed_vector_count(&self) -> usize {
        self.data.config().indexed_vector_count
    }

    fn size_of_searchable_vectors_in_bytes(&self) -> usize {
        self.vector_storage
            .borrow()
            .size_of_available_vectors_in_bytes()
    }

    fn fill_idf_statistics(
        &self,
        _idf: &mut HashMap<DimId, usize>,
        corpus: Option<&Filter>,
        _is_stopped: &AtomicBool,
    ) -> OperationResult<usize> {
        // A dense index doesn't track IDF and contributes no df counts.
        Ok(match corpus {
            None => self.indexed_vector_count(),
            Some(_) => 0,
        })
    }

    fn is_index(&self) -> bool {
        true
    }
}

impl VectorIndex for LadderIndex {
    fn files(&self) -> Vec<PathBuf> {
        ladder_files(&self.path, self.data.config())
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        self.files()
    }

    fn update_vector(
        &mut self,
        _id: PointOffsetType,
        _vector: Option<VectorRef>,
    ) -> OperationResult<()> {
        Err(OperationError::service_error("Cannot update ladder index"))
    }

    fn delete_vector(&mut self, id: PointOffsetType) -> OperationResult<bool> {
        // The index is immutable; search skips vectors deleted in storage.
        self.plain.delete_vector(id)
    }

    fn update_vector_raw(
        &mut self,
        _id: PointOffsetType,
        _vector: Option<&[u8]>,
    ) -> OperationResult<()> {
        Err(OperationError::service_error("Cannot update ladder index"))
    }
}
