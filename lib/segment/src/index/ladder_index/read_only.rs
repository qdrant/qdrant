use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use atomic_refcell::AtomicRefCell;
use common::types::{ScoredPointOffset, TelemetryDetail};
use common::universal_io::{CachedReadFs, UniversalReadFs};
use parking_lot::Mutex;
use sparse::common::types::DimId;

use super::data::LadderData;
use super::env::search_knobs;
use super::search::{IdSource, search};
use crate::common::operation_error::OperationResult;
use crate::common::operation_time_statistics::OperationDurationsAggregator;
use crate::data_types::query_context::VectorQueryContext;
use crate::data_types::vectors::QueryVector;
use crate::id_tracker::read_only_tracker_enum::ReadOnlyIdTrackerEnum;
use crate::index::field_index::CardinalityEstimation;
use crate::index::plain_vector_index::read_only::ReadOnlyPlainVectorIndex;
use crate::index::query_optimization::filter_checks::FilterChecks;
use crate::index::struct_payload_index::read_only::ReadOnlyStructPayloadIndex;
use crate::index::{UniversalReadExt, VectorIndexRead};
use crate::telemetry::VectorIndexSearchesTelemetry;
use crate::types::{Filter, SearchParams};
use crate::vector_storage::VectorStorageRead;
use crate::vector_storage::quantized::quantized_vectors::ReadOnlyQuantizedVectors;
use crate::vector_storage::read_only::VectorStorageReadEnum;

/// Read-only, generic-over-storage counterpart of [`super::LadderIndex`].
pub struct ReadOnlyLadderIndex<S: UniversalReadExt> {
    /// Serves what the ladder does not.
    plain: ReadOnlyPlainVectorIndex<S>,
    vector_storage: Arc<AtomicRefCell<VectorStorageReadEnum<S>>>,
    data: LadderData<S>,
    searches_telemetry: Arc<Mutex<OperationDurationsAggregator>>,
}

impl<S: UniversalReadExt> ReadOnlyLadderIndex<S> {
    /// Whether the vector index directory `path` holds a complete ladder index.
    pub fn exists(fs: &impl UniversalReadFs<File = S>, path: &Path) -> OperationResult<bool> {
        LadderData::<S>::exists(fs, path)
    }

    /// Schedule background prefetch of the files [`Self::open`] will read.
    pub fn preopen(fs: &impl CachedReadFs<File = S>, path: &Path) -> OperationResult<()>
    where
        S: 'static,
    {
        LadderData::<S>::preopen(fs, path)
    }

    /// Read-only mirror of `LadderIndex::open`: reads the coder and the leaf table through `fs`
    /// and keeps the records file open.
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        id_tracker: Arc<AtomicRefCell<ReadOnlyIdTrackerEnum<S>>>,
        vector_storage: Arc<AtomicRefCell<VectorStorageReadEnum<S>>>,
        quantized_vectors: Arc<AtomicRefCell<Option<ReadOnlyQuantizedVectors<S>>>>,
        payload_index: Arc<AtomicRefCell<ReadOnlyStructPayloadIndex<S>>>,
    ) -> OperationResult<Self> {
        let data = LadderData::open(fs, path)?;
        Ok(Self {
            plain: ReadOnlyPlainVectorIndex::open(
                id_tracker,
                vector_storage.clone(),
                quantized_vectors,
                payload_index,
            )?,
            vector_storage,
            data,
            searches_telemetry: OperationDurationsAggregator::new(),
        })
    }
}

impl<S: UniversalReadExt + 'static> VectorIndexRead for ReadOnlyLadderIndex<S> {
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
                IdSource::Index,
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
