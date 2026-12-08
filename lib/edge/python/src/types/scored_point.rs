use bytemuck::TransparentWrapper;
use derive_more::Into;
use pyo3::prelude::*;
use segment::types::{PrefetchResult, PrefetchResults, ScoredPoint};

use super::PyOrderValue;
use crate::repr::*;
use crate::{PyPayload, PyPointId, PyVectorInternal};

#[pyclass(name = "ScoredPoint", from_py_object)]
#[derive(Clone, Debug, Into, TransparentWrapper)]
#[repr(transparent)]
pub struct PyScoredPoint(pub ScoredPoint);

#[pyclass_repr]
#[pymethods]
impl PyScoredPoint {
    #[getter]
    pub fn id(&self) -> PyPointId {
        PyPointId(self.0.id)
    }

    #[getter]
    pub fn version(&self) -> u64 {
        self.0.version
    }

    #[getter]
    pub fn score(&self) -> f32 {
        self.0.score
    }

    #[getter]
    pub fn vector(&self) -> Option<&PyVectorInternal> {
        self.0.vector.as_ref().map(PyVectorInternal::wrap_ref)
    }

    #[getter]
    pub fn payload(&self) -> Option<&PyPayload> {
        self.0.payload.as_ref().map(PyPayload::wrap_ref)
    }

    #[getter]
    pub fn order_value(&self) -> Option<PyOrderValue> {
        self.0.order_value.map(PyOrderValue::from)
    }

    /// Results of the point in each prefetch of the request, if the query set
    /// `with_prefetch_scores`. Element `i` belongs to `prefetches[i]` of the request,
    /// `None` if the point did not come out of that prefetch.
    #[getter]
    pub fn prefetch(&self) -> Option<Vec<Option<PyPrefetchResult>>> {
        self.0.prefetch.clone().map(PyPrefetchResult::wrap_results)
    }

    pub fn __repr__(&self) -> String {
        self.repr()
    }
}

impl PyScoredPoint {
    fn _getters(self) {
        // Every field should have a getter method
        let ScoredPoint {
            id: _,
            version: _,
            score: _,
            vector: _,
            payload: _,
            shard_key: _, // not relevant for Qdrant Edge
            order_value: _,
            location: _,
            prefetch: _,
        } = self.0;
    }
}

/// Result of a point in a single prefetch of a query.
#[pyclass(name = "PrefetchResult", from_py_object)]
#[derive(Clone, Debug, Into, TransparentWrapper)]
#[repr(transparent)]
pub struct PyPrefetchResult(pub PrefetchResult);

#[pyclass_repr]
#[pymethods]
impl PyPrefetchResult {
    /// Score the point had in this prefetch, before its parent fused or rescored it.
    /// `None` if the prefetch does not produce a score (no query, order by, sample).
    #[getter]
    pub fn score(&self) -> Option<f32> {
        self.0.score
    }

    /// Results of this prefetch's inner prefetches, in request order.
    /// `None` if this prefetch has no inner prefetches.
    #[getter]
    pub fn prefetch(&self) -> Option<Vec<Option<PyPrefetchResult>>> {
        self.0.prefetch.clone().map(PyPrefetchResult::wrap_results)
    }

    pub fn __repr__(&self) -> String {
        self.repr()
    }
}

impl PyPrefetchResult {
    fn wrap_results(results: PrefetchResults) -> Vec<Option<Self>> {
        results
            .into_iter()
            .map(|result| result.map(PyPrefetchResult))
            .collect()
    }

    fn _getters(self) {
        // Every field should have a getter method
        let PrefetchResult {
            score: _,
            prefetch: _,
        } = self.0;
    }
}
