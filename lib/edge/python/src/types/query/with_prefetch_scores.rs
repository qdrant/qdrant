use bytemuck::TransparentWrapper;
use derive_more::Into;
use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use segment::data_types::with_prefetch_scores::WithPrefetchScores;

use crate::repr::*;

#[derive(Clone, Debug, Into, TransparentWrapper)]
#[repr(transparent)]
pub struct PyWithPrefetchScores(pub WithPrefetchScores);

impl FromPyObject<'_, '_> for PyWithPrefetchScores {
    type Error = PyErr;

    fn extract(with_prefetch_scores: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        #[derive(FromPyObject)]
        enum Helper {
            Bool(bool),
        }

        fn _variants(with_prefetch_scores: WithPrefetchScores) {
            match with_prefetch_scores {
                WithPrefetchScores::Bool(_) => {}
            }
        }

        let with_prefetch_scores = match with_prefetch_scores.extract()? {
            Helper::Bool(bool) => WithPrefetchScores::Bool(bool),
        };

        Ok(Self(with_prefetch_scores))
    }
}

impl<'py> IntoPyObject<'py> for PyWithPrefetchScores {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr; // Infallible?

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        IntoPyObject::into_pyobject(&self, py)
    }
}

impl<'py> IntoPyObject<'py> for &PyWithPrefetchScores {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr; // Infallible?

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        match &self.0 {
            WithPrefetchScores::Bool(bool) => bool.into_bound_py_any(py),
        }
    }
}

impl Repr for PyWithPrefetchScores {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            WithPrefetchScores::Bool(bool) => bool.fmt(f),
        }
    }
}
