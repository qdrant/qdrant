use std::fmt;

use pyo3::prelude::*;
use segment::types::HnswBuildDatatype;

use crate::repr::*;

/// Datatype an HNSW graph is built from, see `HnswIndexConfig.build_datatype`.
#[pyclass(name = "HnswBuildDatatype", from_py_object, eq, eq_int)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PyHnswBuildDatatype {
    /// The original vectors. Default.
    Float32,
    /// A temporary Turbo8 copy of the vectors: about as accurate as `Float32`.
    Turbo8,
    /// Temporary int8 scalar quantization of the vectors: faster than `Turbo8`, slightly lower
    /// recall.
    Int8,
}

#[pymethods]
impl PyHnswBuildDatatype {
    pub fn __repr__(&self) -> String {
        self.repr()
    }
}

impl Repr for PyHnswBuildDatatype {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let repr = match self {
            Self::Float32 => "Float32",
            Self::Turbo8 => "Turbo8",
            Self::Int8 => "Int8",
        };
        f.simple_enum::<Self>(repr)
    }
}

impl From<HnswBuildDatatype> for PyHnswBuildDatatype {
    fn from(build_datatype: HnswBuildDatatype) -> Self {
        match build_datatype {
            HnswBuildDatatype::Float32 => PyHnswBuildDatatype::Float32,
            HnswBuildDatatype::Turbo8 => PyHnswBuildDatatype::Turbo8,
            HnswBuildDatatype::Int8 => PyHnswBuildDatatype::Int8,
        }
    }
}

impl From<PyHnswBuildDatatype> for HnswBuildDatatype {
    fn from(build_datatype: PyHnswBuildDatatype) -> Self {
        match build_datatype {
            PyHnswBuildDatatype::Float32 => HnswBuildDatatype::Float32,
            PyHnswBuildDatatype::Turbo8 => HnswBuildDatatype::Turbo8,
            PyHnswBuildDatatype::Int8 => HnswBuildDatatype::Int8,
        }
    }
}
