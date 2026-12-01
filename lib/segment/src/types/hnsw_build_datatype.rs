use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::common::anonymize::Anonymize;

/// Datatype an HNSW graph is built from, see `hnsw_config.build_datatype`.
#[derive(
    Copy, Clone, Debug, Default, Eq, PartialEq, Hash, Deserialize, Serialize, JsonSchema, Anonymize,
)]
#[serde(rename_all = "snake_case")]
#[anonymize(false)]
pub enum HnswBuildDatatype {
    /// The original vectors. Default.
    #[default]
    Float32,
    /// A temporary Turbo8 copy of the vectors: about as accurate as `float32`.
    Turbo8,
    /// Temporary int8 scalar quantization of the vectors: faster than `turbo8`, slightly lower
    /// recall.
    Int8,
}
