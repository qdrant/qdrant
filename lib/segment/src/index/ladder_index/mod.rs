//! Quantization ladder index for segments read from object storage.
//!
//! A prototype built where the segment config asks for HNSW, unless the environment turns it
//! off (see [`env`]). Points are grouped in leaves by a flat k-means; a leaf holds one record per point:
//! its offset and the first two stages of nested codes along principal directions. A file of
//! final codes holds, by point offset, every direction of a point at more bits, then its
//! external id and version. A search ranks the leaves by a table of coded centroids in RAM, reads the
//! records of the best leaves in one round, estimates the scores from the codes and scores the
//! best candidates from their final codes in a second round. It reads neither the vector
//! storage nor, on a read-only segment, the id tracker.
//!
//! Filtered and non-nearest queries scan the storage as on a segment without an index.

mod build;
pub mod codes;
mod config;
mod data;
pub mod env;
mod final_code;
mod index;
pub mod kmeans;
pub mod pca;
pub mod read_only;
pub mod rng;
pub mod router;
mod search;
#[cfg(test)]
mod tests;
pub mod tree;

pub use self::config::LadderConfig;
pub use self::data::LadderData;
pub use self::index::{LadderIndex, LadderIndexOpenArgs, ladder_build_wanted};
pub use self::search::{FilterPlanKind, filter_plan_counts};
