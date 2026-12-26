//! Quantization ladder index for segments read from object storage.
//!
//! A prototype built where the segment config asks for HNSW, unless the environment turns it
//! off (see [`env`]). Points are grouped in leaves by a k-means (see [`leaves`]); a leaf holds one
//! record per point: its offset and the first two stages of nested codes along principal
//! directions. A file of final codes holds every direction of a point at more bits, then its external id
//! and version (see [`final_order`]). A search ranks the leaves by a table of coded centroids
//! in RAM, picks the parts of the best leaves by a table of coded cells (see [`cells`]), reads
//! their records in one round, estimates the scores from the codes and scores the best candidates
//! from their final codes in a second round. It reads neither the vector storage nor, on a
//! read-only segment, the id tracker.
//!
//! A filtered search reads cells of leaves or the points it lists (see [`search`]). Exact searches
//! and queries other than the nearest points scan the storage as on a segment without an index.

mod alive;
mod build;
mod byte_rows;
mod candidates;
mod cells;
mod codes;
mod config;
mod coverage;
mod data;
mod encode;
pub mod env;
mod estimates;
mod final_code;
mod final_order;
mod index;
mod leaves;
mod limits;
mod listed_form;
mod matching;
mod pca;
mod plan_kinds;
mod points;
mod points_plan;
mod projection;
pub mod read_only;
mod rng;
mod router;
mod search;
mod split;
mod tenant_blocks;
#[cfg(test)]
mod tests;
mod tree;
mod widest;

pub use self::config::LadderConfig;
pub use self::data::LadderData;
pub use self::index::{LadderIndex, LadderIndexOpenArgs, ladder_build_wanted};
pub use self::plan_kinds::{FilterPlanKind, filter_plan_counts};
