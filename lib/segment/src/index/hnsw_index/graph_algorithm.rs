//! How the main graph of an HNSW index is built. Searches work the same way on graphs built by
//! any algorithm. Payload block graphs, healing, small segments and vectors an algorithm does not
//! support are always built by HNSW insertion, with `ef_construct`.
//!
//! Resolved by whoever starts the build, from the collection config and the feature flags, and
//! sent as is to a remote indexer, so that it builds what the local build would, whatever its
//! own version and flags.

use crate::types::IndexingEffort;

/// The algorithm of the main graph, with its parameters.
///
/// A new algorithm, or a version of one with other parameters, is a new variant here and a new
/// case of the `IndexingGraphAlgorithm` oneof of remote indexing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MainGraphAlgorithm {
    /// Insert the points one by one. `ef_construct` controls the quality.
    Hnsw,
    /// PiPNN where it applies (large enough segments, vectors with a matrix scorer, no GPU),
    /// HNSW insertion otherwise.
    Pipnn(PipnnSettings),
}

/// The paper's multi-level fanout, "10 on the top level, 3 on the second level" (section 4.1).
const DEFAULT_FANOUT: [usize; 2] = [10, 3];

/// The tunable parameters of a PiPNN build. The rest of the partitioning keeps its defaults,
/// and the seed is drawn by each build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipnnSettings {
    /// Nearest neighbors each point keeps per leaf.
    pub leaf_k: usize,
    /// Reservoir capacity per point, as a multiple of the level's degree limit.
    pub reservoir_factor: usize,
    /// To how many nearest leaders the partitioning assigns each point, by recursion depth
    /// (multi-level fanout). 1 beyond the list.
    pub fanout: Vec<usize>,
}

impl Default for PipnnSettings {
    /// The paper's default leaf k is 2, and it finds that "3 or 4 would also suffice"
    /// (appendix A.3). It found reservoirs of 64 to 192 slots for a degree of 64 about equally
    /// good with a final prune (appendix A.5).
    fn default() -> Self {
        Self {
            leaf_k: 4,
            reservoir_factor: 2,
            fanout: DEFAULT_FANOUT.to_vec(),
        }
    }
}

impl IndexingEffort {
    /// The PiPNN settings of this effort.
    pub fn pipnn_settings(self) -> PipnnSettings {
        match self {
            // The paper's leaf k, and reservoirs of the degree limit, the smallest that the
            // paper found as good with a final prune
            IndexingEffort::Low => PipnnSettings {
                leaf_k: 2,
                reservoir_factor: 1,
                fanout: DEFAULT_FANOUT.to_vec(),
            },
            IndexingEffort::Medium => PipnnSettings::default(),
            // Twice the candidates of `Medium` per leaf, and twice the reservoirs to keep them.
            // The efforts are not calibrated against HNSW's `ef_construct` yet.
            IndexingEffort::High => PipnnSettings {
                leaf_k: 8,
                reservoir_factor: 4,
                fanout: DEFAULT_FANOUT.to_vec(),
            },
        }
    }
}
