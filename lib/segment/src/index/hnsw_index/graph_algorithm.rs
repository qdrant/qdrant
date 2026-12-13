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
    /// PiPNN where it applies (large enough segments, vectors with a matrix scorer), HNSW
    /// insertion otherwise. PiPNN scores on the GPU if the build has one that takes the
    /// vectors, and on the CPU if not.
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

// The efforts were placed against HNSW's `ef_construct` on glove-100, cohere-wiki-1M and
// dbpedia-openai-1M: each gives about the graph quality of HNSW at the
// `IndexingEffort::default_ef_construct` of the same effort, at the same search `ef`. The fanout
// sets the build time; a larger leaf k and reservoirs mainly make the graph denser.
impl IndexingEffort {
    /// The PiPNN settings of this effort.
    pub fn pipnn_settings(self) -> PipnnSettings {
        match self {
            // Each point in about 10 leaves instead of the 14 of `Medium`, builds in about 0.75x
            // of its time. About the quality of HNSW at `ef_construct` 64.
            IndexingEffort::Low => PipnnSettings {
                leaf_k: 4,
                reservoir_factor: 2,
                fanout: vec![5, 2],
            },
            // The default. About the quality of HNSW at `ef_construct` 100, and builds in 0.56x
            // of the time of `High`.
            IndexingEffort::Medium => PipnnSettings {
                leaf_k: 4,
                reservoir_factor: 2,
                fanout: vec![7, 2],
            },
            // The paper's fanout, the defaults of `PipnnSettings`. About the quality of HNSW at
            // `ef_construct` 200.
            IndexingEffort::High => PipnnSettings::default(),
            // Where the quality tops out, larger settings were within noise of it. The larger
            // fanout adds quality, the larger leaf k and reservoirs add density. About the
            // quality of HNSW at `ef_construct` 400, and builds in about 1.7x of the time of
            // `High`.
            IndexingEffort::XHigh => PipnnSettings {
                leaf_k: 6,
                reservoir_factor: 3,
                fanout: vec![15, 3],
            },
        }
    }
}
