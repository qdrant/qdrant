//! Environment switches of the ladder index prototype. Not part of any public configuration.

#[cfg(any(test, feature = "testing"))]
use std::cell::Cell;
use std::sync::LazyLock;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// A ladder index is built where the segment config asks for HNSW, unless this is set to `0`
/// or `false`.
const ENABLED_ENV: &str = "QDRANT_LADDER_INDEX";
const PROBE_LEAVES_ENV: &str = "QDRANT_LADDER_PROBE_LEAVES";
const STAGE2_FACTOR_ENV: &str = "QDRANT_LADDER_STAGE2_FACTOR";
const RESCORE_FACTOR_ENV: &str = "QDRANT_LADDER_RESCORE_FACTOR";
const CELL_POOL_ENV: &str = "QDRANT_LADDER_CELL_POOL";
const COVERAGE_ENV: &str = "QDRANT_LADDER_COVERAGE";
/// Bits of a direction in the final codes of an index built from now on.
const FINAL_BITS_ENV: &str = "QDRANT_LADDER_FINAL_BITS";

/// How wide a search goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LadderSearchKnobs {
    /// Leaves a search reads whole in an index without cells. With cells, the width that `coverage`
    /// is meant for: a request for more leaves misses fewer points.
    pub probe_leaves: usize,
    /// Points estimated at the second stage, per requested result, see [`Self::second_count`].
    pub stage2_factor: usize,
    /// Points scored from their final codes, per requested result, see [`Self::final_count`].
    pub rescore_factor: usize,
    /// Leaves whose cells a search scores at first, per leaf of `probe_leaves`. With `0` it reads
    /// whole leaves, as an index without cells does.
    pub cell_pool: usize,
    /// Thousandths of the records looked for that a search expects in the cells it reads: it reads
    /// the best ones until they add up to this. A point has several records, so more of the points
    /// are found. For up to 10 results: a search for more misses up to twice as many.
    pub coverage: usize,
}

/// A search for fewer results takes as many candidates as one for this many.
///
/// The first stage has one bit along a direction. The more points there are, the more of them look as
/// good to it as the nearest ones, and with a few candidates per result these are lost. At 40M points
/// of 512 dimensions 320 candidates and 40 final codes found 90.4 % of the 10 nearest points, 1,280
/// and 80 found 95.6 %. What is read of the records is the same.
const FEW_RESULTS: usize = 20;

impl LadderSearchKnobs {
    /// Points estimated at the second stage of a search for `top` results.
    pub(super) fn second_count(&self, top: usize) -> usize {
        candidates(self.stage2_factor, top)
    }

    /// Points scored from their final codes in a search for `top` results.
    pub(super) fn final_count(&self, top: usize) -> usize {
        candidates(self.rescore_factor, top)
    }
}

fn candidates(factor: usize, top: usize) -> usize {
    factor.saturating_mul(top.max(FEW_RESULTS)).max(top)
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => value.parse().unwrap_or_else(|err| {
            log::warn!("ignoring {name}={value:?}: {err}");
            default
        }),
        Err(_) => default,
    }
}

static ENABLED: LazyLock<bool> = LazyLock::new(|| {
    !std::env::var(ENABLED_ENV).is_ok_and(|value| value == "0" || value == "false")
});

#[cfg(any(test, feature = "testing"))]
thread_local! {
    /// Set while [`with_ladder_enabled`] or [`with_ladder_disabled`] runs on this thread.
    static FORCED: Cell<Option<bool>> = const { Cell::new(None) };
    /// Set while [`with_kept_block_bytes`] runs on this thread.
    static FORCED_KEPT_BLOCK_BYTES: Cell<Option<usize>> = const { Cell::new(None) };
}

static KNOBS: LazyLock<RwLock<LadderSearchKnobs>> = LazyLock::new(|| {
    RwLock::new(LadderSearchKnobs {
        probe_leaves: env_usize(PROBE_LEAVES_ENV, 32),
        stage2_factor: env_usize(STAGE2_FACTOR_ENV, 64),
        rescore_factor: env_usize(RESCORE_FACTOR_ENV, 4),
        cell_pool: env_usize(CELL_POOL_ENV, 8),
        coverage: env_usize(COVERAGE_ENV, 950),
    })
});

/// What a search with a filter may read, in bytes. Byte budgets and not shares of the index, so they
/// mean the same for any index size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LadderFilterKnobs {
    /// A filter expected to leave at most this many bytes of final records is answered by
    /// reading the final records of all its points, unless that takes many requests.
    pub narrow_bytes: usize,
    /// Leaf records a search reads at most, unless the leaves to probe hold more. A filtered one that
    /// reads cells stops when it covers what it looks for, and may spend several times as much.
    pub leaf_bytes: usize,
    /// Requests a filtered search spends at most on the stage codes of single points, when the
    /// points of the filter are scattered and the leaves it needs do not fit their budget.
    pub point_requests: usize,
    /// Thousandths of the points looked for that a search expects in what it reads, when it picks
    /// the records of the points of a filter by their cells. For the default number of leaves to
    /// probe and up to 10 results: a request for more leaves misses fewer points, a request for
    /// more results up to twice as many.
    pub coverage: usize,
    /// How the points of a filter get known.
    pub wide_answers: WideAnswers,
}

/// Where the answers of the conditions of a filter come from, when the payload index is on storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WideAnswers {
    /// The cheapest way for every condition.
    Cheapest,
    /// The lists of the points of all conditions, but for those that have none.
    Listed,
    /// The list of the shortest one. The payload index is asked about the best candidates by the
    /// others.
    Shortest,
    /// The payload index is asked about the best candidates by all conditions. As with the others,
    /// the lists are read after all if too few of the candidates pass.
    Asked,
}

fn wide_answers() -> WideAnswers {
    match std::env::var(WIDE_ANSWERS_ENV).as_deref() {
        Ok("listed") => WideAnswers::Listed,
        Ok("shortest") => WideAnswers::Shortest,
        Ok("asked") => WideAnswers::Asked,
        Ok(other) => {
            log::warn!("ignoring {WIDE_ANSWERS_ENV}={other:?}");
            WideAnswers::Cheapest
        }
        Err(_) => WideAnswers::Cheapest,
    }
}

const FILTER_COVERAGE_ENV: &str = "QDRANT_LADDER_FILTER_COVERAGE";
const POINT_REQUESTS_ENV: &str = "QDRANT_LADDER_FILTER_POINT_REQUESTS";
const NARROW_BYTES_ENV: &str = "QDRANT_LADDER_FILTER_NARROW_BYTES";
const FILTER_LEAF_BYTES_ENV: &str = "QDRANT_LADDER_FILTER_LEAF_BYTES";
const WIDE_ANSWERS_ENV: &str = "QDRANT_LADDER_FILTER_WIDE_ANSWERS";

const NARROW_BYTES: usize = 4 << 20;

static FILTER_KNOBS: LazyLock<RwLock<LadderFilterKnobs>> = LazyLock::new(|| {
    RwLock::new(LadderFilterKnobs {
        narrow_bytes: env_usize(NARROW_BYTES_ENV, NARROW_BYTES),
        leaf_bytes: env_usize(FILTER_LEAF_BYTES_ENV, 32 << 20),
        point_requests: env_usize(POINT_REQUESTS_ENV, 2048),
        coverage: env_usize(FILTER_COVERAGE_ENV, 990),
        wide_answers: wide_answers(),
    })
});

pub fn filter_knobs() -> LadderFilterKnobs {
    *FILTER_KNOBS.read()
}

#[cfg(any(test, feature = "testing"))]
pub fn set_filter_knobs_for_test(knobs: LadderFilterKnobs) {
    *FILTER_KNOBS.write() = knobs;
}

const CELLS_AT_OPEN_BYTES_ENV: &str = "QDRANT_LADDER_CELLS_AT_OPEN_BYTES";
const CELLS_GAP_BYTES_ENV: &str = "QDRANT_LADDER_CELLS_GAP_BYTES";
const CELLS_LEAVES_AT_ONCE_ENV: &str = "QDRANT_LADDER_CELLS_LEAVES_AT_ONCE";
const CELLS_REST_ENV: &str = "QDRANT_LADDER_CELLS_REST";

/// How the codes of the cells get into RAM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellTableKnobs {
    /// A table of cells of at most this many bytes is read whole at open. The codes of a larger one
    /// are read by the searches, as far as they need them.
    ///
    /// A table of 5M points takes 24 MB, as long as the 4 rounds of reads on S3 Express One Zone. The
    /// searches would read a third of it, in a round or two.
    pub at_open_bytes: usize,
    /// Codes between those of two leaves are read along when they are at most this many bytes: about
    /// the price of a request.
    pub gap_bytes: usize,
    /// A search reads the codes of at least this many of the best leaves at once.
    ///
    /// It looks at the leaves in rounds of twice as many, and a round of reads takes as much time as
    /// 6 MB. In 40M points of 512 dimensions the codes of 4,096 leaves take 15 MB, and two thirds of
    /// the searches without a filter look at no more.
    pub leaves_at_once: usize,
    pub rest: RestOfCodes,
}

/// What happens to the codes that the first search did not need.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestOfCodes {
    /// They are read in the background after it.
    InBackground,
    /// Every search reads what it needs, unless that is most of them. To measure single searches.
    Never,
}

static CELL_TABLE_KNOBS: LazyLock<RwLock<CellTableKnobs>> = LazyLock::new(|| {
    let rest = match std::env::var(CELLS_REST_ENV).as_deref() {
        Ok("never") => RestOfCodes::Never,
        Ok(other) => {
            log::warn!("ignoring {CELLS_REST_ENV}={other:?}");
            RestOfCodes::InBackground
        }
        Err(_) => RestOfCodes::InBackground,
    };
    RwLock::new(CellTableKnobs {
        at_open_bytes: env_usize(CELLS_AT_OPEN_BYTES_ENV, 30_000_000),
        gap_bytes: env_usize(CELLS_GAP_BYTES_ENV, 64 << 10),
        leaves_at_once: env_usize(CELLS_LEAVES_AT_ONCE_ENV, 4096),
        rest,
    })
});

pub fn cell_table_knobs() -> CellTableKnobs {
    *CELL_TABLE_KNOBS.read()
}

#[cfg(any(test, feature = "testing"))]
pub fn set_cell_table_knobs_for_test(knobs: CellTableKnobs) {
    *CELL_TABLE_KNOBS.write() = knobs;
}

/// `1` nests the final codes of an index built from now on in the stage records of the leaves.
/// The final records get shorter, but a point can then be scored only with its leaf record.
const FINAL_NESTED_ENV: &str = "QDRANT_LADDER_FINAL_NESTED";

static FINAL_NESTED: LazyLock<bool> = LazyLock::new(|| {
    std::env::var(FINAL_NESTED_ENV).is_ok_and(|value| value == "1" || value == "true")
});

/// Whether a build nests the final codes in the stage records.
pub fn final_nested() -> FinalNesting {
    if *FINAL_NESTED {
        FinalNesting::InStageRecords
    } else {
        FinalNesting::SelfContained
    }
}

/// Where the top bits of the final codes of a point are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalNesting {
    /// In the final record: it can be scored on its own.
    SelfContained,
    /// In the stage records of the leaves: the final record holds only the bits below them.
    InStageRecords,
}

static FINAL_BITS: LazyLock<usize> = LazyLock::new(|| env_usize(FINAL_BITS_ENV, 12));

/// Records of a cell of an index built from now on, on average; `0` builds no cells.
const CELL_RECORDS_ENV: &str = "QDRANT_LADDER_CELL_RECORDS";

static CELL_RECORDS: LazyLock<usize> =
    LazyLock::new(|| env_usize(CELL_RECORDS_ENV, super::cells::CELL_RECORDS));

/// Records of a cell in the leaves a build writes; `None` for leaves without cells.
pub fn cell_records() -> Option<usize> {
    Some(*CELL_RECORDS).filter(|&records| records > 0)
}

/// The final records of a tenant that take at most this many bytes stay at the offsets of its points,
/// in an index built from now on. As many as a search with a narrow filter reads at most, see
/// [`LadderFilterKnobs::narrow_bytes`]: of such a tenant it reads all in one request.
const KEPT_BLOCK_BYTES_ENV: &str = "QDRANT_LADDER_KEPT_BLOCK_BYTES";

static KEPT_BLOCK_BYTES: LazyLock<usize> =
    LazyLock::new(|| env_usize(KEPT_BLOCK_BYTES_ENV, NARROW_BYTES));

pub fn kept_block_bytes() -> usize {
    #[cfg(any(test, feature = "testing"))]
    if let Some(bytes) = FORCED_KEPT_BLOCK_BYTES.get() {
        return bytes;
    }
    *KEPT_BLOCK_BYTES
}

/// Index builds started by `f` on this thread sort the blocks of more than `bytes` of final records.
#[cfg(any(test, feature = "testing"))]
pub fn with_kept_block_bytes<T>(bytes: usize, f: impl FnOnce() -> T) -> T {
    let before = FORCED_KEPT_BLOCK_BYTES.replace(Some(bytes));
    let result = f();
    FORCED_KEPT_BLOCK_BYTES.set(before);
    result
}

/// Bits of a direction in the final codes a build writes.
pub fn final_bits() -> usize {
    *FINAL_BITS
}

pub fn ladder_enabled() -> bool {
    #[cfg(any(test, feature = "testing"))]
    if let Some(forced) = FORCED.get() {
        return forced;
    }
    *ENABLED
}

pub fn search_knobs() -> LadderSearchKnobs {
    *KNOBS.read()
}

/// Index builds started by `f` on this thread make ladder indexes, whatever the environment
/// says.
#[cfg(any(test, feature = "testing"))]
pub fn with_ladder_enabled<T>(f: impl FnOnce() -> T) -> T {
    with_ladder_forced(true, f)
}

/// Index builds started by `f` on this thread make the index the segment config asks for,
/// whatever the environment says.
#[cfg(any(test, feature = "testing"))]
pub fn with_ladder_disabled<T>(f: impl FnOnce() -> T) -> T {
    with_ladder_forced(false, f)
}

#[cfg(any(test, feature = "testing"))]
fn with_ladder_forced<T>(enabled: bool, f: impl FnOnce() -> T) -> T {
    let before = FORCED.replace(Some(enabled));
    let result = f();
    FORCED.set(before);
    result
}

#[cfg(any(test, feature = "testing"))]
pub fn set_search_knobs_for_test(knobs: LadderSearchKnobs) {
    *KNOBS.write() = knobs;
}
