//! Recall, remote IO, cold start and timing of the ladder index and of the HNSW baselines on a
//! read-only segment read as from an object store.
//!
//! Builds a segment of the first `LADDER_POINTS` rows of an `.npy` matrix (f16 or f32), read in
//! chunks, opens it read-only over a blob file system and runs the queries of a `.jsonl` file
//! (one object with a `query` array per line) against it. The truth is an exact scan of the
//! same rows, also under every filter.
//!
//! ```text
//! LADDER_VECTORS=vectors.npy LADDER_QUERIES=tests.jsonl \
//!     cargo bench --profile perf -p segment --bench ladder_cold
//! ```
//!
//! What is built:
//! - `LADDER_VARIANT`: `ladder` (default), `hnsw` (default HNSW config, original vectors in
//!   the vector storage), `hnsw-inline` (HNSW with `inline_storage` and int8 scalar
//!   quantization, quantile 0.99). `LADDER_BASELINE=hnsw` is the old spelling of `hnsw`.
//!   `LADDER_INLINE_QUANT` picks the quantization of the neighbor vectors of `hnsw-inline`:
//!   `int8` (default), or `turbo1`, `turbo2`, `turbo4`, `turbo8` for TurboQuant of that many bits.
//!   `LADDER_HNSW_PAYLOAD_LINKS=0` builds only the main graph of the baselines (`payload_m: 0`).
//! - `LADDER_POINTS` (100000), `LADDER_DISTANCE` (`dot` or `cosine`, default `dot`),
//!   `LADDER_DATATYPE` (`f32`, default, `f16`, or `turbo16` elements in the vector storage).
//! - `LADDER_ID_TRACKER`: `cold` (default, the disk-resident id tracker of the serverless
//!   mode), `pinned`, `default`.
//! - `LADDER_PAYLOADS`: `none` (default), `synthetic` (the fields `tenant`, `label`, `num`,
//!   `place`, `cluster` of [`payload`]), `file` (the fields of `LADDER_PAYLOAD_FILE` that the
//!   `conditions` of the test queries use). `LADDER_PAYLOAD_INDEX`: `disk` (default, field
//!   indexes with `memory: cold`, read on demand) or `ram`. The `tenant` field is declared a
//!   tenant field and the points are stored by tenant, as the optimizer does, unless
//!   `LADDER_TENANT_INDEX=0`.
//! - `LADDER_SEGMENT_DIR`: keep the built segment there and reuse it on the next run (also the
//!   exact results, in `truth.json`). Without it the segment lives in a temporary directory.
//!   `LADDER_BUILD_ONLY=1` stops after the build.
//!
//! What is measured:
//! - `LADDER_QUERY_COUNT` (200) queries without a filter, `LADDER_FILTER_QUERIES` (50) per
//!   filter case, `LADDER_TOPS` (`10,100`), `LADDER_FILTER_TOPS` (the same),
//!   `LADDER_CASES` (`all`, `none`, or `;`-separated parts of case names): the cases whose exact
//!   results are computed and kept. `LADDER_RUN_CASES` (the same form, `all`): which of them the
//!   `nocache` and `warm` phases run, so that several processes can share a run.
//! - `LADDER_SWEEP` (`probe:stage2:rescore[:cell_pool[:coverage]],...`, the knobs of
//!   [`segment::index::ladder_index::env`]) for the ladder, with `LADDER_FILTER_LEAF_MIB`
//!   (the default and `128`) as the leaf byte budgets of its filtered searches and
//!   `LADDER_FILTER_COVERAGE` (a list, the default without it) as their coverages,
//!   `LADDER_BUDGET_CASES` (`;`-separated parts of names: only these filter cases run with the
//!   budgets that are not the default; all without it),
//!   `LADDER_POINT_REQUESTS` (a list) as further point request budgets, with the first knob
//!   set and the default byte budgets, for the filter cases named in
//!   `LADDER_POINT_REQUESTS_CASES` (`;`-separated parts of names),
//!   `LADDER_HNSW_EF` (`64,128,256`)
//!   for the baselines, `LADDER_HNSW_OVERSAMPLING` for the quantized baseline,
//!   `LADDER_HNSW_ACORN` (`off`): how the filter cases search them, a list of `off` and of the
//!   highest selectivities that ACORN is used for (`0.4` is the default of the API, `1` is always).
//! - `LADDER_PHASES` (`nocache,cold,warm`): `nocache` reads the local files as the remote with
//!   every read a request (requests, bytes, recall); `cold` is the cold start through a fresh
//!   disk cache (open, first query, the same query again); `warm` times every query a second
//!   time through a filled disk cache (single thread, local-disk times).
//! - `LADDER_CASE_SECONDS` (60): a case stops taking new queries after this long.
//!   `LADDER_FILTER_KNOBS`: how many of the knob sets the filter cases run with (all),
//!   `LADDER_FILTER_PHASES`: the phases that run the filter cases (all),
//!   `LADDER_COLD_CASES` (`;`-separated parts of names) and `LADDER_COLD_QUERIES` (3): the
//!   filter cases and the number of queries of the cold start.
//! - `LADDER_HNSW_MEMORY`: placement of the HNSW graph of the baselines (`cold`, `cached`,
//!   `pinned`, `default`); unset it is `cold` with inline storage and the default otherwise.
//! - `LADDER_RESULTS`: a `.jsonl` file that gets one object per measurement.
//!
//! With `LADDER_S3_BUCKET` set, the segment is also uploaded under `LADDER_S3_PREFIX`
//! (`ladder-bench`) and queried from there: `LADDER_S3_REGION`, `LADDER_S3_ENDPOINT` (for an
//! S3-compatible server), `LADDER_S3_EXPRESS=1` for a directory bucket, credentials from the
//! AWS default chain. The uploaded objects are deleted at the end unless `LADDER_S3_KEEP=1`.
//! `LADDER_S3_SERVER` is a free-text name of the server, copied into the result rows.

#[path = "ladder_cold/npy.rs"]
mod npy;
#[path = "ladder_cold/payload.rs"]
mod payload;
#[path = "ladder_cold/remote.rs"]
mod remote;
#[path = "ladder_cold/truth.rs"]
mod truth;

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use common::ambient;
use common::flags::FeatureFlags;
use common::universal_io::UniversalReadFs as _;
use fs_err as fs;
use io_bridge::{BlobFile, BlobFs, RemoteIoStats};
use io_bridge_object_store::backends::aws::{AwsConfig, AwsCredentials};
use io_bridge_object_store::{BlobBackend as _, ObjectStoreSource};
use object_store::ObjectStoreExt as _;
use object_store::aws::AmazonS3;
use object_store::path::Path as ObjectPath;
use rayon::prelude::*;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, VectorInternal};
use segment::entry::{
    NonAppendableSegmentEntry as _, ReadSegmentEntry as _, SegmentEntry as _,
    StorageSegmentEntry as _,
};
use segment::fixtures::cold_fs_fixtures::RemoteIoCost;
use segment::index::UniversalReadExt;
use segment::index::ladder_index::env::{
    LadderFilterKnobs, LadderSearchKnobs, filter_knobs, search_knobs, set_filter_knobs_for_test,
    set_search_knobs_for_test, with_ladder_disabled, with_ladder_enabled,
};
use segment::index::ladder_index::filter_plan_counts;
use segment::json_path::JsonPath;
use segment::segment::read_only::ReadOnlySegment;
use segment::segment_constructor::build_segment;
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::types::{
    Distance, Filter, HnswConfig, HnswGlobalConfig, Indexes, Memory, Payload, PayloadFieldSchema,
    PointIdType, QuantizationConfig, SearchParams, SegmentConfig, VectorDataConfig,
    VectorStorageDatatype, VectorStorageType, WithPayload,
};
use serde_json::{Value, json};
use tempfile::Builder;
use uuid::Uuid;

use self::npy::Npy;
use self::payload::{Case, Columns};
use self::remote::{ColdEnv, ColdFile, FileIo, RemoteFile, measure, remote_fs, take_file_io};
use self::truth::{Scan, Truth};

const MS_NOTE: &str = "local-disk times, not object-store times";

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("cannot parse {name}={value}")),
        Err(_) => default,
    }
}

fn env_list(name: &str, default: &str) -> Vec<usize> {
    env_or(name, default.to_owned())
        .split(',')
        .filter(|item| !item.trim().is_empty())
        .map(|item| item.trim().parse().unwrap())
        .collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Variant {
    Ladder,
    Hnsw,
    HnswInline,
}

impl Variant {
    fn name(self) -> &'static str {
        match self {
            Variant::Ladder => "ladder",
            Variant::Hnsw => "hnsw",
            Variant::HnswInline => "hnsw-inline",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PayloadMode {
    None,
    Synthetic,
    File,
}

/// How wide one search goes.
#[derive(Clone, Copy)]
enum Knob {
    Ladder(LadderSearchKnobs, LadderFilterKnobs),
    Hnsw {
        ef: usize,
        oversampling: Option<f64>,
        /// The highest selectivity of a filter that ACORN is used for; `None`: it is off.
        acorn: Option<f64>,
    },
}

impl Knob {
    fn label(&self) -> String {
        match self {
            Knob::Ladder(
                LadderSearchKnobs {
                    probe_leaves,
                    stage2_factor,
                    rescore_factor,
                    cell_pool,
                    coverage,
                },
                filter,
            ) => {
                let mut search = format!("{probe_leaves}:{stage2_factor}:{rescore_factor}");
                let default = search_knobs_default();
                if *cell_pool != default.cell_pool || *coverage != default.coverage {
                    search.push_str(&format!(":{cell_pool}"));
                }
                if *coverage != default.coverage {
                    search.push_str(&format!(":{coverage}"));
                }
                if *filter == filter_knobs_default() {
                    search
                } else {
                    let mut label = format!(
                        "{search} narrow={}MiB leaf={}MiB",
                        filter.narrow_bytes >> 20,
                        filter.leaf_bytes >> 20
                    );
                    if filter.coverage != filter_knobs_default().coverage {
                        label.push_str(&format!(" coverage={}", filter.coverage));
                    }
                    if filter.point_requests != filter_knobs_default().point_requests {
                        label.push_str(&format!(" point_requests={}", filter.point_requests));
                    }
                    label
                }
            }
            Knob::Hnsw {
                ef,
                oversampling,
                acorn,
            } => {
                let mut label = format!("ef={ef}");
                if let Some(oversampling) = oversampling {
                    label.push_str(&format!(",oversampling={oversampling}"));
                }
                if let Some(acorn) = acorn {
                    label.push_str(&format!(",acorn={acorn}"));
                }
                label
            }
        }
    }

    fn json(&self) -> Value {
        match self {
            Knob::Ladder(
                LadderSearchKnobs {
                    probe_leaves,
                    stage2_factor,
                    rescore_factor,
                    cell_pool,
                    coverage,
                },
                LadderFilterKnobs {
                    narrow_bytes,
                    leaf_bytes,
                    point_requests,
                    coverage: filter_coverage,
                    wide_answers,
                },
            ) => json!({
                "probe_leaves": probe_leaves,
                "stage2_factor": stage2_factor,
                "rescore_factor": rescore_factor,
                "cell_pool": cell_pool,
                "coverage": coverage,
                "filter_narrow_bytes": narrow_bytes,
                "filter_leaf_bytes": leaf_bytes,
                "filter_point_requests": point_requests,
                "filter_coverage": filter_coverage,
                "filter_wide_answers": format!("{wide_answers:?}"),
            }),
            Knob::Hnsw {
                ef,
                oversampling,
                acorn,
            } => json!({"hnsw_ef": ef, "oversampling": oversampling, "acorn": acorn}),
        }
    }

    /// Makes the knob current; the search parameters to pass, if any.
    fn apply(&self) -> Option<SearchParams> {
        match self {
            Knob::Ladder(search, filter) => {
                set_search_knobs_for_test(*search);
                set_filter_knobs_for_test(*filter);
                None
            }
            Knob::Hnsw {
                ef,
                oversampling,
                acorn,
            } => {
                let mut params = json!({"hnsw_ef": ef});
                if let Some(acorn) = acorn {
                    params["acorn"] = json!({"enable": true, "max_selectivity": acorn});
                }
                if let Some(oversampling) = oversampling {
                    params["quantization"] = json!({"rescore": true, "oversampling": oversampling});
                }
                Some(serde_json::from_value(params).unwrap())
            }
        }
    }
}

/// The filter knobs of the environment, read before any knob is applied.
fn filter_knobs_default() -> LadderFilterKnobs {
    static DEFAULT: std::sync::LazyLock<LadderFilterKnobs> = std::sync::LazyLock::new(filter_knobs);
    *DEFAULT
}

/// The search knobs of the environment, before a sweep changes them.
fn search_knobs_default() -> LadderSearchKnobs {
    static DEFAULT: std::sync::LazyLock<LadderSearchKnobs> = std::sync::LazyLock::new(search_knobs);
    *DEFAULT
}

struct Config {
    variant: Variant,
    points: usize,
    distance: Distance,
    id_tracker_memory: Option<Memory>,
    payload_mode: PayloadMode,
    payload_index_on_disk: bool,
    tenant_index: bool,
    tops: Vec<usize>,
    filter_tops: Vec<usize>,
    /// Knob sets of the queries without a filter.
    knobs: Vec<Knob>,
    /// Knob sets of the filter cases.
    filter_case_knobs: Vec<Knob>,
    /// How many of them the cold start uses.
    cold_filter_knobs: usize,
    /// More knob sets for the filter cases whose name has one of the parts.
    point_request_knobs: Vec<Knob>,
    point_request_cases: Vec<String>,
    /// The filter cases that run with the filter budgets that are not the default; `None`: all.
    budget_cases: Option<Vec<String>>,
    phases: Vec<String>,
    case_seconds: f64,
    /// Phases that also run the filter cases.
    filter_phases: Vec<String>,
    /// Element type of the stored vectors; `None`: f32.
    datatype: Option<VectorStorageDatatype>,
}

/// Whether the graph of the baselines gets additional links for the indexed payload fields.
fn hnsw_payload_links() -> bool {
    std::env::var("LADDER_HNSW_PAYLOAD_LINKS").as_deref() != Ok("0")
}

/// Quantization of the neighbor vectors of HNSW with inline storage, by its short name.
fn inline_quant() -> String {
    env_or("LADDER_INLINE_QUANT", "int8".to_owned())
}

impl Config {
    fn datatype_name(&self) -> &'static str {
        match self.datatype {
            None => "f32",
            Some(VectorStorageDatatype::Float16) => "f16",
            Some(VectorStorageDatatype::Turbo16) => "turbo16",
            Some(other) => panic!("datatype {other:?} is not one the bench sets"),
        }
    }

    fn from_env() -> Self {
        let variant = match (
            std::env::var("LADDER_VARIANT").as_deref(),
            std::env::var("LADDER_BASELINE").as_deref(),
        ) {
            (Ok("ladder"), _) | (Err(_), Err(_)) => Variant::Ladder,
            (Ok("hnsw"), _) | (Err(_), Ok("hnsw")) => Variant::Hnsw,
            (Ok("hnsw-inline"), _) => Variant::HnswInline,
            (variant, baseline) => panic!("unknown variant {variant:?} / baseline {baseline:?}"),
        };
        let distance = match env_or("LADDER_DISTANCE", "dot".to_owned()).as_str() {
            "dot" => Distance::Dot,
            "cosine" => Distance::Cosine,
            other => panic!("LADDER_DISTANCE={other}: expected dot or cosine"),
        };
        let id_tracker_memory = match env_or("LADDER_ID_TRACKER", "cold".to_owned()).as_str() {
            "cold" => Some(Memory::Cold),
            "pinned" => Some(Memory::Pinned),
            "default" => None,
            other => panic!("LADDER_ID_TRACKER={other}: expected cold, pinned or default"),
        };
        let payload_mode = match env_or("LADDER_PAYLOADS", "none".to_owned()).as_str() {
            "none" => PayloadMode::None,
            "synthetic" => PayloadMode::Synthetic,
            "file" => PayloadMode::File,
            other => panic!("LADDER_PAYLOADS={other}: expected none, synthetic or file"),
        };
        let payload_index_on_disk = match env_or("LADDER_PAYLOAD_INDEX", "disk".to_owned()).as_str()
        {
            "disk" => true,
            "ram" => false,
            other => panic!("LADDER_PAYLOAD_INDEX={other}: expected disk or ram"),
        };
        let tops = env_list("LADDER_TOPS", "10,100");
        let filter_tops = match std::env::var("LADDER_FILTER_TOPS") {
            Ok(_) => env_list("LADDER_FILTER_TOPS", ""),
            Err(_) => tops.clone(),
        };
        let filter_knob_count: usize = env_or("LADDER_FILTER_KNOBS", usize::MAX);
        let default_filter = filter_knobs_default();
        let mut point_request_knobs = Vec::new();
        let (knobs, filter_case_knobs, cold_filter_knobs) = match variant {
            Variant::Ladder => {
                let sweep: Vec<LadderSearchKnobs> = match std::env::var("LADDER_SWEEP") {
                    Ok(sweep) => sweep
                        .split(',')
                        .map(|knobs| {
                            let parts: Vec<usize> =
                                knobs.split(':').map(|p| p.parse().unwrap()).collect();
                            let (&[probe_leaves, stage2_factor, rescore_factor]
                            | &[probe_leaves, stage2_factor, rescore_factor, _]
                            | &[probe_leaves, stage2_factor, rescore_factor, _, _]) = &parts[..]
                            else {
                                panic!(
                                    "LADDER_SWEEP entry {knobs:?} is not \
                                     probe:stage2:rescore[:cell_pool[:coverage]]"
                                );
                            };
                            LadderSearchKnobs {
                                probe_leaves,
                                stage2_factor,
                                rescore_factor,
                                cell_pool: parts
                                    .get(3)
                                    .copied()
                                    .unwrap_or(search_knobs_default().cell_pool),
                                coverage: parts
                                    .get(4)
                                    .copied()
                                    .unwrap_or(search_knobs_default().coverage),
                            }
                        })
                        .collect(),
                    Err(_) => vec![search_knobs()],
                };
                let leaf_bytes: Vec<usize> = match std::env::var("LADDER_FILTER_LEAF_MIB") {
                    Ok(_) => env_list("LADDER_FILTER_LEAF_MIB", "")
                        .into_iter()
                        .map(|mib| mib << 20)
                        .collect(),
                    Err(_) => vec![default_filter.leaf_bytes, 128 << 20],
                };
                let knobs = sweep
                    .iter()
                    .map(|search| Knob::Ladder(*search, default_filter))
                    .collect();
                for point_requests in env_list("LADDER_POINT_REQUESTS", "") {
                    if point_requests != default_filter.point_requests {
                        let filter = LadderFilterKnobs {
                            narrow_bytes: default_filter.narrow_bytes,
                            leaf_bytes: default_filter.leaf_bytes,
                            point_requests,
                            coverage: default_filter.coverage,
                            wide_answers: default_filter.wide_answers,
                        };
                        point_request_knobs.push(Knob::Ladder(sweep[0], filter));
                    }
                }
                let coverages: Vec<usize> = match std::env::var("LADDER_FILTER_COVERAGE") {
                    Ok(_) => env_list("LADDER_FILTER_COVERAGE", ""),
                    Err(_) => vec![default_filter.coverage],
                };
                let coverages = &coverages;
                let filter_case_knobs = sweep
                    .iter()
                    .take(filter_knob_count)
                    .flat_map(|search| {
                        leaf_bytes.iter().flat_map(move |&leaf_bytes| {
                            coverages.iter().map(move |&coverage| {
                                let filter = LadderFilterKnobs {
                                    narrow_bytes: default_filter.narrow_bytes,
                                    leaf_bytes,
                                    point_requests: default_filter.point_requests,
                                    coverage,
                                    wide_answers: default_filter.wide_answers,
                                };
                                Knob::Ladder(*search, filter)
                            })
                        })
                    })
                    .collect();
                (knobs, filter_case_knobs, leaf_bytes.len())
            }
            Variant::Hnsw | Variant::HnswInline => {
                let oversampling = std::env::var("LADDER_HNSW_OVERSAMPLING")
                    .ok()
                    .map(|value| value.parse().unwrap());
                let efs = env_list("LADDER_HNSW_EF", "64,128,256");
                let knobs: Vec<Knob> = efs
                    .iter()
                    .map(|&ef| Knob::Hnsw {
                        ef,
                        oversampling,
                        acorn: None,
                    })
                    .collect();
                let acorns: Vec<Option<f64>> = env_or("LADDER_HNSW_ACORN", "off".to_owned())
                    .split(',')
                    .map(|acorn| match acorn.trim() {
                        "off" => None,
                        selectivity => Some(selectivity.parse().unwrap()),
                    })
                    .collect();
                let filter_case_knobs = efs
                    .iter()
                    .take(filter_knob_count)
                    .flat_map(|&ef| {
                        acorns.iter().map(move |&acorn| Knob::Hnsw {
                            ef,
                            oversampling,
                            acorn,
                        })
                    })
                    .collect();
                (knobs, filter_case_knobs, 1)
            }
        };
        Self {
            variant,
            points: env_or("LADDER_POINTS", 100_000),
            distance,
            id_tracker_memory,
            payload_mode,
            payload_index_on_disk,
            tenant_index: std::env::var("LADDER_TENANT_INDEX").as_deref() != Ok("0"),
            tops,
            filter_tops,
            knobs,
            filter_case_knobs,
            cold_filter_knobs,
            point_request_knobs,
            budget_cases: std::env::var("LADDER_BUDGET_CASES").ok().map(|cases| {
                cases
                    .split(';')
                    .filter(|part| !part.is_empty())
                    .map(str::to_owned)
                    .collect()
            }),
            point_request_cases: env_or("LADDER_POINT_REQUESTS_CASES", String::new())
                .split(';')
                .filter(|part| !part.is_empty())
                .map(str::to_owned)
                .collect(),
            phases: env_or("LADDER_PHASES", "nocache,cold,warm".to_owned())
                .split(',')
                .map(str::to_owned)
                .collect(),
            case_seconds: env_or("LADDER_CASE_SECONDS", 60.0),
            datatype: match std::env::var("LADDER_DATATYPE").as_deref() {
                Err(_) | Ok("f32") => None,
                Ok("f16") => Some(VectorStorageDatatype::Float16),
                Ok("turbo16") => Some(VectorStorageDatatype::Turbo16),
                Ok(other) => panic!("LADDER_DATATYPE={other}: expected f32, f16 or turbo16"),
            },
            filter_phases: env_or("LADDER_FILTER_PHASES", "nocache,cold,warm".to_owned())
                .split(',')
                .map(str::to_owned)
                .collect(),
        }
    }

    fn distance_name(&self) -> &'static str {
        match self.distance {
            Distance::Dot => "dot",
            Distance::Cosine => "cosine",
            Distance::Euclid | Distance::Manhattan => unreachable!("not offered"),
        }
    }

    /// Placement of the HNSW graph, `LADDER_HNSW_MEMORY`: `cold`, `cached`, `pinned`, or
    /// `default` for the config default (the graph file is loaded at open). Unset: `cold` with
    /// inline storage, whose graph file holds the vectors, the default otherwise.
    fn hnsw_memory(&self) -> Option<String> {
        match (std::env::var("LADDER_HNSW_MEMORY").ok(), self.variant) {
            (Some(memory), _) if memory == "default" => None,
            (Some(memory), _) => Some(memory),
            (None, Variant::HnswInline) => Some("cold".to_owned()),
            (None, Variant::Ladder | Variant::Hnsw) => None,
        }
    }

    fn filters_in(&self, phase: &str) -> bool {
        self.filter_phases.iter().any(|p| p == phase)
    }

    fn has_phase(&self, phase: &str) -> bool {
        self.phases.iter().any(|p| p == phase)
    }

    /// What a kept segment must agree on to be reused.
    fn segment_key(&self, dim: usize, vectors: &Path) -> Value {
        let mut key = json!({
            "vectors": vectors.display().to_string(),
            "variant": self.variant.name(),
            "points": self.points,
            "dim": dim,
            "distance": self.distance_name(),
            "id_tracker": format!("{:?}", self.id_tracker_memory),
            "payloads": match self.payload_mode {
                PayloadMode::None => "none",
                PayloadMode::Synthetic => "synthetic with places",
                PayloadMode::File => "file",
            },
            "payload_index": if self.payload_index_on_disk { "cold" } else { "ram" },
            "tenant_index": self.tenant_index,
        });
        match self.variant {
            Variant::Ladder => (),
            Variant::Hnsw | Variant::HnswInline => {
                key["hnsw_memory"] = json!(self.hnsw_memory());
                if !hnsw_payload_links() {
                    key["hnsw_payload_links"] = json!(false);
                }
            }
        }
        if self.datatype.is_some() {
            key["datatype"] = json!(self.datatype_name());
        }
        if self.variant == Variant::HnswInline && inline_quant() != "int8" {
            key["inline_quantization"] = json!(inline_quant());
        }
        key
    }
}

struct TestQuery {
    vector: Vec<f32>,
    conditions: Value,
    closest_ids: Vec<u64>,
}

fn read_queries(path: &Path, count: usize, dim: usize) -> Vec<TestQuery> {
    let reader = BufReader::new(fs::File::open(path).unwrap());
    reader
        .lines()
        .take(count)
        .map(|line| {
            let mut value: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let vector: Vec<f32> = serde_json::from_value(value["query"].take()).unwrap();
            assert_eq!(vector.len(), dim);
            let closest_ids =
                serde_json::from_value(value["closest_ids"].take()).unwrap_or_default();
            TestQuery {
                vector,
                conditions: value["conditions"].take(),
                closest_ids,
            }
        })
        .collect()
}

/// Peak and current resident memory of this process, from `/proc/self/status`.
fn memory_line() -> String {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| -> String {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .map(|rest| {
                let kb: u64 = rest
                    .trim_start_matches(':')
                    .trim()
                    .trim_end_matches("kB")
                    .trim()
                    .parse()
                    .unwrap_or(0);
                format!("{} MiB", kb / 1024)
            })
            .unwrap_or_else(|| "?".to_owned())
    };
    format!(
        "memory: peak RSS {}, RSS {} (anonymous {}, file-backed {})",
        field("VmHWM"),
        field("VmRSS"),
        field("RssAnon"),
        field("RssFile"),
    )
}

fn peak_rss_mib() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| {
            rest.trim()
                .trim_end_matches("kB")
                .trim()
                .parse::<u64>()
                .ok()
        })
        .map_or(0, |kb| kb / 1024)
}

fn segment_config(
    cfg: &Config,
    dim: usize,
    storage_type: VectorStorageType,
    index: Indexes,
    quantization_config: Option<QuantizationConfig>,
    id_tracker_memory: Option<Memory>,
) -> SegmentConfig {
    SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: dim,
                distance: cfg.distance,
                storage_type,
                index,
                quantization_config,
                multivector_config: None,
                datatype: cfg.datatype,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory,
    }
}

fn file_sizes(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut files: Vec<(PathBuf, u64)> = walkdir::WalkDir::new(dir)
        .into_iter()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| {
            let size = entry.metadata().unwrap().len();
            (entry.path().strip_prefix(dir).unwrap().to_owned(), size)
        })
        .collect();
    files.sort();
    files
}

/// Appends one JSON object per measurement to the results file.
struct Report {
    file: Option<fs::File>,
    base: serde_json::Map<String, Value>,
}

impl Report {
    fn emit(&mut self, kind: &str, fields: Value) {
        let Some(file) = &mut self.file else {
            return;
        };
        let mut object = self.base.clone();
        object.insert("kind".to_owned(), json!(kind));
        if let Value::Object(fields) = fields {
            object.extend(fields);
        }
        writeln!(file, "{}", Value::Object(object)).unwrap();
        file.flush().unwrap();
    }
}

fn cost_json(cost: &RemoteIoCost) -> Value {
    let total = cost.requests.total();
    let mut ops = serde_json::Map::new();
    for (op, stats) in cost.requests.iter().filter(|(_, stats)| !stats.is_empty()) {
        ops.insert(
            <&str>::from(op).to_owned(),
            json!({"requests": stats.started, "bytes": stats.bytes}),
        );
    }
    json!({
        "requests": total.started,
        "bytes": total.bytes,
        "rounds": cost.rounds,
        "by_operation": ops,
    })
}

fn files_json(root: &Path, io: &BTreeMap<PathBuf, FileIo>, sizes: &[(PathBuf, u64)]) -> Value {
    let rows: Vec<Value> = io
        .iter()
        .map(|(path, io)| {
            let relative = path.strip_prefix(root).unwrap_or(path);
            let size = sizes
                .iter()
                .find(|(file, _)| file == relative)
                .map(|(_, size)| *size);
            json!({
                "file": relative.display().to_string(),
                "file_bytes": size,
                "reads": io.reads,
                "read_bytes": io.bytes,
                "probes": io.probes,
            })
        })
        .collect();
    Value::Array(rows)
}

fn print_files(root: &Path, io: &BTreeMap<PathBuf, FileIo>, sizes: &[(PathBuf, u64)]) {
    println!("  file | file bytes | reads | bytes read | listings and probes");
    for (path, io) in io {
        let relative = path.strip_prefix(root).unwrap_or(path);
        let size = sizes
            .iter()
            .find(|(file, _)| file == relative)
            .map_or("-".to_owned(), |(_, size)| size.to_string());
        let name = if relative.as_os_str().is_empty() {
            "(segment directory)".to_owned()
        } else {
            relative.display().to_string()
        };
        println!(
            "  {name} | {size} | {} | {} | {}",
            io.reads, io.bytes, io.probes
        );
    }
}

fn search<S: UniversalReadExt + 'static>(
    segment: &ReadOnlySegment<S>,
    query: &[f32],
    filter: Option<&Filter>,
    top: usize,
    params: Option<&SearchParams>,
) -> Vec<u64> {
    let query = QueryVector::Nearest(VectorInternal::Dense(query.to_vec()));
    let query_context = QueryContext::new(usize::MAX, ambient::current());
    let found = segment
        .search_batch(
            DEFAULT_VECTOR_NAME,
            &[&query],
            &WithPayload::from(false),
            &false.into(),
            filter,
            top,
            params,
            &query_context.get_segment_query_context(),
        )
        .unwrap()
        .pop()
        .unwrap();
    found
        .into_iter()
        .map(|point| match point.id {
            PointIdType::NumId(id) => id,
            PointIdType::Uuid(_) => u64::MAX,
        })
        .collect()
}

fn percentile(sorted: &[f64], percent: usize) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    sorted[(sorted.len() * percent / 100).min(sorted.len() - 1)]
}

/// Bytes the remote returned, by kind of file.
#[derive(Clone, Copy, Default)]
struct GroupBytes {
    /// `vector_index/`.
    vector_index: f64,
    /// `payload_index/`.
    payload_index: f64,
    /// `id_tracker.*`.
    id_tracker: f64,
    /// The deleted flags under `vector_storage/`.
    vector_storage_deleted: f64,
    /// Everything else under `vector_storage/`: original and quantized vectors.
    vector_storage: f64,
    /// `vector_storage/matrix.dat` alone: the original vectors.
    matrix: f64,
    /// `payload_storage/`.
    payload_storage: f64,
    other: f64,
}

impl GroupBytes {
    fn of(root: &Path, io: &BTreeMap<PathBuf, FileIo>) -> Self {
        let mut out = Self::default();
        for (path, io) in io {
            let relative = path.strip_prefix(root).unwrap_or(path);
            let name = relative.to_string_lossy().replace('\\', "/");
            let bytes = io.bytes as f64;
            if name.starts_with("vector_index/") {
                out.vector_index += bytes;
            } else if name.starts_with("payload_index/") {
                out.payload_index += bytes;
            } else if name.starts_with("id_tracker") || name.starts_with("mutable_id_tracker") {
                out.id_tracker += bytes;
            } else if name.starts_with("vector_storage/deleted") {
                out.vector_storage_deleted += bytes;
            } else if name.starts_with("vector_storage/") {
                out.vector_storage += bytes;
                if name == "vector_storage/matrix.dat" {
                    out.matrix += bytes;
                }
            } else if name.starts_with("payload_storage/") {
                out.payload_storage += bytes;
            } else {
                out.other += bytes;
            }
        }
        out
    }

    fn add(&mut self, other: &Self) {
        self.vector_index += other.vector_index;
        self.payload_index += other.payload_index;
        self.id_tracker += other.id_tracker;
        self.vector_storage_deleted += other.vector_storage_deleted;
        self.vector_storage += other.vector_storage;
        self.matrix += other.matrix;
        self.payload_storage += other.payload_storage;
        self.other += other.other;
    }

    fn scale(&mut self, factor: f64) {
        self.vector_index *= factor;
        self.payload_index *= factor;
        self.id_tracker *= factor;
        self.vector_storage_deleted *= factor;
        self.vector_storage *= factor;
        self.matrix *= factor;
        self.payload_storage *= factor;
        self.other *= factor;
    }

    fn total(&self) -> f64 {
        self.vector_index
            + self.payload_index
            + self.id_tracker
            + self.vector_storage_deleted
            + self.vector_storage
            + self.payload_storage
            + self.other
    }

    fn json(&self) -> Value {
        json!({
            "vector_index": self.vector_index,
            "payload_index": self.payload_index,
            "id_tracker": self.id_tracker,
            "vector_storage_deleted_flags": self.vector_storage_deleted,
            "vector_storage_vectors": self.vector_storage,
            "matrix_dat": self.matrix,
            "payload_storage": self.payload_storage,
            "other": self.other,
        })
    }

    /// `vector index / payload index / id tracker / vectors` in bytes.
    fn short(&self) -> String {
        format!(
            "{:.0}/{:.0}/{:.0}/{:.0}",
            self.vector_index, self.payload_index, self.id_tracker, self.vector_storage
        )
    }
}

/// What the queries of one pass over a case took: means, if not said otherwise.
#[derive(Default)]
struct PassStats {
    files: GroupBytes,
    queries: usize,
    recall: f64,
    requests: f64,
    /// Bytes the remote returned: as the local files were read, or the counters of the remote
    /// when the remote is not the local files (the object store).
    bytes: f64,
    /// Bytes by the request counters of the remote.
    bytes_counted: f64,
    /// Requests and bytes of the heaviest query, and of the one that 95 % are lighter than.
    requests_max: f64,
    requests_p95: f64,
    bytes_max: f64,
    bytes_p95: f64,
    rounds: f64,
    rounds_max: usize,
    ms_p50: f64,
    ms_p99: f64,
    /// How the ladder planned the queries of the pass: `plan count`, comma separated.
    plans: String,
    /// Requests and bytes per file, means over the queries.
    per_file: BTreeMap<PathBuf, (f64, f64)>,
}

/// Queries the ladder answered since `before`, by plan.
fn plans_since(before: &[u64]) -> String {
    filter_plan_counts()
        .iter()
        .zip(before)
        .filter(|((_, now), before)| now > *before)
        .map(|((kind, now), before)| format!("{kind:?} {}", now - before))
        .collect::<Vec<_>>()
        .join(", ")
}

fn plans_now() -> Vec<u64> {
    filter_plan_counts()
        .iter()
        .map(|(_, count)| *count)
        .collect()
}

struct Bench<'a> {
    cfg: &'a Config,
    path: PathBuf,
    uuid: Uuid,
    sizes: Vec<(PathBuf, u64)>,
    queries: &'a [TestQuery],
    cases: &'a [Case],
    /// Per case, per query of the case.
    filters: Vec<Vec<Option<Filter>>>,
    truth: &'a Truth,
}

impl Bench<'_> {
    fn selectivity(&self, case: usize) -> f64 {
        let exact = &self.truth.cases[case];
        let matches: u64 = exact.iter().map(|e| e.matches).sum();
        matches as f64 / exact.len().max(1) as f64 / self.cfg.points as f64
    }

    fn tops(&self, case: usize) -> &[usize] {
        if case == 0 {
            &self.cfg.tops
        } else {
            &self.cfg.filter_tops
        }
    }

    /// Hits among the exact `top` of query `position` of `case`, and how many there are to hit.
    fn hits(&self, case: usize, position: usize, top: usize, found: &[u64]) -> (usize, usize) {
        let exact = &self.truth.cases[case][position].rows;
        let expected = &exact[..top.min(exact.len())];
        let hits = found
            .iter()
            .filter(|&&id| expected.iter().any(|&row| u64::from(row) == id))
            .count();
        (hits, expected.len())
    }

    /// The first `limit` queries of a case, one after another: recall and the remote IO.
    fn pass<S: UniversalReadExt + 'static>(
        &self,
        segment: &ReadOnlySegment<S>,
        stats: &RemoteIoStats,
        case_index: usize,
        top: usize,
        params: Option<&SearchParams>,
        limit: usize,
    ) -> PassStats {
        let case = &self.cases[case_index];
        let budget = Instant::now();
        let mut hits = 0;
        let mut expected = 0;
        let mut out = PassStats::default();
        let mut millis: Vec<f64> = Vec::with_capacity(limit);
        let mut requests: Vec<f64> = Vec::with_capacity(limit);
        let mut bytes: Vec<f64> = Vec::with_capacity(limit);
        let plans_before = plans_now();
        for (position, (query, _)) in case.queries.iter().enumerate().take(limit) {
            let filter = self.filters[case_index][position].as_ref();
            take_file_io();
            let started = Instant::now();
            let (found, cost) = measure(stats, || {
                search(segment, &self.queries[*query].vector, filter, top, params)
            });
            millis.push(started.elapsed().as_secs_f64() * 1000.0);
            let (query_hits, query_expected) = self.hits(case_index, position, top, &found);
            hits += query_hits;
            expected += query_expected;
            let counted = cost.requests.total();
            out.requests += counted.started as f64;
            out.bytes_counted += counted.bytes as f64;
            requests.push(counted.started as f64);
            let io = take_file_io();
            let of_files = GroupBytes::of(&self.path, &io);
            bytes.push(if io.is_empty() {
                counted.bytes as f64
            } else {
                of_files.total()
            });
            out.files.add(&of_files);
            for (path, file) in &io {
                let relative = path.strip_prefix(&self.path).unwrap_or(path).to_owned();
                let entry = out.per_file.entry(relative).or_default();
                entry.0 += file.reads as f64;
                entry.1 += file.bytes as f64;
            }
            out.rounds += cost.rounds as f64;
            out.rounds_max = out.rounds_max.max(cost.rounds);
            if budget.elapsed().as_secs_f64() > self.cfg.case_seconds {
                break;
            }
        }
        let n = millis.len().max(1) as f64;
        for each in [&mut millis, &mut requests, &mut bytes] {
            each.sort_unstable_by(f64::total_cmp);
        }
        out.queries = millis.len();
        out.requests_p95 = percentile(&requests, 95);
        out.requests_max = percentile(&requests, 100);
        out.bytes_p95 = percentile(&bytes, 95);
        out.bytes_max = percentile(&bytes, 100);
        out.recall = hits as f64 / expected.max(1) as f64;
        out.requests /= n;
        out.files.scale(1.0 / n);
        for entry in out.per_file.values_mut() {
            entry.0 /= n;
            entry.1 /= n;
        }
        out.bytes_counted /= n;
        out.bytes = if out.per_file.is_empty() {
            out.bytes_counted
        } else {
            out.files.total()
        };
        out.rounds /= n;
        out.ms_p50 = percentile(&millis, 50);
        out.ms_p99 = percentile(&millis, 99);
        out.plans = plans_since(&plans_before);
        out
    }

    /// Whether the case runs with the knob set: budgets that are not the default may be kept to
    /// some of the cases.
    fn knob_fits(&self, case_index: usize, knob: &Knob) -> bool {
        match (knob, &self.cfg.budget_cases) {
            (Knob::Ladder(_, filter), Some(parts)) => {
                *filter == filter_knobs_default()
                    || parts
                        .iter()
                        .any(|part| self.cases[case_index].name.contains(part))
            }
            (Knob::Ladder(..), None) | (Knob::Hnsw { .. }, _) => true,
        }
    }

    /// The case, knob and top combinations of a sweep.
    fn combinations(&self, phase: &str) -> Vec<(usize, Knob, usize)> {
        let mut out = Vec::new();
        let cases = if self.cfg.filters_in(phase) {
            self.cases.len()
        } else {
            1
        };
        let wanted = env_or("LADDER_RUN_CASES", "all".to_owned());
        for case_index in 0..cases {
            let runs = match wanted.as_str() {
                "all" => true,
                "none" => case_index == 0,
                parts => parts
                    .split(';')
                    .any(|part| self.cases[case_index].name.contains(part.trim())),
            };
            if !runs {
                continue;
            }
            let mut knobs = if case_index == 0 {
                self.cfg.knobs.clone()
            } else {
                self.cfg.filter_case_knobs.clone()
            };
            let name = &self.cases[case_index].name;
            if case_index > 0
                && self
                    .cfg
                    .point_request_cases
                    .iter()
                    .any(|part| name.contains(part))
            {
                knobs.extend(&self.cfg.point_request_knobs);
            }
            for knob in &knobs {
                if !self.knob_fits(case_index, knob) {
                    continue;
                }
                for &top in self.tops(case_index) {
                    out.push((case_index, *knob, top));
                }
            }
        }
        out
    }

    fn print_pass_header() {
        println!(
            "mode | case | knobs | top | queries | selectivity | recall | requests | bytes | \
             rounds | ms p50 | ms p99 | bytes of vector index/payload index/id tracker/vectors | \
             ladder plans"
        );
    }

    fn emit_pass(
        &self,
        report: &mut Report,
        mode_name: &str,
        (case_index, knob, top): (usize, Knob, usize),
        pass: &PassStats,
    ) {
        let case = &self.cases[case_index];
        let selectivity = self.selectivity(case_index);
        println!(
            "{mode_name} | {} | {} | {top} | {} | {selectivity:.5} | {:.4} | {:.1} | {:.0} | \
             {:.1} | {:.2} | {:.2} | {} | {}",
            case.name,
            knob.label(),
            pass.queries,
            pass.recall,
            pass.requests,
            pass.bytes,
            pass.rounds,
            pass.ms_p50,
            pass.ms_p99,
            pass.files.short(),
            pass.plans,
        );
        let matrix_read = self.cfg.variant == Variant::Ladder && pass.files.matrix > 0.0;
        if matrix_read {
            println!(
                "!!! the ladder search read matrix.dat (the original vectors): {:.0} B per \
                 query in this row",
                pass.files.matrix
            );
        }
        report.emit(
            "query",
            json!({
                "mode": mode_name,
                "case": case.name,
                "selectivity": selectivity,
                "knobs": knob.json(),
                "knobs_label": knob.label(),
                "top": top,
                "queries": pass.queries,
                "recall": pass.recall,
                "requests": pass.requests,
                "bytes": pass.bytes,
                "bytes_counted": pass.bytes_counted,
                "requests_p95": pass.requests_p95,
                "requests_max": pass.requests_max,
                "bytes_p95": pass.bytes_p95,
                "bytes_max": pass.bytes_max,
                "bytes_by_files": pass.files.json(),
                "files_mean": pass
                    .per_file
                    .iter()
                    .map(|(file, (reads, bytes))| {
                        json!({"file": file.display().to_string(), "reads": reads, "read_bytes": bytes})
                    })
                    .collect::<Vec<_>>(),
                "ladder_read_matrix_dat": matrix_read,
                "ladder_plans": pass.plans,
                "rounds": pass.rounds,
                "rounds_max": pass.rounds_max,
                "ms_p50": pass.ms_p50,
                "ms_p99": pass.ms_p99,
                "ms_note": if mode_name == "s3" {
                    "object store over HTTP, no cache; wall times are those of this endpoint"
                } else {
                    MS_NOTE
                },
            }),
        );
    }

    /// Every case, knob and top against `segment` without a cache: recall and the remote IO
    /// per query.
    fn sweep<S: UniversalReadExt + 'static>(
        &self,
        segment: &ReadOnlySegment<S>,
        stats: &RemoteIoStats,
        report: &mut Report,
        mode_name: &str,
    ) {
        Self::print_pass_header();
        for (case_index, knob, top) in self.combinations("nocache") {
            let params = knob.apply();
            let all = self.cases[case_index].queries.len();
            let pass = self.pass(segment, stats, case_index, top, params.as_ref(), all);
            self.emit_pass(report, mode_name, (case_index, knob, top), &pass);
        }
    }

    /// Every case, knob and top through a disk cache that is empty after the open: a first
    /// pass of the queries fills it (its requests and rounds are those of queries on a mostly
    /// cold cache), a second pass over the same queries is timed.
    fn sweep_disk_cache(&self, report: &mut Report) {
        Self::print_pass_header();
        for (case_index, knob, top) in self.combinations("warm") {
            let params = knob.apply();
            let cold = ColdEnv::new(&self.path);
            let segment =
                ReadOnlySegment::<ColdFile>::open(&cold.fs, &self.path, self.uuid, None, None)
                    .unwrap();
            let all = self.cases[case_index].queries.len();
            let fill = self.pass(&segment, &cold.stats, case_index, top, params.as_ref(), all);
            self.emit_pass(report, "filling_disk_cache", (case_index, knob, top), &fill);
            let warm = self.pass(
                &segment,
                &cold.stats,
                case_index,
                top,
                params.as_ref(),
                fill.queries,
            );
            self.emit_pass(report, "warm_disk_cache", (case_index, knob, top), &warm);
        }
    }

    /// Says loudly if an open read what a ladder search does not need.
    fn check_open(&self, files: &BTreeMap<PathBuf, FileIo>) {
        if self.cfg.variant != Variant::Ladder {
            return;
        }
        let read = |name: &str| -> u64 {
            files
                .iter()
                .filter(|(path, _)| path.ends_with(name))
                .map(|(_, io)| io.bytes)
                .sum()
        };
        for name in [
            "vector_index/ladder_centroids.bin",
            "vector_storage/matrix.dat",
        ] {
            match read(name) {
                0 => println!("  check: {name} is not read at open (0 B)"),
                bytes => println!("!!! {name} is read at open: {bytes} B"),
            }
        }
    }

    /// The cases of the first-query measurements: without a filter and up to two filter cases.
    fn cold_cases(&self) -> Vec<usize> {
        let mut cases = vec![0];
        if !self.cfg.filters_in("cold") {
            return cases;
        }
        let named = |part: &str| self.cases.iter().position(|case| case.name.contains(part));
        match std::env::var("LADDER_COLD_CASES") {
            Ok(parts) => cases.extend(parts.split(';').filter_map(|part| named(part.trim()))),
            Err(_) => {
                let filtered = self.cases.len() - 1;
                if filtered > 0 {
                    cases.push(named("10% of points").unwrap_or(1));
                }
                if filtered > 1 {
                    cases.push(named("0.1% of points").unwrap_or(1 + filtered / 2));
                }
            }
        }
        cases.dedup();
        cases
    }

    /// Open without a cache: the requests an open needs, per file.
    fn open_no_cache(&self, report: &mut Report) -> (ReadOnlySegment<RemoteFile>, RemoteIoStats) {
        let (blob_fs, stats) = remote_fs();
        take_file_io();
        let started = Instant::now();
        let (remote, cost) = measure(&stats, || {
            ReadOnlySegment::<RemoteFile>::open(&blob_fs, &self.path, self.uuid, None, None)
                .unwrap()
        });
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        let files = take_file_io();
        println!("open: {cost}; {ms:.0} ms");
        print_files(&self.path, &files, &self.sizes);
        self.check_open(&files);
        let mut fields = cost_json(&cost);
        fields["mode"] = json!("no_cache");
        fields["ms"] = json!(ms);
        fields["ms_note"] = json!(MS_NOTE);
        fields["files"] = files_json(&self.path, &files, &self.sizes);
        fields["bytes_by_files"] = GroupBytes::of(&self.path, &files).json();
        report.emit("open", fields);
        (remote, stats)
    }

    /// Cold start through a fresh disk cache: the open, the first query, the same query again.
    /// Each of the first `LADDER_COLD_QUERIES` (3) queries of a case gets its own fresh cache.
    fn cold_start(&self, report: &mut Report) {
        let cold_queries: usize = env_or("LADDER_COLD_QUERIES", 3);
        let mut open_reported = false;
        for case_index in self.cold_cases() {
            let case = &self.cases[case_index];
            // Every knob without a filter, those of the first search width with
            let knobs = if case_index == 0 {
                &self.cfg.knobs[..]
            } else {
                let count = self
                    .cfg
                    .cold_filter_knobs
                    .min(self.cfg.filter_case_knobs.len());
                &self.cfg.filter_case_knobs[..count]
            };
            for knob in knobs {
                if !self.knob_fits(case_index, knob) {
                    continue;
                }
                let params = knob.apply();
                for &top in self.tops(case_index) {
                    for (position, (query, _)) in case.queries.iter().enumerate().take(cold_queries)
                    {
                        let filter = self.filters[case_index][position].as_ref();
                        let cold = ColdEnv::new(&self.path);
                        take_file_io();
                        let started = Instant::now();
                        let (segment, open_cost) = measure(&cold.stats, || {
                            ReadOnlySegment::<ColdFile>::open(
                                &cold.fs, &self.path, self.uuid, None, None,
                            )
                            .unwrap()
                        });
                        let open_ms = started.elapsed().as_secs_f64() * 1000.0;
                        let files = take_file_io();
                        if !open_reported {
                            open_reported = true;
                            println!("open: {open_cost}; {open_ms:.0} ms");
                            print_files(&self.path, &files, &self.sizes);
                            self.check_open(&files);
                            let mut fields = cost_json(&open_cost);
                            fields["mode"] = json!("fresh_disk_cache");
                            fields["ms"] = json!(open_ms);
                            fields["ms_note"] = json!(MS_NOTE);
                            fields["files"] = files_json(&self.path, &files, &self.sizes);
                            fields["bytes_by_files"] = GroupBytes::of(&self.path, &files).json();
                            report.emit("open", fields);
                            println!("case | knobs | top | query | which | found | cost | ms");
                        }
                        let vector = &self.queries[*query].vector;
                        for which in ["first_query", "repeat_query"] {
                            let plans_before = plans_now();
                            let started = Instant::now();
                            let (found, cost) = measure(&cold.stats, || {
                                search(&segment, vector, filter, top, params.as_ref())
                            });
                            let ms = started.elapsed().as_secs_f64() * 1000.0;
                            let files = take_file_io();
                            let plans = plans_since(&plans_before);
                            let (hits, expected) = self.hits(case_index, position, top, &found);
                            println!(
                                "{} | {} | {top} | {position} | {which} | {} found, {hits} of \
                                 {expected} exact | {cost} | {ms:.1}",
                                case.name,
                                knob.label(),
                                found.len(),
                            );
                            let mut fields = cost_json(&cost);
                            fields["mode"] = json!("fresh_disk_cache");
                            fields["case"] = json!(case.name);
                            fields["selectivity"] = json!(self.selectivity(case_index));
                            fields["knobs"] = knob.json();
                            fields["knobs_label"] = json!(knob.label());
                            fields["top"] = json!(top);
                            fields["query"] = json!(position);
                            fields["found"] = json!(found.len());
                            fields["hits"] = json!(hits);
                            fields["expected"] = json!(expected);
                            fields["ms"] = json!(ms);
                            fields["ladder_plans"] = json!(plans);
                            fields["ms_note"] = json!(MS_NOTE);
                            fields["open_ms"] = json!(open_ms);
                            fields["open"] = cost_json(&open_cost);
                            fields["files"] = files_json(&self.path, &files, &self.sizes);
                            fields["bytes_by_files"] = GroupBytes::of(&self.path, &files).json();
                            report.emit(which, fields);
                        }
                    }
                }
            }
        }
    }
}

struct Built {
    path: PathBuf,
    uuid: Uuid,
    meta: Value,
}

fn main() {
    let _scope = ambient::test_guard();
    let _ = env_logger::builder().format_timestamp_millis().try_init();
    let cfg = Config::from_env();
    let vectors_path = PathBuf::from(std::env::var("LADDER_VECTORS").expect("LADDER_VECTORS"));
    let queries_path = PathBuf::from(std::env::var("LADDER_QUERIES").expect("LADDER_QUERIES"));
    let query_count: usize = env_or("LADDER_QUERY_COUNT", 200);
    let filter_queries: usize = env_or("LADDER_FILTER_QUERIES", 50);
    let points = cfg.points;

    let started = Instant::now();
    let mut npy = Npy::open(&vectors_path);
    let dim = npy.dim;
    assert!(
        points <= npy.rows,
        "{points} rows asked, {} stored",
        npy.rows
    );
    let tests = read_queries(&queries_path, query_count, dim);
    let query_vectors: Vec<Vec<f32>> = tests.iter().map(|test| test.vector.clone()).collect();
    println!(
        "{points} of {} vectors of {dim} dimensions ({} B elements), {} distance, {} queries \
         read in {:.1} s",
        npy.rows,
        npy.element_bytes(),
        cfg.distance_name(),
        tests.len(),
        started.elapsed().as_secs_f64(),
    );

    // Payload fields and filter cases
    let mut centers: Option<Vec<f32>> = None;
    let (mut columns, filter_cases) = match cfg.payload_mode {
        PayloadMode::None => (Columns::empty(), Vec::new()),
        PayloadMode::Synthetic => {
            let columns = payload::synthetic_columns(points);
            let cluster_centers = payload::cluster_centers(&mut npy);
            let query_clusters: Vec<Vec<u8>> = query_vectors
                .iter()
                .map(|query| payload::clusters_by_distance(&cluster_centers, query))
                .collect();
            let cases = payload::synthetic_cases(&columns, &query_clusters, filter_queries);
            centers = Some(cluster_centers);
            (columns, cases)
        }
        PayloadMode::File => {
            let payload_path =
                PathBuf::from(std::env::var("LADDER_PAYLOAD_FILE").expect("LADDER_PAYLOAD_FILE"));
            let started = Instant::now();
            let conditions: Vec<Value> = tests.iter().map(|test| test.conditions.clone()).collect();
            let (columns, mut cases) =
                payload::file_columns_and_cases(&payload_path, points, &conditions);
            for case in &mut cases {
                case.queries.truncate(filter_queries);
            }
            println!(
                "payload fields {:?} read in {:.1} s",
                columns.names,
                started.elapsed().as_secs_f64()
            );
            (columns, cases)
        }
    };
    let field_usage = payload::field_usage(&columns, &filter_cases);
    let wanted_cases = env_or("LADDER_CASES", "all".to_owned());
    let mut cases = vec![payload::unfiltered_case(tests.len())];
    cases.extend(
        filter_cases
            .into_iter()
            .filter(|case| match wanted_cases.as_str() {
                "all" => true,
                "none" => false,
                parts => parts.split(';').any(|part| case.name.contains(part.trim())),
            }),
    );

    // A kept segment and its truth, if any
    let segment_dir = std::env::var("LADDER_SEGMENT_DIR").ok().map(PathBuf::from);
    let segment_key = cfg.segment_key(dim, &vectors_path);
    let kept: Option<Built> = segment_dir.as_ref().and_then(|dir| {
        let meta: Value =
            serde_json::from_str(&fs::read_to_string(dir.join("bench_meta.json")).ok()?).unwrap();
        assert_eq!(
            meta["key"],
            segment_key,
            "the segment kept in {} was built differently",
            dir.display()
        );
        let uuid: Uuid = meta["uuid"].as_str().unwrap().parse().unwrap();
        Some(Built {
            path: dir.join(uuid.to_string()),
            uuid,
            meta,
        })
    });
    let max_top = cfg
        .tops
        .iter()
        .chain(&cfg.filter_tops)
        .copied()
        .max()
        .unwrap();
    let truth_key = json!({
        "segment": segment_key.clone(),
        "queries": queries_path.display().to_string(),
        "query_count": tests.len(),
        "top": max_top,
        "cases": cases.iter().map(|case| (case.name.clone(), case.queries.len())).collect::<Vec<_>>(),
    })
    .to_string();
    // One file of exact results per set of cases and depth, so that a run with other cases does
    // not throw away the scan of an earlier one. `truth.json` is the name older runs wrote.
    let truth_path = segment_dir.as_ref().map(|dir| {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        std::hash::Hash::hash(&truth_key, &mut hasher);
        dir.join(format!(
            "truth-{:016x}.json",
            std::hash::Hasher::finish(&hasher)
        ))
    });
    let kept_truth: Option<Truth> = truth_path
        .iter()
        .cloned()
        .chain(segment_dir.as_ref().map(|dir| dir.join("truth.json")))
        .filter_map(|path| fs::read_to_string(path).ok())
        .filter_map(|text| serde_json::from_str::<Truth>(&text).ok())
        .find(|truth| truth.key == truth_key);

    // One pass over the rows: the source segment and the exact results
    let started = Instant::now();
    let source_dir = Builder::new().prefix("ladder_source").tempdir().unwrap();
    let mut source = kept.is_none().then(|| {
        let config = segment_config(
            &cfg,
            dim,
            VectorStorageType::ChunkedMmap,
            Indexes::Plain {},
            None,
            None,
        );
        build_segment(source_dir.path(), &config, None, true)
            .unwrap()
            .0
    });
    let mut scan = kept_truth.is_none().then(|| {
        Scan::new(
            &query_vectors,
            &cases,
            &columns,
            dim,
            max_top,
            cfg.distance == Distance::Cosine,
        )
    });
    if source.is_some() || scan.is_some() {
        let chunk_rows = ((64 << 20) / (dim * 4)).max(1024);
        let (mut norm_min, mut norm_max, mut norm_sum) = (f32::MAX, 0f32, 0f64);
        let mut start = 0;
        while start < points {
            let count = chunk_rows.min(points - start);
            let data = npy.read_rows(start, count);
            if let Some(centers) = &centers {
                let clusters: Vec<u8> = data
                    .par_chunks_exact(dim)
                    .map(|vector| payload::nearest_cluster(centers, vector))
                    .collect();
                for (i, cluster) in clusters.into_iter().enumerate() {
                    columns.set_num("cluster", start + i, f64::from(cluster));
                }
            }
            if let Some(source) = &mut source {
                for (i, vector) in data.chunks_exact(dim).enumerate() {
                    let row = (start + i) as u64;
                    let vectors = NamedVectors::from_ref(DEFAULT_VECTOR_NAME, vector.into());
                    let point_id = PointIdType::from(row);
                    source.upsert_point(row + 1, point_id, vectors).unwrap();
                    if !columns.is_empty() {
                        let payload = Payload(columns.payload_json(start + i));
                        source
                            .set_full_payload(row + 1, point_id, &payload)
                            .unwrap();
                    }
                }
            }
            if let Some(scan) = &mut scan {
                scan.chunk(start, &data, &columns);
            }
            let norms: Vec<f32> = data
                .par_chunks_exact(dim)
                .map(|vector| truth::dot(vector, vector).sqrt())
                .collect();
            for norm in norms {
                norm_min = norm_min.min(norm);
                norm_max = norm_max.max(norm);
                norm_sum += f64::from(norm);
            }
            start += count;
            if start % (chunk_rows * 64) == 0 {
                println!(
                    "  {start} rows at {:.0} s; {}",
                    started.elapsed().as_secs_f64(),
                    memory_line()
                );
            }
        }
        println!(
            "row norms: min {norm_min:.4}, mean {:.4}, max {norm_max:.4}",
            norm_sum / points as f64
        );
    }
    let fill_seconds = started.elapsed().as_secs_f64();
    let truth = match (kept_truth, scan) {
        (Some(truth), _) => truth,
        (None, Some(scan)) => {
            let truth = scan.finish(truth_key);
            if let Some(path) = &truth_path {
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, serde_json::to_string(&truth).unwrap()).unwrap();
            }
            truth
        }
        (None, None) => unreachable!("a scan runs without kept truth"),
    };
    println!(
        "rows read in {fill_seconds:.1} s (source segment: {}, exact results: computed or kept); {}",
        source.is_some(),
        memory_line(),
    );
    // The shipped exact results are for the whole file
    if points == npy.rows && !tests.is_empty() && cases[0].queries.len() == tests.len() {
        let mut agree = 0;
        let mut total = 0;
        for (test, exact) in tests.iter().zip(&truth.cases[0]) {
            if test.conditions.as_object().is_some_and(|c| !c.is_empty()) {
                continue;
            }
            let k = test.closest_ids.len().min(exact.rows.len());
            total += k;
            agree += test.closest_ids[..k]
                .iter()
                .filter(|&&id| exact.rows[..k].iter().any(|&row| u64::from(row) == id))
                .count();
        }
        if total > 0 {
            println!(
                "the scan agrees with the exact results of the query file on {:.4} of their ids",
                agree as f64 / total as f64
            );
        }
    }

    // The segment
    let segments_dir = Builder::new().prefix("ladder_cold").tempdir().unwrap();
    let built = match (kept, source) {
        (Some(built), _) => {
            println!("segment kept in {} reused", built.path.display());
            built
        }
        (None, Some(mut source)) => {
            let segments_path = segment_dir
                .clone()
                .unwrap_or(segments_dir.path().to_owned());
            fs::create_dir_all(&segments_path).unwrap();
            let build = || {
                let default_hnsw = HnswConfig::default();
                let (index, quantization_config) = match cfg.variant {
                    Variant::Ladder => (Indexes::Hnsw(default_hnsw), None),
                    Variant::Hnsw | Variant::HnswInline => {
                        let inline = cfg.variant == Variant::HnswInline;
                        let mut hnsw = json!({
                            "m": default_hnsw.m,
                            "full_scan_threshold": default_hnsw.full_scan_threshold,
                        });
                        if inline {
                            hnsw["inline_storage"] = json!(true);
                        }
                        if !hnsw_payload_links() {
                            hnsw["payload_m"] = json!(0);
                        }
                        if let Some(memory) = cfg.hnsw_memory() {
                            hnsw["memory"] = json!(memory);
                        }
                        let quantization = inline.then(|| {
                            let config = match inline_quant().as_str() {
                                "int8" => json!({"scalar": {"type": "int8", "quantile": 0.99}}),
                                "turbo1" => json!({"turbo": {"bits": "bits1"}}),
                                "turbo2" => json!({"turbo": {"bits": "bits2"}}),
                                "turbo4" => json!({"turbo": {"bits": "bits4"}}),
                                "turbo8" => json!({"turbo": {"bits": "bits8"}}),
                                other => panic!("LADDER_INLINE_QUANT={other}: unknown name"),
                            };
                            serde_json::from_value::<QuantizationConfig>(config).unwrap()
                        });
                        (
                            Indexes::Hnsw(serde_json::from_value(hnsw).unwrap()),
                            quantization,
                        )
                    }
                };
                let config = segment_config(
                    &cfg,
                    dim,
                    VectorStorageType::Mmap,
                    index,
                    quantization_config,
                    cfg.id_tracker_memory,
                );
                let temp_dir = Builder::new().prefix("ladder_builder").tempdir().unwrap();
                let mut builder = SegmentBuilder::new(
                    temp_dir.path(),
                    &config,
                    &HnswGlobalConfig::default(),
                    FeatureFlags::default(),
                )
                .unwrap();
                let started = Instant::now();
                // As the optimizer does for a tenant field: its points get consecutive offsets.
                // The order comes from the field index of the source segment.
                if cfg.tenant_index && columns.names.iter().any(|n| n == payload::TENANT_FIELD) {
                    let key = JsonPath::new(payload::TENANT_FIELD);
                    let schema: PayloadFieldSchema =
                        serde_json::from_value(json!({"type": "keyword", "is_tenant": true}))
                            .unwrap();
                    source
                        .create_field_index(points as u64 + 1, &key, Some(&schema))
                        .unwrap();
                    builder.set_defragment_keys(vec![key]);
                }
                builder.update(&[&source], &AtomicBool::new(false)).unwrap();
                for (name, schema) in
                    columns.index_schemas(cfg.payload_index_on_disk, cfg.tenant_index, &field_usage)
                {
                    let schema: PayloadFieldSchema = serde_json::from_value(schema).unwrap();
                    builder.add_indexed_field(JsonPath::new(&name), schema);
                }
                let copy_seconds = started.elapsed().as_secs_f64();
                println!("points copied in {copy_seconds:.1} s; {}", memory_line());
                // The builder has its own copy: free the disk before the index build
                drop(source);
                drop(source_dir);
                let started = Instant::now();
                let segment = builder.build_for_test(&segments_path);
                segment.flush(true).unwrap();
                let index_seconds = started.elapsed().as_secs_f64();
                (segment, copy_seconds, index_seconds)
            };
            let (segment, copy_seconds, index_seconds) = match cfg.variant {
                Variant::Ladder => with_ladder_enabled(build),
                Variant::Hnsw | Variant::HnswInline => with_ladder_disabled(build),
            };
            let meta = json!({
                "key": segment_key,
                "uuid": segment.uuid.to_string(),
                "fill_seconds": fill_seconds,
                "copy_seconds": copy_seconds,
                "index_seconds": index_seconds,
                "build_peak_rss_mib": peak_rss_mib(),
                "storage_type": format!(
                    "{:?}",
                    segment.config().vector_data[DEFAULT_VECTOR_NAME].storage_type
                ),
            });
            println!(
                "segment built: rows into the source segment (with the exact scan) \
                 {fill_seconds:.1} s, copy {copy_seconds:.1} s, payload and vector indexes \
                 {index_seconds:.1} s; {}",
                memory_line(),
            );
            let built = Built {
                path: segment.data_path(),
                uuid: segment.uuid,
                meta,
            };
            if let Some(dir) = &segment_dir {
                fs::write(
                    dir.join("bench_meta.json"),
                    serde_json::to_string_pretty(&built.meta).unwrap(),
                )
                .unwrap();
            }
            drop(segment);
            built
        }
        (None, None) => unreachable!("a source segment is filled without a kept segment"),
    };

    let sizes = file_sizes(&built.path);
    let mut total_bytes = 0;
    for (file, size) in &sizes {
        total_bytes += size;
        println!("  {size:>12} B  {}", file.display());
    }
    println!("  {total_bytes:>12} B  total");

    let dataset = env_or(
        "LADDER_DATASET",
        vectors_path
            .parent()
            .and_then(|dir| dir.file_name())
            .map_or("dataset".to_owned(), |name| {
                name.to_string_lossy().into_owned()
            }),
    );
    let mut base = serde_json::Map::new();
    base.insert(
        "run".to_owned(),
        json!(env_or("LADDER_RUN_NAME", String::new())),
    );
    base.insert("dataset".to_owned(), json!(dataset));
    base.insert("points".to_owned(), json!(points));
    base.insert("dim".to_owned(), json!(dim));
    base.insert("distance".to_owned(), json!(cfg.distance_name()));
    base.insert("variant".to_owned(), json!(cfg.variant.name()));
    base.insert("datatype".to_owned(), json!(cfg.datatype_name()));
    if cfg.variant == Variant::HnswInline {
        base.insert("inline_quantization".to_owned(), json!(inline_quant()));
    }
    if let Ok(server) = std::env::var("LADDER_S3_SERVER") {
        // What answers at `LADDER_S3_ENDPOINT`, in words, for whoever reads the rows of mode `s3`
        base.insert("s3_server".to_owned(), json!(server));
    }
    base.insert(
        "payload_index".to_owned(),
        json!(if cfg.payload_index_on_disk {
            "cold"
        } else {
            "ram"
        }),
    );
    base.insert(
        "id_tracker".to_owned(),
        json!(format!("{:?}", cfg.id_tracker_memory)),
    );
    match cfg.variant {
        Variant::Ladder => (),
        Variant::Hnsw | Variant::HnswInline => {
            let memory = cfg
                .hnsw_memory()
                .unwrap_or("cached (the default)".to_owned());
            base.insert("hnsw_memory".to_owned(), json!(memory));
            base.insert("hnsw_payload_links".to_owned(), json!(hnsw_payload_links()));
        }
    }
    let mut report = Report {
        file: std::env::var("LADDER_RESULTS").ok().map(|path| {
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap()
        }),
        base,
    };
    report.emit(
        "build",
        json!({
            "build": built.meta,
            "total_bytes": total_bytes,
            "files": sizes
                .iter()
                .map(|(file, size)| json!({"file": file.display().to_string(), "bytes": size}))
                .collect::<Vec<_>>(),
        }),
    );
    println!("# filter cases (selectivity measured on these {points} points)");
    for (index, case) in cases.iter().enumerate() {
        let exact = &truth.cases[index];
        let matches: u64 = exact.iter().map(|e| e.matches).sum();
        let selectivity = matches as f64 / exact.len().max(1) as f64 / points as f64;
        println!(
            "  {}: {}; {} queries, {:.5} of the points match on average",
            case.name,
            case.definition,
            case.queries.len(),
            selectivity,
        );
        report.emit(
            "case",
            json!({
                "case": case.name,
                "definition": case.definition,
                "queries": case.queries.len(),
                "selectivity": selectivity,
            }),
        );
    }
    if std::env::var("LADDER_BUILD_ONLY").as_deref() == Ok("1") {
        return;
    }

    let filters: Vec<Vec<Option<Filter>>> = cases
        .iter()
        .map(|case| {
            case.queries
                .iter()
                .map(|(_, pred)| {
                    pred.as_ref()
                        .map(|pred| serde_json::from_value(pred.filter_json(&columns)).unwrap())
                })
                .collect()
        })
        .collect();
    let bench = Bench {
        cfg: &cfg,
        path: built.path.clone(),
        uuid: built.uuid,
        sizes,
        queries: &tests,
        cases: &cases,
        filters,
        truth: &truth,
    };

    if cfg.has_phase("nocache") {
        println!("# local files as the remote, no cache: every read is a request");
        let (remote, stats) = bench.open_no_cache(&mut report);
        bench.sweep(&remote, &stats, &mut report, "no_cache");
        drop(remote);
        println!("{}", memory_line());
    }

    if cfg.has_phase("cold") {
        println!("# cold start: local files as the remote, through a fresh disk cache");
        bench.cold_start(&mut report);
        println!("{}", memory_line());
    }

    if cfg.has_phase("warm") {
        println!("# warm disk cache: every query a second time, single thread ({MS_NOTE})");
        bench.sweep_disk_cache(&mut report);
        println!("{}", memory_line());
    }

    if let Ok(bucket) = std::env::var("LADDER_S3_BUCKET") {
        run_s3(&bench, bucket, &mut report);
    }
}

/// Uploads the segment directory to the bucket and queries it from there.
fn run_s3(bench: &Bench<'_>, bucket: String, report: &mut Report) {
    let aws_config = AwsConfig {
        bucket,
        region: std::env::var("LADDER_S3_REGION").ok(),
        endpoint: std::env::var("LADDER_S3_ENDPOINT").ok(),
        s3_express: std::env::var("LADDER_S3_EXPRESS").as_deref() == Ok("1"),
        native_append: false,
        credentials: AwsCredentials::Default,
    };
    let prefix = env_or("LADDER_S3_PREFIX", "ladder-bench".to_owned());
    let key_prefix = format!("{prefix}/{}", bench.uuid);

    let store = AmazonS3::build_store(&aws_config).expect("build S3 store");
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let started = Instant::now();
    let mut keys = Vec::new();
    runtime.block_on(async {
        for (file, _) in &bench.sizes {
            let key = format!("{key_prefix}/{}", file.to_string_lossy().replace('\\', "/"));
            let bytes = fs::read(bench.path.join(file)).unwrap();
            store
                .put(
                    &ObjectPath::from(key.as_str()),
                    bytes::Bytes::from(bytes).into(),
                )
                .await
                .expect("upload segment file");
            keys.push(key);
        }
    });
    println!(
        "# S3: {} objects uploaded under {key_prefix} in {:.1} s",
        keys.len(),
        started.elapsed().as_secs_f64(),
    );

    let stats = RemoteIoStats::default();
    let blob_fs = BlobFs::<ObjectStoreSource<AmazonS3>>::from_context(aws_config)
        .expect("blob fs")
        .with_stats(stats.clone());
    let started = Instant::now();
    let (remote, open_cost) = measure(&stats, || {
        ReadOnlySegment::<BlobFile<ObjectStoreSource<AmazonS3>>>::open(
            &blob_fs,
            Path::new(&key_prefix),
            bench.uuid,
            None,
            None,
        )
        .expect("read-only open over S3")
    });
    let open_ms = started.elapsed().as_secs_f64() * 1000.0;
    println!("open: {open_cost}; {open_ms:.0} ms");
    let s3_note = "object store over HTTP, no cache; wall times are those of this endpoint";
    let mut fields = cost_json(&open_cost);
    fields["mode"] = json!("s3");
    fields["ms"] = json!(open_ms);
    fields["ms_note"] = json!(s3_note);
    report.emit("open", fields);

    // The first query after the open, before anything else is read
    let (case_index, knob, top) = bench.combinations("nocache")[0];
    let params = knob.apply();
    let (query, _) = bench.cases[case_index].queries[0];
    let filter = bench.filters[case_index][0].as_ref();
    let started = Instant::now();
    let (found, cost) = measure(&stats, || {
        search(
            &remote,
            &bench.queries[query].vector,
            filter,
            top,
            params.as_ref(),
        )
    });
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let (hits, expected) = bench.hits(case_index, 0, top, &found);
    println!(
        "first query | {} | {} | {top} | {hits} of {expected} exact | {cost} | {ms:.1} ms",
        bench.cases[case_index].name,
        knob.label(),
    );
    let mut fields = cost_json(&cost);
    fields["mode"] = json!("s3");
    fields["case"] = json!(bench.cases[case_index].name);
    fields["knobs"] = knob.json();
    fields["knobs_label"] = json!(knob.label());
    fields["top"] = json!(top);
    fields["query"] = json!(0);
    fields["found"] = json!(found.len());
    fields["hits"] = json!(hits);
    fields["expected"] = json!(expected);
    fields["ms"] = json!(ms);
    fields["open_ms"] = json!(open_ms);
    fields["ms_note"] = json!(s3_note);
    report.emit("first_query", fields);

    bench.sweep(&remote, &stats, report, "s3");
    drop(remote);

    if std::env::var("LADDER_S3_KEEP").as_deref() != Ok("1") {
        runtime.block_on(async {
            for key in &keys {
                store
                    .delete(&ObjectPath::from(key.as_str()))
                    .await
                    .expect("delete uploaded object");
            }
        });
        println!("# S3: {} uploaded objects deleted", keys.len());
    }
}
