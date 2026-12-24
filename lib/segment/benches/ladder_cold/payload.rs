//! Payload fields of the benchmark points, the filter cases over them, and the bench's own
//! evaluation of the conditions (for the exact filtered truth).
//!
//! Two sources of fields:
//! - synthetic fields for a dataset without filter queries (`tenant`, `label`, `num`, `place`,
//!   `cluster`), a function of the row number and, for `cluster`, of the vector;
//! - the fields of a `payloads.jsonl` that the conditions of the test queries refer to.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead as _, BufReader};
use std::path::Path;

use fs_err as fs;
use rayon::prelude::*;
use serde_json::{Map, Value, json};

use super::npy::Npy;
use super::truth::dot;

pub enum Column {
    /// Keyword values of a row: `ids[offsets[row]..offsets[row + 1]]`, indexes into `dict`.
    Str {
        dict: Vec<String>,
        offsets: Vec<u32>,
        ids: Vec<u32>,
    },
    /// One number per row, NaN where missing. `integral`: every value is a whole number.
    Num { values: Vec<f64>, integral: bool },
    /// One geo point per row, `(longitude, latitude)`.
    Geo { values: Vec<(f32, f32)> },
}

pub struct Columns {
    pub names: Vec<String>,
    pub columns: Vec<Column>,
}

impl Columns {
    pub fn empty() -> Self {
        Self {
            names: Vec::new(),
            columns: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    fn field(&self, name: &str) -> usize {
        self.names
            .iter()
            .position(|n| n == name)
            .unwrap_or_else(|| panic!("no payload field {name}"))
    }

    fn dict_id(&self, field: usize, value: &str) -> Option<u32> {
        match &self.columns[field] {
            Column::Str { dict, .. } => dict.iter().position(|v| v == value).map(|i| i as u32),
            Column::Num { .. } | Column::Geo { .. } => None,
        }
    }

    pub fn set_num(&mut self, name: &str, row: usize, value: f64) {
        let field = self.field(name);
        match &mut self.columns[field] {
            Column::Num { values, .. } => values[row] = value,
            Column::Str { .. } | Column::Geo { .. } => panic!("{name} is not a number field"),
        }
    }

    /// The payload of a row as stored in the segment.
    pub fn payload_json(&self, row: usize) -> Map<String, Value> {
        let mut map = Map::new();
        for (name, column) in self.names.iter().zip(&self.columns) {
            match column {
                Column::Str { dict, offsets, ids } => {
                    let own = &ids[offsets[row] as usize..offsets[row + 1] as usize];
                    match own {
                        [] => (),
                        [one] => {
                            map.insert(name.clone(), json!(dict[*one as usize]));
                        }
                        many => {
                            let values: Vec<&str> =
                                many.iter().map(|&id| dict[id as usize].as_str()).collect();
                            map.insert(name.clone(), json!(values));
                        }
                    }
                }
                Column::Num { values, integral } => {
                    let value = values[row];
                    if value.is_nan() {
                        continue;
                    }
                    if *integral {
                        map.insert(name.clone(), json!(value as i64));
                    } else {
                        map.insert(name.clone(), json!(value));
                    }
                }
                Column::Geo { values } => {
                    let (lon, lat) = values[row];
                    map.insert(name.clone(), json!({"lon": lon, "lat": lat}));
                }
            }
        }
        map
    }

    /// Field index schemas in the REST shape: keyword for text fields, integer or float for
    /// numbers. `cold`: indexes that stay on disk and are read on demand. `usage`: per field,
    /// whether its conditions match a value and whether they give a range.
    pub fn index_schemas(
        &self,
        cold: bool,
        tenant_index: bool,
        usage: &HashMap<String, (bool, bool)>,
    ) -> Vec<(String, Value)> {
        self.names
            .iter()
            .zip(&self.columns)
            .map(|(name, column)| {
                let (lookup, range) = usage.get(name).copied().unwrap_or((true, true));
                let mut schema = match column {
                    Column::Str { .. } => json!({"type": "keyword"}),
                    Column::Num { integral: true, .. } => {
                        json!({"type": "integer", "lookup": lookup, "range": range})
                    }
                    Column::Num {
                        integral: false, ..
                    } => json!({"type": "float"}),
                    Column::Geo { .. } => json!({"type": "geo"}),
                };
                if cold {
                    schema["memory"] = json!("cold");
                }
                if tenant_index && name == TENANT_FIELD {
                    schema["is_tenant"] = json!(true);
                }
                (name.clone(), schema)
            })
            .collect()
    }
}

/// The synthetic field declared as the tenant field: its points are stored together.
pub const TENANT_FIELD: &str = "tenant";

/// Per field of the conditions of `cases`: whether one matches a value, whether one is a range.
pub fn field_usage(columns: &Columns, cases: &[Case]) -> HashMap<String, (bool, bool)> {
    fn visit(pred: &Pred, columns: &Columns, usage: &mut HashMap<String, (bool, bool)>) {
        match pred {
            Pred::Str { field, .. } | Pred::Num { field, .. } | Pred::AnyNum { field, .. } => {
                usage.entry(columns.names[*field].clone()).or_default().0 = true;
            }
            Pred::Range { field, .. } => {
                usage.entry(columns.names[*field].clone()).or_default().1 = true;
            }
            Pred::WestOf { .. } => {}
            Pred::All(parts) | Pred::Any(parts) => {
                for part in parts {
                    visit(part, columns, usage);
                }
            }
            Pred::Not(part) => visit(part, columns, usage),
        }
    }
    let mut usage = HashMap::new();
    for pred in cases
        .iter()
        .flat_map(|case| case.queries.iter().filter_map(|(_, pred)| pred.as_ref()))
    {
        visit(pred, columns, &mut usage);
    }
    usage
}

#[derive(Clone, Debug)]
pub enum Pred {
    /// The field holds this keyword. `id`: the keyword in the dictionary, `None` if no row
    /// has it.
    Str {
        field: usize,
        id: Option<u32>,
        value: String,
    },
    Num {
        field: usize,
        value: f64,
    },
    Range {
        field: usize,
        gt: Option<f64>,
        gte: Option<f64>,
        lt: Option<f64>,
        lte: Option<f64>,
    },
    /// The field holds one of these numbers.
    AnyNum {
        field: usize,
        values: Vec<f64>,
    },
    /// The geo point lies between the date line and this longitude to the east of it.
    WestOf {
        field: usize,
        lon: f32,
    },
    All(Vec<Pred>),
    Any(Vec<Pred>),
    Not(Box<Pred>),
}

impl Pred {
    pub fn matches(&self, columns: &Columns, row: usize) -> bool {
        match self {
            Pred::Str {
                field,
                id,
                value: _,
            } => match (&columns.columns[*field], id) {
                (Column::Str { offsets, ids, .. }, Some(id)) => {
                    ids[offsets[row] as usize..offsets[row + 1] as usize].contains(id)
                }
                (Column::Str { .. }, None) | (Column::Num { .. } | Column::Geo { .. }, _) => false,
            },
            Pred::Num { field, value } => match &columns.columns[*field] {
                Column::Num { values, .. } => values[row] == *value,
                Column::Str { .. } | Column::Geo { .. } => false,
            },
            Pred::AnyNum { field, values: any } => match &columns.columns[*field] {
                Column::Num { values, .. } => any.contains(&values[row]),
                Column::Str { .. } | Column::Geo { .. } => false,
            },
            Pred::WestOf { field, lon } => match &columns.columns[*field] {
                Column::Geo { values } => values[row].0 <= *lon,
                Column::Str { .. } | Column::Num { .. } => false,
            },
            Pred::Range {
                field,
                gt,
                gte,
                lt,
                lte,
            } => match &columns.columns[*field] {
                Column::Num { values, .. } => {
                    let v = values[row];
                    !v.is_nan()
                        && gt.is_none_or(|b| v > b)
                        && gte.is_none_or(|b| v >= b)
                        && lt.is_none_or(|b| v < b)
                        && lte.is_none_or(|b| v <= b)
                }
                Column::Str { .. } | Column::Geo { .. } => false,
            },
            Pred::All(parts) => parts.iter().all(|p| p.matches(columns, row)),
            Pred::Any(parts) => parts.iter().any(|p| p.matches(columns, row)),
            Pred::Not(part) => !part.matches(columns, row),
        }
    }

    fn number_json(value: f64) -> Value {
        if value.fract() == 0.0 && value.abs() < 9.0e15 {
            json!(value as i64)
        } else {
            json!(value)
        }
    }

    /// One condition of a filter in the REST shape.
    fn condition_json(&self, columns: &Columns) -> Value {
        match self {
            Pred::Str { field, value, .. } => {
                json!({"key": columns.names[*field], "match": {"value": value}})
            }
            Pred::Num { field, value } => {
                json!({"key": columns.names[*field], "match": {"value": Self::number_json(*value)}})
            }
            Pred::Range {
                field,
                gt,
                gte,
                lt,
                lte,
            } => {
                let mut range = Map::new();
                for (name, bound) in [("gt", gt), ("gte", gte), ("lt", lt), ("lte", lte)] {
                    if let Some(bound) = bound {
                        range.insert(name.to_owned(), json!(bound));
                    }
                }
                json!({"key": columns.names[*field], "range": range})
            }
            Pred::AnyNum { field, values } => {
                let values: Vec<Value> = values.iter().map(|&v| Self::number_json(v)).collect();
                json!({"key": columns.names[*field], "match": {"any": values}})
            }
            Pred::WestOf { field, lon } => json!({
                "key": columns.names[*field],
                "geo_bounding_box": {
                    "top_left": {"lon": -180.0, "lat": 90.0},
                    "bottom_right": {"lon": lon, "lat": -90.0},
                },
            }),
            Pred::All(parts) => {
                let parts: Vec<Value> = parts.iter().map(|p| p.condition_json(columns)).collect();
                json!({"must": parts})
            }
            Pred::Any(parts) => {
                let parts: Vec<Value> = parts.iter().map(|p| p.condition_json(columns)).collect();
                json!({"should": parts})
            }
            Pred::Not(part) => json!({"must_not": [part.condition_json(columns)]}),
        }
    }

    /// The whole filter in the REST shape.
    pub fn filter_json(&self, columns: &Columns) -> Value {
        match self {
            Pred::All(_) | Pred::Any(_) | Pred::Not(_) => self.condition_json(columns),
            Pred::Str { .. }
            | Pred::Num { .. }
            | Pred::AnyNum { .. }
            | Pred::Range { .. }
            | Pred::WestOf { .. } => {
                json!({"must": [self.condition_json(columns)]})
            }
        }
    }
}

pub struct Case {
    /// Human-readable name, used in every output.
    pub name: String,
    /// The condition in plain words.
    pub definition: String,
    /// Index of the query and its condition; `None`: no filter.
    pub queries: Vec<(usize, Option<Pred>)>,
}

pub fn unfiltered_case(query_count: usize) -> Case {
    Case {
        name: "unfiltered".to_owned(),
        definition: "no filter".to_owned(),
        queries: (0..query_count).map(|q| (q, None)).collect(),
    }
}

// ---------------------------------------------------------------------------------------------
// Synthetic fields
// ---------------------------------------------------------------------------------------------

const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64 output for state `x`.
fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(GOLDEN);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Tenant names in dictionary order of [`tenant_of_row`]'s ids.
const TENANTS: [&str; 7] = ["t10", "t1", "t01", "t001", "t2", "t5", "rest"];

/// The tenant of a row, by a hash of the row number: 10% / 1% / 0.1% / 0.01% / 2% / 5% of the
/// rows, the remaining 81.89% in `rest`.
fn tenant_of_row(row: u64) -> u32 {
    share_class(splitmix64(row ^ 0x7e4a) % 100_000)
}

/// The class of `u`, uniform in `0..100_000`: 10% / 1% / 0.1% / 0.01% / 2% / 5%, then the rest.
fn share_class(u: u64) -> u32 {
    if u < 10_000 {
        0
    } else if u < 11_000 {
        1
    } else if u < 11_100 {
        2
    } else if u < 11_110 {
        3
    } else if u < 13_110 {
        4
    } else if u < 18_110 {
        5
    } else {
        6
    }
}

/// Label names in dictionary order of [`share_class`]'s ids.
const LABELS: [&str; 7] = ["l10", "l1", "l01", "l001", "l2", "l5", "rest"];

/// The label of a row: the shares of the tenants, by an independent hash of the row number.
fn label_of_row(row: u64) -> u32 {
    share_class(splitmix64(row ^ 0x1abe_1000) % 100_000)
}

/// Uniform in `0..1_000_000`, by a hash of the row number.
fn num_of_row(row: u64) -> u32 {
    (splitmix64(row ^ 0x6e75) % 1_000_000) as u32
}

/// Longitude and latitude, uniform in degrees, by hashes of the row number.
fn place_of_row(row: u64) -> (f32, f32) {
    let unit = |salt: u64| (splitmix64(row ^ salt) % (1 << 20)) as f32 / (1 << 20) as f32;
    (
        unit(0x0067_656f) * 360.0 - 180.0,
        unit(0x6c61_7400) * 120.0 - 60.0,
    )
}

pub const CLUSTERS: usize = 100;

/// All fields of the first `points` rows; `cluster` is filled in while the vectors
/// are read ([`Columns::set_num`]).
pub fn synthetic_columns(points: usize) -> Columns {
    let tenants: Vec<u32> = (0..points as u64)
        .into_par_iter()
        .map(tenant_of_row)
        .collect();
    let labels: Vec<u32> = (0..points as u64)
        .into_par_iter()
        .map(label_of_row)
        .collect();
    let nums: Vec<f64> = (0..points as u64)
        .into_par_iter()
        .map(|row| f64::from(num_of_row(row)))
        .collect();
    let places: Vec<(f32, f32)> = (0..points as u64)
        .into_par_iter()
        .map(place_of_row)
        .collect();
    Columns {
        names: vec![
            TENANT_FIELD.to_owned(),
            "label".to_owned(),
            "num".to_owned(),
            "cluster".to_owned(),
            "place".to_owned(),
        ],
        columns: vec![
            Column::Str {
                dict: TENANTS.iter().map(|t| (*t).to_owned()).collect(),
                offsets: (0..=points as u32).collect(),
                ids: tenants,
            },
            Column::Str {
                dict: LABELS.iter().map(|t| (*t).to_owned()).collect(),
                offsets: (0..=points as u32).collect(),
                ids: labels,
            },
            Column::Num {
                values: nums,
                integral: true,
            },
            Column::Num {
                values: vec![f64::NAN; points],
                integral: true,
            },
            Column::Geo { values: places },
        ],
    }
}

/// The cluster centers: 100 distinct rows of the whole file, drawn by a SplitMix64 stream
/// with seed 7.
pub fn cluster_centers(npy: &mut Npy) -> Vec<f32> {
    let mut state = 7u64;
    let mut rows: Vec<usize> = Vec::with_capacity(CLUSTERS);
    while rows.len() < CLUSTERS {
        let row = (splitmix64(state) % npy.rows as u64) as usize;
        state = state.wrapping_add(GOLDEN);
        if !rows.contains(&row) {
            rows.push(row);
        }
    }
    let mut centers = Vec::with_capacity(CLUSTERS * npy.dim);
    for row in rows {
        centers.extend_from_slice(&npy.read_rows(row, 1));
    }
    centers
}

/// The center with the largest dot product.
pub fn nearest_cluster(centers: &[f32], vector: &[f32]) -> u8 {
    centers
        .chunks_exact(vector.len())
        .enumerate()
        .map(|(c, center)| (dot(vector, center), c))
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .map_or(0, |(_, c)| c as u8)
}

/// The clusters by the dot product of their centers with `vector`, the nearest first.
pub fn clusters_by_distance(centers: &[f32], vector: &[f32]) -> Vec<u8> {
    let scores: Vec<f32> = centers
        .chunks_exact(vector.len())
        .map(|center| dot(vector, center))
        .collect();
    let mut order: Vec<u8> = (0..scores.len() as u8).collect();
    order.sort_by(|&a, &b| scores[usize::from(b)].total_cmp(&scores[usize::from(a)]));
    order
}

/// The filter cases over the synthetic fields, each on the first `filter_queries` queries.
/// `query_clusters`: of every query, its [`clusters_by_distance`].
pub fn synthetic_cases(
    columns: &Columns,
    query_clusters: &[Vec<u8>],
    filter_queries: usize,
) -> Vec<Case> {
    let tenant = columns.field(TENANT_FIELD);
    let label = columns.field("label");
    let has_label = |name: &str| Pred::Str {
        field: label,
        id: columns.dict_id(label, name),
        value: name.to_owned(),
    };
    let num = columns.field("num");
    let cluster = columns.field("cluster");
    let is_tenant = |name: &str| Pred::Str {
        field: tenant,
        id: columns.dict_id(tenant, name),
        value: name.to_owned(),
    };
    let num_below = |bound: f64| Pred::Range {
        field: num,
        gt: None,
        gte: None,
        lt: Some(bound),
        lte: None,
    };
    let num_from = |bound: f64| Pred::Range {
        field: num,
        gt: None,
        gte: Some(bound),
        lt: None,
        lte: None,
    };
    let count = filter_queries.min(query_clusters.len());
    let fixed = |name: &str, definition: &str, pred: Pred| Case {
        name: name.to_owned(),
        definition: definition.to_owned(),
        queries: (0..count).map(|q| (q, Some(pred.clone()))).collect(),
    };
    let far_cluster = |q: usize| {
        let own = usize::from(query_clusters[q][0]);
        ((own + 1 + q % 99) % CLUSTERS) as f64
    };
    let mut cases = vec![
        fixed(
            "keyword, not a tenant, 10% of points",
            "label = l10",
            has_label("l10"),
        ),
        fixed(
            "keyword, not a tenant, 1% of points",
            "label = l1",
            has_label("l1"),
        ),
        fixed(
            "keyword, not a tenant, 0.1% of points",
            "label = l01",
            has_label("l01"),
        ),
        fixed(
            "tenant with 10% of points",
            "tenant = t10",
            is_tenant("t10"),
        ),
        fixed("tenant with 1% of points", "tenant = t1", is_tenant("t1")),
        fixed(
            "tenant with 0.1% of points",
            "tenant = t01",
            is_tenant("t01"),
        ),
        fixed(
            "tenant with 0.01% of points",
            "tenant = t001",
            is_tenant("t001"),
        ),
        fixed(
            "numeric range, 50% of points",
            "num < 500000",
            num_below(500_000.0),
        ),
        fixed(
            "numeric range, 1% of points",
            "num < 10000",
            num_below(10_000.0),
        ),
        fixed(
            "tenant 10% AND numeric range 10% (1% of points)",
            "tenant = t10 AND num < 100000",
            Pred::All(vec![is_tenant("t10"), num_below(100_000.0)]),
        ),
        fixed(
            "one of four tenants, OR (18% of points)",
            "tenant = t10 OR tenant = t5 OR tenant = t2 OR tenant = t1",
            Pred::Any(vec![
                is_tenant("t10"),
                is_tenant("t5"),
                is_tenant("t2"),
                is_tenant("t1"),
            ]),
        ),
        fixed(
            "range A OR range B (50% of points)",
            "num < 250000 OR num >= 750000",
            Pred::Any(vec![num_below(250_000.0), num_from(750_000.0)]),
        ),
        Case {
            name: "cluster far from the query (about 1% of points)".to_owned(),
            definition: "cluster = one of the 100 clusters that is not the query's own \
                         (the query's cluster number + 1 + query number mod 99, mod 100)"
                .to_owned(),
            queries: (0..count)
                .map(|q| {
                    let pred = Pred::Num {
                        field: cluster,
                        value: far_cluster(q),
                    };
                    (q, Some(pred))
                })
                .collect(),
        },
    ];

    // Wide filters. One half passes points at random, the other cuts out what is near the query
    let place = columns.field("place");
    let west_of = |percent: u32| Pred::WestOf {
        field: place,
        lon: -180.0 + 3.6 * percent as f32,
    };
    let percent_of = |percent: u32| f64::from(percent) * 10_000.0;
    for percent in [10, 30, 60, 70, 80, 90, 99] {
        cases.push(fixed(
            &format!("wide range, {percent}% of points"),
            &format!("num < {percent}0000"),
            num_below(percent_of(percent)),
        ));
    }
    cases.push(fixed(
        "narrow geo box, 1% of points",
        "place in 1% of the longitudes from the date line on",
        west_of(1),
    ));
    for percent in [10, 30, 60, 90] {
        cases.push(fixed(
            &format!("wide geo box, {percent}% of points"),
            &format!("place in the {percent}% of longitudes from the date line on"),
            west_of(percent),
        ));
    }
    cases.push(fixed(
        "wide geo box OR range (60% of points)",
        "place in half of the longitudes OR num < 200000",
        Pred::Any(vec![west_of(50), num_below(percent_of(20))]),
    ));
    cases.push(fixed(
        "wide geo box AND range (60% of points)",
        "place in 80% of the longitudes AND num < 750000",
        Pred::All(vec![west_of(80), num_below(percent_of(75))]),
    ));
    cases.push(fixed(
        "wide NOT keyword (90% of points)",
        "NOT label = l10",
        Pred::Not(Box::new(has_label("l10"))),
    ));
    let numbers = |clusters: &[u8]| clusters.iter().map(|&c| f64::from(c)).collect::<Vec<_>>();
    for cut in [1, 5, 10, 20, 40, 60, 80, 90] {
        cases.push(Case {
            name: format!("topics cut {cut:02}, by exclusion"),
            definition: format!("NOT cluster in the {cut} of {CLUSTERS} nearest to the query"),
            queries: (0..count)
                .map(|q| {
                    let near = Pred::AnyNum {
                        field: cluster,
                        values: numbers(&query_clusters[q][..cut]),
                    };
                    (q, Some(Pred::Not(Box::new(near))))
                })
                .collect(),
        });
    }
    for cut in [10, 40, 80] {
        cases.push(Case {
            name: format!("topics cut {cut:02}, by a list of the others"),
            definition: format!(
                "cluster in the {} of {CLUSTERS} farthest from the query",
                CLUSTERS - cut
            ),
            queries: (0..count)
                .map(|q| {
                    let far = Pred::AnyNum {
                        field: cluster,
                        values: numbers(&query_clusters[q][cut..]),
                    };
                    (q, Some(far))
                })
                .collect(),
        });
    }
    // A narrow condition together with one that many points pass
    for (name, definition, pred) in [
        (
            "both: keyword 0.1% AND range 50%",
            "label = l01 AND num < 500000",
            vec![has_label("l01"), num_below(percent_of(50))],
        ),
        (
            "both: keyword 1% AND range 90%",
            "label = l1 AND num < 900000",
            vec![has_label("l1"), num_below(percent_of(90))],
        ),
        (
            "both: keyword 1% AND geo 30%",
            "label = l1 AND place in 30% of the longitudes",
            vec![has_label("l1"), west_of(30)],
        ),
        (
            "both: tenant 1% AND geo 60%",
            "tenant = t1 AND place in 60% of the longitudes",
            vec![is_tenant("t1"), west_of(60)],
        ),
        (
            "both: keyword 10% AND geo 10%",
            "label = l10 AND place in 10% of the longitudes",
            vec![has_label("l10"), west_of(10)],
        ),
        (
            "both: keyword 10% AND range 60%",
            "label = l10 AND num < 600000",
            vec![has_label("l10"), num_below(percent_of(60))],
        ),
        (
            "both: keyword 1% AND (geo 30% OR range 20%)",
            "label = l1 AND (place in 30% of the longitudes OR num < 200000)",
            vec![
                has_label("l1"),
                Pred::Any(vec![west_of(30), num_below(percent_of(20))]),
            ],
        ),
    ] {
        cases.push(fixed(name, definition, Pred::All(pred)));
    }
    cases.push(Case {
        name: "both: keyword 1% AND topics cut 40".to_owned(),
        definition: format!(
            "label = l1 AND NOT cluster in the 40 of {CLUSTERS} nearest to the query"
        ),
        queries: (0..count)
            .map(|q| {
                let near = Pred::AnyNum {
                    field: cluster,
                    values: numbers(&query_clusters[q][..40]),
                };
                let not_near = Pred::Not(Box::new(near));
                (q, Some(Pred::All(vec![has_label("l1"), not_near])))
            })
            .collect(),
    });
    for keep in [5, 20] {
        cases.push(Case {
            name: format!("topics kept {keep:02}, the nearest"),
            definition: format!("cluster in the {keep} of {CLUSTERS} nearest to the query"),
            queries: (0..count)
                .map(|q| {
                    let near = Pred::AnyNum {
                        field: cluster,
                        values: numbers(&query_clusters[q][..keep]),
                    };
                    (q, Some(near))
                })
                .collect(),
        });
    }
    cases
}

// ---------------------------------------------------------------------------------------------
// Fields of a payload file
// ---------------------------------------------------------------------------------------------

/// A condition of a test query, before the fields are loaded. The shape of the
/// vector-db-benchmark datasets: `{"and": [{field: {"match": {"value": v}}}, ...], "or": [...]}`
/// with `match` or `range` (`gt`, `gte`, `lt`, `lte`) per field.
#[derive(Clone, Debug)]
enum RawCond {
    Match { field: String, value: Value },
    Range { field: String, range: Value },
}

fn raw_conditions(list: Option<&Value>) -> Vec<RawCond> {
    let Some(list) = list.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in list {
        for (field, criteria) in entry.as_object().into_iter().flatten() {
            for (kind, body) in criteria.as_object().into_iter().flatten() {
                match kind.as_str() {
                    "match" => out.push(RawCond::Match {
                        field: field.clone(),
                        value: body["value"].clone(),
                    }),
                    "range" => out.push(RawCond::Range {
                        field: field.clone(),
                        range: body.clone(),
                    }),
                    other => panic!("unsupported condition kind {other:?} on {field}"),
                }
            }
        }
    }
    out
}

impl RawCond {
    fn field(&self) -> &str {
        match self {
            RawCond::Match { field, .. } | RawCond::Range { field, .. } => field,
        }
    }

    fn is_text(&self) -> bool {
        match self {
            RawCond::Match { value, .. } => value.is_string(),
            RawCond::Range { .. } => false,
        }
    }

    fn label(&self) -> String {
        match self {
            RawCond::Match { field, .. } => format!("match on `{field}`"),
            RawCond::Range { field, .. } => format!("range on `{field}`"),
        }
    }

    fn resolve(&self, columns: &Columns) -> Pred {
        match self {
            RawCond::Match { field, value } => {
                let field = columns.field(field);
                match value {
                    Value::String(text) => Pred::Str {
                        field,
                        id: columns.dict_id(field, text),
                        value: text.clone(),
                    },
                    other @ (Value::Null
                    | Value::Bool(_)
                    | Value::Number(_)
                    | Value::Array(_)
                    | Value::Object(_)) => Pred::Num {
                        field,
                        value: other.as_f64().expect("match value is text or a number"),
                    },
                }
            }
            RawCond::Range { field, range } => Pred::Range {
                field: columns.field(field),
                gt: range.get("gt").and_then(Value::as_f64),
                gte: range.get("gte").and_then(Value::as_f64),
                lt: range.get("lt").and_then(Value::as_f64),
                lte: range.get("lte").and_then(Value::as_f64),
            },
        }
    }
}

/// Loads the fields the `conditions` of the test queries refer to from the first `points`
/// lines of `payload_path`, and groups the queries into one case per kind of condition.
pub fn file_columns_and_cases(
    payload_path: &Path,
    points: usize,
    conditions: &[Value],
) -> (Columns, Vec<Case>) {
    let raw: Vec<(Vec<RawCond>, Vec<RawCond>)> = conditions
        .iter()
        .map(|c| (raw_conditions(c.get("and")), raw_conditions(c.get("or"))))
        .collect();
    // Field name -> whether it holds text
    let mut fields: BTreeMap<String, bool> = BTreeMap::new();
    for cond in raw.iter().flat_map(|(and, or)| and.iter().chain(or)) {
        *fields.entry(cond.field().to_owned()).or_insert(false) |= cond.is_text();
    }
    if fields.is_empty() {
        return (Columns::empty(), Vec::new());
    }
    let names: Vec<String> = fields.keys().cloned().collect();
    let is_text: Vec<bool> = fields.values().copied().collect();

    let mut dicts: Vec<HashMap<String, u32>> = vec![HashMap::new(); names.len()];
    let mut columns: Vec<Column> = is_text
        .iter()
        .map(|&text| {
            if text {
                Column::Str {
                    dict: Vec::new(),
                    offsets: vec![0],
                    ids: Vec::new(),
                }
            } else {
                Column::Num {
                    values: Vec::with_capacity(points),
                    integral: true,
                }
            }
        })
        .collect();

    let reader = BufReader::with_capacity(1 << 20, fs::File::open(payload_path).unwrap());
    let mut lines = reader.lines().take(points);
    let mut rows = 0;
    loop {
        let chunk: Vec<String> = lines.by_ref().take(20_000).map(|l| l.unwrap()).collect();
        if chunk.is_empty() {
            break;
        }
        rows += chunk.len();
        // Per line, per field: the values
        let parsed: Vec<Vec<Value>> = chunk
            .par_iter()
            .map(|line| {
                let mut object: Map<String, Value> = serde_json::from_str(line).unwrap();
                names
                    .iter()
                    .map(|name| object.remove(name).unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        for values in parsed {
            for (f, value) in values.into_iter().enumerate() {
                match &mut columns[f] {
                    Column::Str { dict, offsets, ids } => {
                        let mut push = |text: String| {
                            let next = dict.len() as u32;
                            let id = *dicts[f].entry(text.clone()).or_insert_with(|| {
                                dict.push(text);
                                next
                            });
                            ids.push(id);
                        };
                        match value {
                            Value::String(text) => push(text),
                            Value::Array(items) => {
                                for item in items {
                                    if let Value::String(text) = item {
                                        push(text);
                                    }
                                }
                            }
                            Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => {}
                        }
                        offsets.push(ids.len() as u32);
                    }
                    Column::Num { values, integral } => {
                        let number = value.as_f64().unwrap_or(f64::NAN);
                        if !number.is_nan() && number.fract() != 0.0 {
                            *integral = false;
                        }
                        values.push(number);
                    }
                    Column::Geo { .. } => unreachable!("no geo fields are read from a file"),
                }
            }
        }
    }
    assert_eq!(rows, points, "{} has {rows} lines", payload_path.display());
    // A dictionary lookup by position is linear: keep the map for resolving
    let columns = Columns { names, columns };

    let mut cases: Vec<Case> = Vec::new();
    for (q, (and, or)) in raw.iter().enumerate() {
        if and.is_empty() && or.is_empty() {
            continue;
        }
        let resolve = |cond: &RawCond| -> Pred {
            match (cond, cond.resolve_fast(&columns, &dicts)) {
                (_, Some(pred)) => pred,
                (cond, None) => cond.resolve(&columns),
            }
        };
        let mut parts: Vec<Pred> = and.iter().map(resolve).collect();
        if !or.is_empty() {
            parts.push(Pred::Any(or.iter().map(resolve).collect()));
        }
        let mut labels: Vec<String> = and.iter().map(RawCond::label).collect();
        if !or.is_empty() {
            let any: Vec<String> = or.iter().map(RawCond::label).collect();
            labels.push(format!("({})", any.join(" OR ")));
        }
        let name = labels.join(" AND ");
        let pred = if parts.len() == 1 {
            parts.pop().unwrap()
        } else {
            Pred::All(parts)
        };
        match cases.iter_mut().find(|case| case.name == name) {
            Some(case) => case.queries.push((q, Some(pred))),
            None => cases.push(Case {
                definition: format!("{name}, the value or bounds of each test query"),
                name,
                queries: vec![(q, Some(pred))],
            }),
        }
    }
    (columns, cases)
}

impl RawCond {
    /// [`Self::resolve`] of a text match through the dictionary map.
    fn resolve_fast(&self, columns: &Columns, dicts: &[HashMap<String, u32>]) -> Option<Pred> {
        match self {
            RawCond::Match {
                field,
                value: Value::String(text),
            } => {
                let field = columns.field(field);
                Some(Pred::Str {
                    field,
                    id: dicts[field].get(text).copied(),
                    value: text.clone(),
                })
            }
            RawCond::Match { .. } | RawCond::Range { .. } => None,
        }
    }
}
