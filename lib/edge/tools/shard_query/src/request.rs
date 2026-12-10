//! The prepared read request: built once from the CLI, run on every (re)load, rendered as rows.

use anyhow::{Context, Result, anyhow, bail};
use edge::external::ordered_float::OrderedFloat;
use edge::{
    AcornSearchParams, Bm25Params, CountRequest, DEFAULT_VECTOR_NAME, EdgeShardRead, FacetRequest,
    FacetValue, IdfCorpusParams, IdfParams, JsonPath, LoadProfile, NamedQuery, OrderByInterface,
    PointId, QueryEnum, QueryRequest, Record, ScoredPoint, ScrollRequest, SearchParams,
    SearchRequest, TextQueryBuilder, TextQueryScoring, VectorInternal, WithPayloadInterface,
};

use crate::cli::Command;
use crate::parse::{parse_filter_arg, parse_point_id, parse_sparse_vector, parse_vector};

/// Render a payload + (optional) vector as a single JSON line.
///
/// `VectorStructInternal` is not `Serialize`, so the vector is rendered via
/// `Debug` instead.
fn record_json(
    id: serde_json::Value,
    payload: serde_json::Value,
    vector: Option<impl std::fmt::Debug>,
    extra: serde_json::Value,
) -> serde_json::Value {
    let mut json = serde_json::json!({
        "id": id,
        "payload": payload,
        "vector": vector.map(|v| format!("{v:?}")),
    });
    if let (Some(obj), serde_json::Value::Object(extra)) = (json.as_object_mut(), extra) {
        obj.extend(extra);
    }
    json
}

/// One result row in a comparable form: the point id (as its JSON encoding,
/// used as the diff key) plus the rendered JSON line.
pub type Row = (String, serde_json::Value);

/// A read request parsed once from the CLI args, so every live-reload
/// iteration re-runs exactly the same request.
pub enum PreparedRequest {
    Scroll(ScrollRequest),
    Search(SearchRequest),
    Query(QueryRequest),
    Count(CountRequest),
    Facet(FacetRequest),
}

impl PreparedRequest {
    pub fn build(command: &Command) -> Result<Self> {
        match command {
            Command::Scroll(args) => {
                let filter = args.common.resolve_filter()?;
                match &filter {
                    Some(filter) => {
                        log::info!("scrolling with filter: {}", serde_json::to_string(filter)?)
                    }
                    None => log::info!("scrolling with no filter (all points)"),
                }

                let offset = args.offset.as_deref().map(parse_point_id).transpose()?;
                let order_by = args
                    .order_by
                    .as_deref()
                    .map(|key| {
                        key.parse::<JsonPath>()
                            .map(OrderByInterface::Key)
                            .map_err(|()| anyhow!("invalid --order-by path: {key:?}"))
                    })
                    .transpose()?;

                Ok(Self::Scroll(ScrollRequest {
                    offset,
                    limit: Some(args.common.limit),
                    filter,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: args.common.with_vectors.into(),
                    order_by,
                }))
            }
            Command::Search(args) => {
                let filter = args.common.resolve_filter()?;
                match &filter {
                    Some(filter) => {
                        log::info!("searching with filter: {}", serde_json::to_string(filter)?)
                    }
                    None => log::info!("searching with no filter"),
                }

                // No `--vector` leaves the placeholder empty; it is replaced by a
                // random vector once the shard is open and its config known (see
                // `fill_random_vector`) — the load profile only needs the name.
                let vector = match &args.vector {
                    Some(raw) => {
                        let vector = parse_vector(raw)?;
                        log::info!("query vector has {} dimension(s)", vector.len());
                        vector
                    }
                    None => Vec::new(),
                };

                let query = QueryEnum::Nearest(NamedQuery {
                    query: VectorInternal::Dense(vector),
                    using: args.using.clone(),
                });

                let acorn = acorn_params(args.acorn, args.acorn_max_selectivity)?;
                let params = (args.hnsw_ef.is_some() || args.exact || acorn.is_some()).then(|| {
                    SearchParams {
                        hnsw_ef: args.hnsw_ef,
                        exact: args.exact,
                        quantization: None,
                        indexed_only: false,
                        acorn,
                        idf: None,
                        max_sparse_dims: None,
                    }
                });

                Ok(Self::Search(SearchRequest {
                    query,
                    filter,
                    params,
                    limit: args.common.limit,
                    offset: args.offset,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: Some(args.common.with_vectors.into()),
                    score_threshold: args.score_threshold,
                }))
            }
            Command::SearchSparse(args) => {
                let filter = args.common.resolve_filter()?;
                match &filter {
                    Some(filter) => {
                        log::info!("searching with filter: {}", serde_json::to_string(filter)?)
                    }
                    None => log::info!("searching with no filter"),
                }

                let vector = parse_sparse_vector(&args.vector)?;
                log::info!(
                    "sparse query vector has {} non-zero dimension(s)",
                    vector.indices.len()
                );

                let query = QueryEnum::Nearest(NamedQuery {
                    query: VectorInternal::Sparse(vector),
                    using: args.using.clone(),
                });

                let params = args.exact.then(|| SearchParams {
                    exact: args.exact,
                    ..Default::default()
                });

                Ok(Self::Search(SearchRequest {
                    query,
                    filter,
                    params,
                    limit: args.common.limit,
                    offset: args.offset,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: Some(args.common.with_vectors.into()),
                    score_threshold: args.score_threshold,
                }))
            }
            Command::Text(args) => {
                let filter = args.common.resolve_filter()?;
                match &filter {
                    Some(filter) => {
                        log::info!(
                            "text search with filter: {}",
                            serde_json::to_string(filter)?
                        )
                    }
                    None => log::info!("text search with no filter"),
                }

                let field: JsonPath = args
                    .field
                    .parse()
                    .map_err(|()| anyhow!("invalid --field path: {:?}", args.field))?;
                if args.query.trim().is_empty() {
                    bail!("--query is empty");
                }
                let query = TextQueryBuilder::new(field, args.query.clone())
                    .scoring(TextQueryScoring::Bm25(Bm25Params {
                        k: args.k1,
                        b: args.b,
                    }))
                    .build();

                let params = match &args.idf_corpus {
                    Some(raw) => {
                        let corpus = parse_filter_arg("--idf-corpus", raw)?;
                        log::info!(
                            "gathering BM25 statistics over corpus: {}",
                            serde_json::to_string(&corpus)?
                        );
                        Some(SearchParams {
                            idf: Some(IdfParams::Corpus(IdfCorpusParams { corpus })),
                            ..Default::default()
                        })
                    }
                    None => None,
                };

                Ok(Self::Query(QueryRequest {
                    query: Some(query),
                    filter,
                    params,
                    score_threshold: args.score_threshold,
                    offset: args.offset,
                    with_payload: WithPayloadInterface::Bool(!args.no_payload),
                    with_vector: args.common.with_vectors.into(),
                    ..QueryRequest::new(args.common.limit)
                }))
            }
            Command::Count(args) => {
                let filter = args.filter.resolve_filter()?;
                let exact = !args.approx;
                match &filter {
                    Some(filter) => log::info!(
                        "counting with filter (exact={exact}): {}",
                        serde_json::to_string(filter)?
                    ),
                    None => log::info!("counting all points (exact={exact})"),
                }

                Ok(Self::Count(CountRequest { filter, exact }))
            }
            Command::Facet(args) => {
                let filter = args.filter.resolve_filter()?;
                let key: JsonPath = args
                    .key
                    .parse()
                    .map_err(|()| anyhow!("invalid --key path: {:?}", args.key))?;
                match &filter {
                    Some(filter) => log::info!(
                        "faceting key={key} with filter (exact={}): {}",
                        args.exact,
                        serde_json::to_string(filter)?
                    ),
                    None => log::info!("faceting key={key} with no filter (exact={})", args.exact),
                }

                Ok(Self::Facet(FacetRequest {
                    key,
                    limit: args.limit,
                    filter,
                    exact: args.exact,
                }))
            }
        }
    }

    /// The request's [`LoadProfile`], deciding which segment components the
    /// shard open warms. Derived once, before the open.
    pub fn load_profile(&self) -> LoadProfile {
        match self {
            Self::Scroll(request) => request.load_profile(),
            Self::Search(request) => request.load_profile(),
            Self::Query(request) => request.load_profile(),
            Self::Count(request) => request.load_profile(),
            Self::Facet(request) => request.load_profile(),
        }
    }

    /// A copy of this search request with the dense query vector replaced (bench).
    pub fn search_with_vector(&self, vector: Vec<f32>) -> Option<Self> {
        let Self::Search(request) = self else {
            return None;
        };
        let mut request = request.clone();
        let QueryEnum::Nearest(named) = &mut request.query else {
            return None;
        };
        named.query = VectorInternal::Dense(vector);
        Some(Self::Search(request))
    }

    /// Dimension of the dense query vector, if this is a dense search (bench).
    pub fn dense_dim(&self) -> Option<usize> {
        let Self::Search(request) = self else {
            return None;
        };
        let QueryEnum::Nearest(named) = &request.query else {
            return None;
        };
        let VectorInternal::Dense(vector) = &named.query else {
            return None;
        };
        Some(vector.len())
    }

    /// Replace an omitted `--vector` (the empty placeholder from
    /// [`build`](Self::build)) with a random one, its dimension read from the
    /// now-open shard's config. No-op for scroll/text/count/facet and explicit vectors.
    pub fn fill_random_vector<S: EdgeShardRead>(&mut self, shard: &S) -> Result<()> {
        let Self::Search(request) = self else {
            return Ok(());
        };
        let QueryEnum::Nearest(named) = &mut request.query else {
            return Ok(());
        };
        let VectorInternal::Dense(vector) = &mut named.query else {
            return Ok(());
        };
        if !vector.is_empty() {
            return Ok(());
        }

        let config = shard.config_snapshot();
        let name = named.using.as_deref().unwrap_or(DEFAULT_VECTOR_NAME);
        let dim = config
            .vectors
            .get(name)
            .with_context(|| format!("vector {name:?} is not present in the shard config"))?
            .size;

        use rand::RngExt as _;
        let mut rng = rand::rng();
        *vector = (0..dim).map(|_| rng.random::<f32>()).collect();
        log::info!("searching with a random {dim}-dimensional vector");
        Ok(())
    }

    /// Run the request against the shard's current state. Returns the result
    /// rows and, for scroll, the next-page offset of this run.
    pub fn run<S: EdgeShardRead>(&self, shard: &S) -> Result<(Vec<Row>, Option<PointId>)> {
        match self {
            Self::Scroll(request) => {
                let (records, next_offset) = shard
                    .scroll(request.clone())
                    .context("scroll request failed")?;
                let rows = records.iter().map(record_row).collect::<Result<_>>()?;
                Ok((rows, next_offset))
            }
            Self::Search(request) => {
                let points = shard
                    .search(request.clone())
                    .context("search request failed")?;
                let rows = points.iter().map(scored_point_row).collect::<Result<_>>()?;
                Ok((rows, None))
            }
            Self::Query(request) => {
                let points = shard
                    .query(request.clone())
                    .context("query request failed")?;
                let rows = points.iter().map(scored_point_row).collect::<Result<_>>()?;
                Ok((rows, None))
            }
            Self::Count(request) => {
                let count = shard
                    .count(request.clone())
                    .context("count request failed")?;
                let json = serde_json::json!({ "count": count });
                Ok((vec![("count".to_string(), json)], None))
            }
            Self::Facet(request) => {
                let response = shard
                    .facet(request.clone())
                    .context("facet request failed")?;
                let rows = response
                    .hits
                    .iter()
                    .map(|hit| {
                        let value = facet_value_json(&hit.value);
                        let json = serde_json::json!({
                            "value": value,
                            "count": hit.count,
                        });
                        // Diff key: the facet value's JSON encoding.
                        Ok((serde_json::to_string(&json["value"])?, json))
                    })
                    .collect::<Result<_>>()?;
                Ok((rows, None))
            }
        }
    }

    /// Print a full result set (the first answer; later runs print diffs).
    pub fn print_full(&self, rows: &[Row], next_offset: Option<&PointId>) -> Result<()> {
        match self {
            Self::Scroll(_) => println!("scroll returned {} record(s)", rows.len()),
            Self::Search(_) => println!("search returned {} result(s)", rows.len()),
            Self::Query(_) => println!("query returned {} result(s)", rows.len()),
            Self::Count(_) => println!("count returned"),
            Self::Facet(_) => println!("facet returned {} hit(s)", rows.len()),
        }
        for (_, row) in rows {
            println!("{}", serde_json::to_string(row)?);
        }
        if let Self::Scroll(_) = self {
            match next_offset {
                Some(offset) => println!("next_page_offset: {}", serde_json::to_string(offset)?),
                None => println!("next_page_offset: <none>"),
            }
        }
        Ok(())
    }
}

fn record_row(record: &Record) -> Result<Row> {
    let json = record_json(
        serde_json::to_value(record.id)?,
        serde_json::to_value(&record.payload)?,
        record.vector.as_ref(),
        serde_json::Value::Null,
    );
    Ok((serde_json::to_string(&record.id)?, json))
}

fn scored_point_row(point: &ScoredPoint) -> Result<Row> {
    let json = record_json(
        serde_json::to_value(point.id)?,
        serde_json::to_value(&point.payload)?,
        point.vector.as_ref(),
        serde_json::json!({ "score": point.score, "version": point.version }),
    );
    Ok((serde_json::to_string(&point.id)?, json))
}

fn facet_value_json(value: &FacetValue) -> serde_json::Value {
    match value {
        FacetValue::Keyword(s) => serde_json::Value::String(s.clone()),
        FacetValue::Int(i) => serde_json::json!(i),
        FacetValue::Bool(b) => serde_json::Value::Bool(*b),
        FacetValue::Uuid(u) => {
            serde_json::Value::String(edge::external::uuid::Uuid::from_u128(*u).to_string())
        }
    }
}

fn acorn_params(enable: bool, max_selectivity: Option<f64>) -> Result<Option<AcornSearchParams>> {
    if !enable {
        return Ok(None);
    }
    let max_selectivity = match max_selectivity {
        Some(value) if !(0.0..=1.0).contains(&value) => {
            bail!("--acorn-max-selectivity must be within 0.0..=1.0 (got {value})")
        }
        Some(value) => Some(OrderedFloat(value)),
        None => None,
    };
    Ok(Some(AcornSearchParams {
        enable: true,
        max_selectivity,
    }))
}
