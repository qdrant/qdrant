#![allow(deprecated)]
use std::collections::HashSet;

use anyhow::{Context, Result, anyhow, bail};
use edge::{
    CreateIndex, Distance, EdgeConfig, EdgeConfigBuilder, EdgeOptimizersConfig, EdgeShard,
    EdgeSparseVectorParams, EdgeVectorParams, FieldIndexOperations, JsonPath, PayloadFieldSchema,
    PayloadSchemaParams, PayloadSchemaType, TextIndexParamsBuilder, TextScoringParams,
    TextScoringType, UpdateOperation,
};

use crate::args::CreateArgs;

/// Default name for a single, unnamed `--dense` vector.
const DEFAULT_DENSE_NAME: &str = "dense";
/// Default name for a single, unnamed `--sparse` vector.
const DEFAULT_SPARSE_NAME: &str = "sparse";

pub fn run(args: CreateArgs) -> Result<()> {
    let payload_index = parse_payload_index_specs(&args.payload_index)?;
    let config = match &args.config {
        Some(raw) => config_from_json(raw)?,
        None => config_from_flags(&args)?,
    };
    let mut dense = config.vectors.keys().cloned().collect::<Vec<_>>();
    let mut sparse = config.sparse_vectors.keys().cloned().collect::<Vec<_>>();
    dense.sort();
    sparse.sort();

    fs_err::create_dir_all(&args.path)
        .with_context(|| format!("failed to create directory {}", args.path.display()))?;
    let shard = EdgeShard::new(&args.path, config).with_context(|| {
        format!(
            "failed to create edge collection at {}",
            args.path.display()
        )
    })?;
    log::info!(
        "created edge collection at {}: dense vector(s) {dense:?}, sparse vector(s) {sparse:?}",
        args.path.display(),
    );

    for (name, field_schema) in payload_index {
        let field_name: JsonPath = name
            .parse()
            .map_err(|()| anyhow!("invalid payload field name: {name:?}"))?;
        shard
            .update(UpdateOperation::FieldIndexOperation(
                FieldIndexOperations::CreateIndex(CreateIndex {
                    field_name,
                    field_schema: Some(field_schema.clone()),
                }),
            ))
            .with_context(|| format!("failed to create payload index on {name:?}"))?;
        log::info!("created payload index: {name} ({field_schema:?})");
    }

    shard
        .flush()
        .context("failed to flush the new collection")?;
    log::info!("collection ready at {}", args.path.display());
    Ok(())
}

fn config_from_flags(args: &CreateArgs) -> Result<EdgeConfig> {
    let dense = parse_dense_specs(&args.dense)?;
    let sparse = parse_sparse_specs(&args.sparse);
    check_no_duplicate_names(&dense, &sparse)?;
    if dense.is_empty() && sparse.is_empty() {
        bail!("collection needs at least one vector: pass --dense <SIZE> and/or --sparse");
    }

    let distance: Distance = args.distance.into();
    let mut builder = EdgeConfigBuilder::new().on_disk_payload(args.on_disk_payload);
    for (name, size) in &dense {
        builder = builder.vector(
            name.clone(),
            EdgeVectorParams {
                size: *size,
                distance,
                on_disk: None,
                memory: None,
                multivector_config: None,
                datatype: None,
                quantization_config: None,
                hnsw_config: None,
            },
        );
    }
    for name in &sparse {
        builder = builder.sparse_vector(name.clone(), EdgeSparseVectorParams::default());
    }
    if let Some(preset) = args.quantization {
        builder = builder.quantization_config(preset.to_config());
    }
    if let Some(indexing_threshold) = args.indexing_threshold_kb {
        builder = builder.optimizers(EdgeOptimizersConfig {
            indexing_threshold: Some(indexing_threshold),
            ..Default::default()
        });
    }
    Ok(builder.build())
}

/// Parse `--config`: inline JSON, or `@PATH` to read it from a file.
fn config_from_json(raw: &str) -> Result<EdgeConfig> {
    let json = match raw.strip_prefix('@') {
        Some(path) => fs_err::read_to_string(path)?,
        None => raw.to_string(),
    };
    let config: EdgeConfig =
        serde_json::from_str(&json).context("--config is not a valid EdgeConfig")?;
    if config.vectors.is_empty() && config.sparse_vectors.is_empty() {
        bail!("--config needs at least one dense or sparse vector");
    }
    Ok(config)
}

/// Parse `--dense` specs. A single bare `SIZE` names the vector
/// [`DEFAULT_DENSE_NAME`]; with more than one `--dense`, every one must be
/// `NAME:SIZE`.
fn parse_dense_specs(specs: &[String]) -> Result<Vec<(String, usize)>> {
    if let [spec] = specs
        && !spec.contains(':')
    {
        let size: usize = spec
            .trim()
            .parse()
            .with_context(|| format!("invalid --dense size: {spec:?}"))?;
        check_dense_size(size, spec)?;
        return Ok(vec![(DEFAULT_DENSE_NAME.to_string(), size)]);
    }

    specs
        .iter()
        .map(|spec| {
            let (name, size) = spec.split_once(':').ok_or_else(|| {
                anyhow!(
                    "multiple dense vectors require explicit names: use `--dense NAME:SIZE` \
                     (got {spec:?})"
                )
            })?;
            let size: usize = size
                .trim()
                .parse()
                .with_context(|| format!("invalid dense vector size in {spec:?}"))?;
            check_dense_size(size, spec)?;
            Ok((name.trim().to_string(), size))
        })
        .collect()
}

fn check_dense_size(size: usize, spec: &str) -> Result<()> {
    if size == 0 {
        bail!("dense vector size must be greater than zero (got {spec:?})");
    }
    Ok(())
}

/// Parse `--sparse` specs: `default_missing_value = ""` turns a bare
/// `--sparse` into [`DEFAULT_SPARSE_NAME`]; `--sparse=NAME` names it.
fn parse_sparse_specs(specs: &[String]) -> Vec<String> {
    specs
        .iter()
        .map(|name| {
            if name.is_empty() {
                DEFAULT_SPARSE_NAME.to_string()
            } else {
                name.trim().to_string()
            }
        })
        .collect()
}

fn check_no_duplicate_names(dense: &[(String, usize)], sparse: &[String]) -> Result<()> {
    let mut seen = HashSet::new();
    for (name, _) in dense {
        if !seen.insert(name.as_str()) {
            bail!("duplicate vector name: {name:?}");
        }
    }
    for name in sparse {
        if !seen.insert(name.as_str()) {
            bail!("duplicate vector name: {name:?}");
        }
    }
    Ok(())
}

/// Parse `--payload-index` specs (`NAME:TYPE`), restricted to the types this
/// tool knows how to generate random values for. `bm25` is a text index that
/// scores with BM25.
fn parse_payload_index_specs(specs: &[String]) -> Result<Vec<(String, PayloadFieldSchema)>> {
    specs
        .iter()
        .map(|spec| {
            let (name, kind) = spec.split_once(':').ok_or_else(|| {
                anyhow!("--payload-index entries must be `NAME:TYPE` (got {spec:?})")
            })?;
            let field_type = |schema_type| PayloadFieldSchema::FieldType(schema_type);
            let field_schema = match kind.trim().to_ascii_lowercase().as_str() {
                "keyword" => field_type(PayloadSchemaType::Keyword),
                "integer" => field_type(PayloadSchemaType::Integer),
                "float" => field_type(PayloadSchemaType::Float),
                "text" => field_type(PayloadSchemaType::Text),
                "bm25" => PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(
                    TextIndexParamsBuilder::new()
                        .scoring(TextScoringParams {
                            r#type: TextScoringType::Bm25,
                        })
                        .build(),
                )),
                "geo" => field_type(PayloadSchemaType::Geo),
                other => bail!(
                    "unsupported payload index type {other:?} in {spec:?}; expected one of: \
                     keyword, integer, float, text, bm25, geo"
                ),
            };
            Ok((name.trim().to_string(), field_schema))
        })
        .collect()
}
