use std::collections::HashMap;

use segment::index::field_index::full_text_index::bm25_embedder::{
    Bm25Embedder, Bm25EmbedderConfig, UnknownLanguage,
};
use serde::Deserialize;
use serde::de::IntoDeserializer;
use serde_json::Value;
use shard::operations::point_ops::VectorPersisted;

use crate::error::InferenceError;
use crate::input::{InferenceDataType, InferenceInput, InferenceType};

enum LocalModelName {
    Bm25,
}

impl LocalModelName {
    fn from_str(model_name: &str) -> Option<Self> {
        match model_name.to_lowercase().as_str() {
            "qdrant/bm25" => Some(LocalModelName::Bm25),
            "bm25" => Some(LocalModelName::Bm25),
            _ => None,
        }
    }
}

/// Returns `true` if the provided `model_name` targets a local model. Local models
/// are run in-process and are not forwarded to the inference service.
pub fn is_local_model(model_name: &str) -> bool {
    LocalModelName::from_str(model_name).is_some()
}

/// Parses an input's options into a BM25 config. The options are shaped as the public
/// `Bm25Config` of the REST/gRPC API.
pub fn parse_bm25_config(
    options: Option<HashMap<String, Value>>,
) -> Result<Bm25EmbedderConfig, InferenceError> {
    let options = options.unwrap_or_default();
    Bm25EmbedderConfig::deserialize(options.into_deserializer())
        .map_err(|err| InferenceError::InvalidInput(format!("Invalid BM25 config: {err:#?}")))
}

fn bm25_embedder(
    options: Option<HashMap<String, Value>>,
    unknown_bm25_language: UnknownLanguage,
) -> Result<Bm25Embedder, InferenceError> {
    let bm25_config = parse_bm25_config(options)?;
    Bm25Embedder::new(bm25_config, unknown_bm25_language)
        .map_err(|err| InferenceError::InvalidInput(err.to_string()))
}

/// Distinct BM25 configs whose embedder is kept during one call; inputs with a later config
/// build their own embedder. 32 covers a per-document `language` over all 30 supported
/// languages. The cache is searched linearly (~25-50 ns per entry), and a full scan of 32 stays
/// below the cheapest embedder build (~2.5 µs). The cap also bounds memory: an all-languages
/// stopword set is ~0.5 MB per embedder, so a request holds at most ~15 MB.
pub(crate) const MAX_CACHED_BM25_EMBEDDERS: usize = 32;

/// Run inference with only local models. CPU-bound: call it off the async workers.
///
/// # Panics
/// Panics if one inference input did not target a local model.
pub(crate) fn infer_local(
    inference_inputs: Vec<InferenceInput>,
    inference_type: InferenceType,
    unknown_bm25_language: UnknownLanguage,
) -> Result<Vec<VectorPersisted>, InferenceError> {
    let mut out = Vec::with_capacity(inference_inputs.len());
    // The inputs of a request mostly share their options, and building an embedder
    // costs more than embedding a short text.
    let mut bm25_embedders: Vec<(Option<HashMap<String, Value>>, Bm25Embedder)> = Vec::new();

    for input in inference_inputs {
        let InferenceInput {
            data,
            data_type,
            model,
            options,
        } = input;

        let Some(model_name) = LocalModelName::from_str(&model) else {
            unreachable!(
                "Non local model has been passed to infer_local(). This can happen if a newly added model wasn't added to infer_local()"
            )
        };

        // Validate it is text
        match data_type {
            InferenceDataType::Text => {}
            InferenceDataType::Image | InferenceDataType::Object => {
                return Err(InferenceError::InvalidInput(format!(
                    "Only text input is supported for {model}."
                )));
            }
        };

        let input_str = data.as_str().ok_or_else(|| {
            InferenceError::InvalidInput(format!("Only text input is supported for {model}."))
        })?;

        let embedding = match model_name {
            LocalModelName::Bm25 => {
                let uncached;
                let bm25 = match bm25_embedders
                    .iter()
                    .position(|(cached, _)| *cached == options)
                {
                    Some(index) => &bm25_embedders[index].1,
                    None if bm25_embedders.len() < MAX_CACHED_BM25_EMBEDDERS => {
                        let bm25 = bm25_embedder(options.clone(), unknown_bm25_language)?;
                        bm25_embedders.push((options, bm25));
                        &bm25_embedders[bm25_embedders.len() - 1].1
                    }
                    None => {
                        uncached = bm25_embedder(options, unknown_bm25_language)?;
                        &uncached
                    }
                };

                match inference_type {
                    InferenceType::Update => bm25.embed_document(input_str),
                    InferenceType::Search => bm25.embed_query(input_str),
                }
            }
        };

        out.push(VectorPersisted::Sparse(embedding));
    }

    Ok(out)
}
