use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use common::types::ScoreType;
use common::validation::validate_multi_vector;
use ordered_float::NotNan;
use schemars::JsonSchema;
use segment::common::utils::MaybeOneOrMany;
use segment::data_types::index::{StemmingAlgorithm, StopwordsInterface, TokenizerType};
use segment::data_types::order_by::OrderByInterface;
use segment::data_types::vectors::{DenseVector, MultiDenseVector};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::json_path::JsonPath;
use segment::types::{
    Condition, Filter, GeoPoint, IntPayloadType, Payload, PointIdType, SearchParams, ShardKey,
    VectorNameBuf, WithPayloadInterface, WithVector,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use sparse::common::sparse_vector::SparseVector;
use validator::{Validate, ValidationError, ValidationErrors};

use crate::rest::validate::validate_relevance_feedback_input;

/// Reject zero-length dense vectors at the API boundary.
///
/// Without this check, `wait=false` upserts silently enqueue empty vectors that
/// later get discarded by the segment dimension check, and can also reach code
/// that asserts on non-zero length and panics (see qdrant/qdrant#9045, #7967).
pub(crate) fn validate_non_empty_dense(vector: &[f32]) -> Result<(), ValidationErrors> {
    if vector.is_empty() {
        let mut err = ValidationError::new("empty_vector");
        err.message = Some(Cow::Borrowed("dense vector must not be empty"));
        let mut errors = ValidationErrors::new();
        errors.add("vector", err);
        return Err(errors);
    }
    Ok(())
}

/// Reject NaN and infinite values in a vector given for storage.
///
/// Every score with such a vector is meaningless. Over REST, a number too large for an f32, such
/// as `1e39`, is parsed as an infinity.
pub(crate) fn validate_finite_vector<'a>(
    values: impl IntoIterator<Item = &'a f32>,
) -> Result<(), ValidationErrors> {
    if values.into_iter().all(|value| value.is_finite()) {
        return Ok(());
    }
    let mut err = ValidationError::new("non_finite_vector");
    err.message = Some(Cow::Borrowed(
        "vector values must be finite numbers within the f32 range",
    ));
    let mut errors = ValidationErrors::new();
    errors.add("vector", err);
    Err(errors)
}

/// Vector Data
/// Vectors can be described directly with values
/// Or specified with source "objects" for inference
///
/// `Deserialize` is implemented manually (see `vector_from_json_value`): it accepts
/// exactly what `#[serde(untagged)]` accepted, but reports the closest-matching
/// variant's failure instead of the generic untagged fallthrough message.
#[derive(Clone, Debug, PartialEq, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum Vector {
    Dense(DenseVector),
    Sparse(SparseVector),
    MultiDense(MultiDenseVector),
    Document(Document),
    Image(Image),
    Object(InferenceObject),
}

/// Vector Data stored in Point
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum VectorOutput {
    Dense(DenseVector),
    Sparse(SparseVector),
    MultiDense(MultiDenseVector),
}

impl Validate for Vector {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            Vector::Dense(v) => {
                validate_non_empty_dense(v)?;
                validate_finite_vector(v)
            }
            Vector::Sparse(v) => {
                v.validate()?;
                validate_finite_vector(&v.values)
            }
            Vector::MultiDense(m) => {
                validate_multi_vector(m)?;
                validate_finite_vector(m.iter().flatten())
            }
            Vector::Document(_) => Ok(()),
            Vector::Image(_) => Ok(()),
            Vector::Object(_) => Ok(()),
        }
    }
}

fn vector_example() -> DenseVector {
    vec![0.875, 0.140625, 0.8976]
}

fn multi_dense_vector_example() -> MultiDenseVector {
    vec![
        vec![0.875, 0.140625, 0.1102],
        vec![0.758, 0.28126, 0.96871],
        vec![0.621, 0.421878, 0.9375],
    ]
}

fn named_vector_example() -> HashMap<VectorNameBuf, Vector> {
    let mut map = HashMap::new();
    map.insert(
        "image-embeddings".into(),
        Vector::Dense(vec![0.873, 0.140625, 0.8976]),
    );
    map
}

/// Full vector data per point separator with single and multiple vector modes
///
/// `Deserialize` is implemented manually (see `vector_struct_from_json_value`):
/// it accepts exactly what `#[serde(untagged)]` accepted, but reports the
/// closest-matching variant's failure instead of the generic untagged
/// fallthrough message (qdrant/qdrant#10555).
#[derive(Clone, Debug, PartialEq, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum VectorStruct {
    #[schemars(example = "vector_example")]
    Single(DenseVector),
    #[schemars(example = "multi_dense_vector_example")]
    MultiDense(MultiDenseVector),
    #[schemars(example = "named_vector_example")]
    Named(HashMap<VectorNameBuf, Vector>),
    Document(Document),
    Image(Image),
    Object(InferenceObject),
}

/// Vector data stored in Point
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum VectorStructOutput {
    #[schemars(example = "vector_example")]
    Single(DenseVector),
    #[schemars(example = "multi_dense_vector_example")]
    MultiDense(MultiDenseVector),
    #[schemars(example = "named_vector_example")]
    Named(HashMap<VectorNameBuf, VectorOutput>),
}

impl VectorStruct {
    /// Check if this vector struct is empty.
    pub fn is_empty(&self) -> bool {
        match self {
            VectorStruct::Single(vector) => vector.is_empty(),
            VectorStruct::MultiDense(vector) => vector.is_empty(),
            VectorStruct::Named(vectors) => vectors.values().all(|v| match v {
                Vector::Dense(vector) => vector.is_empty(),
                Vector::Sparse(vector) => vector.indices.is_empty(),
                Vector::MultiDense(vector) => vector.is_empty(),
                Vector::Document(_) => false,
                Vector::Image(_) => false,
                Vector::Object(_) => false,
            }),
            VectorStruct::Document(_) => false,
            VectorStruct::Image(_) => false,
            VectorStruct::Object(_) => false,
        }
    }
}

impl Validate for VectorStruct {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            VectorStruct::Single(v) => {
                validate_non_empty_dense(v)?;
                validate_finite_vector(v)
            }
            VectorStruct::MultiDense(v) => {
                validate_multi_vector(v)?;
                validate_finite_vector(v.iter().flatten())
            }
            VectorStruct::Named(v) => common::validation::validate_iter(v.values()),
            VectorStruct::Document(_) => Ok(()),
            VectorStruct::Image(_) => Ok(()),
            VectorStruct::Object(_) => Ok(()),
        }
    }
}

impl<'de> Deserialize<'de> for Vector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = JsonValue::deserialize(deserializer)?;
        vector_from_json_value(&value).map_err(serde::de::Error::custom)
    }
}

impl<'de> Deserialize<'de> for VectorStruct {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = JsonValue::deserialize(deserializer)?;
        vector_struct_from_json_value(&value).map_err(serde::de::Error::custom)
    }
}

/// Render a `serde_json::Error` for embedding into a larger message.
///
/// Errors produced while deserializing from a buffered `serde_json::Value`
/// carry a meaningless `at line 1 column 0` position suffix; drop it so the
/// message stays focused on the actual problem.
fn compact_serde_error(err: serde_json::Error) -> String {
    let message = err.to_string();
    message
        .strip_suffix(" at line 1 column 0")
        .map(str::to_owned)
        .unwrap_or(message)
}

/// Try `DenseVector` then `MultiDenseVector` (in untagged declaration order)
/// against a JSON array, reporting the closest-matching variant's failure.
///
/// An array of arrays is closest to a multi-dense vector, anything else to a
/// dense vector.
fn dense_vectors_from_json_array<T>(
    value: &JsonValue,
    wrap_dense: impl FnOnce(DenseVector) -> T,
    wrap_multi_dense: impl FnOnce(MultiDenseVector) -> T,
) -> Result<T, String> {
    let dense = DenseVector::deserialize(value).map(wrap_dense);
    let multi_dense = MultiDenseVector::deserialize(value).map(wrap_multi_dense);
    match (dense, multi_dense) {
        (Ok(vector), _) => Ok(vector),
        (Err(_), Ok(vector)) => Ok(vector),
        (Err(dense_err), Err(multi_dense_err)) => {
            let nested = value
                .as_array()
                .and_then(|array| array.first())
                .is_some_and(JsonValue::is_array);
            Err(if nested {
                let err = compact_serde_error(multi_dense_err);
                format!("invalid multi-dense vector: {err}")
            } else {
                let err = compact_serde_error(dense_err);
                format!("invalid dense vector: {err}")
            })
        }
    }
}

/// Deserialize a [`Vector`] from a buffered JSON value.
///
/// Accepts exactly the same inputs as the previous `#[serde(untagged)]` derive
/// (variants are tried in declaration order, the first success wins), but when
/// every variant fails it reports the failure of the closest-matching variant
/// instead of serde's generic "did not match any variant of untagged enum"
/// fallthrough, so the 400 response names the offending field.
fn vector_from_json_value(value: &JsonValue) -> Result<Vector, String> {
    if value.is_array() {
        return dense_vectors_from_json_array(value, Vector::Dense, Vector::MultiDense);
    }
    if let Some(map) = value.as_object() {
        return vector_from_json_map(value, map);
    }
    Err(format!(
        "invalid vector: expected an array of numbers, an array of arrays of numbers, or an object \
         with one of the shapes {{\"indices\": [...], \"values\": [...]}} (sparse), \
         {{\"text\": ..., \"model\": ...}} (document), {{\"image\": ..., \"model\": ...}} (image), \
         {{\"object\": ..., \"model\": ...}} (inference object); got {value}"
    ))
}

fn vector_from_json_map(
    value: &JsonValue,
    map: &serde_json::Map<String, JsonValue>,
) -> Result<Vector, String> {
    // Variants are tried in untagged declaration order; the first success wins.
    // `Dense`/`MultiDense` cannot match a JSON object, so they are skipped here.
    // Candidates are attempted sequentially: a successful variant returns
    // immediately instead of also paying for the failed deserializations of
    // the remaining ones.
    let sparse_err = match sparse_vector_from_json_map(map) {
        Ok(vector) => return Ok(Vector::Sparse(vector)),
        Err(err) => err,
    };
    let document_err = match Document::deserialize(value) {
        Ok(document) => return Ok(Vector::Document(document)),
        Err(err) => compact_serde_error(err),
    };
    let image_err = match Image::deserialize(value) {
        Ok(image) => return Ok(Vector::Image(image)),
        Err(err) => compact_serde_error(err),
    };
    let object_err = match InferenceObject::deserialize(value) {
        Ok(object) => return Ok(Vector::Object(object)),
        Err(err) => compact_serde_error(err),
    };
    Err(pick_vector_map_error(
        map,
        sparse_err,
        &document_err,
        &image_err,
        &object_err,
    ))
}

/// Deserialize a [`SparseVector`] from a JSON object, naming the offending
/// field on failure.
///
/// Unknown fields are ignored, exactly like the derived implementation.
fn sparse_vector_from_json_map(
    map: &serde_json::Map<String, JsonValue>,
) -> Result<SparseVector, String> {
    let indices = map
        .get("indices")
        .ok_or_else(|| "missing field `indices`".to_string())
        .and_then(|value| {
            Vec::<u32>::deserialize(value).map_err(|err| {
                let err = compact_serde_error(err);
                format!("invalid value for field `indices`: {err}")
            })
        })?;
    let values = map
        .get("values")
        .ok_or_else(|| "missing field `values`".to_string())
        .and_then(|value| {
            Vec::<f32>::deserialize(value).map_err(|err| {
                let err = compact_serde_error(err);
                format!("invalid value for field `values`: {err}")
            })
        })?;
    Ok(SparseVector { indices, values })
}

/// Pick the most informative failure among the object-shaped [`Vector`] variants.
///
/// The variant whose discriminating fields are present in the input is the one
/// the client most likely meant, so its failure is reported.
fn pick_vector_map_error(
    map: &serde_json::Map<String, JsonValue>,
    sparse_err: String,
    document_err: &str,
    image_err: &str,
    object_err: &str,
) -> String {
    if map.contains_key("indices") || map.contains_key("values") {
        format!("invalid sparse vector: {sparse_err}")
    } else if map.contains_key("text") {
        format!("invalid document: {document_err}")
    } else if map.contains_key("image") {
        format!("invalid image: {image_err}")
    } else if map.contains_key("object") {
        format!("invalid inference object: {object_err}")
    } else {
        let keys = map
            .keys()
            .map(|key| format!("{key:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "invalid vector: expected a sparse vector ({{\"indices\": [...], \"values\": [...]}}), \
             a document ({{\"text\": ..., \"model\": ...}}), an image \
             ({{\"image\": ..., \"model\": ...}}) or an inference object \
             ({{\"object\": ..., \"model\": ...}}); got an object with keys [{keys}]"
        )
    }
}

/// Deserialize a [`VectorStruct`] from a buffered JSON value.
///
/// Same contract as [`vector_from_json_value`]: identical accept/reject
/// behavior to the previous `#[serde(untagged)]` derive, but the reported
/// failure names the closest-matching variant and, for named vectors, the
/// offending vector name and field.
fn vector_struct_from_json_value(value: &JsonValue) -> Result<VectorStruct, String> {
    if value.is_array() {
        return dense_vectors_from_json_array(
            value,
            VectorStruct::Single,
            VectorStruct::MultiDense,
        );
    }
    if let Some(map) = value.as_object() {
        return vector_struct_from_json_map(value, map);
    }
    Err(format!(
        "invalid vector: expected a dense vector ([...]), a multi-dense vector ([[...], ...]), \
         named vectors ({{\"name\": ...}}), a document, an image or an inference object; \
         got {value}"
    ))
}

fn vector_struct_from_json_map(
    value: &JsonValue,
    map: &serde_json::Map<String, JsonValue>,
) -> Result<VectorStruct, String> {
    // `Named` is tried before `Document`/`Image`/`Object`, matching untagged
    // declaration order: `{"text": [...]}` is a named vector called "text".
    // Candidates are attempted sequentially: a successful variant returns
    // immediately instead of also paying for the failed deserializations of
    // the remaining ones.
    let named_err = match named_vectors_from_json_map(map) {
        Ok(named) => return Ok(VectorStruct::Named(named)),
        Err(err) => err,
    };
    let document_err = match Document::deserialize(value) {
        Ok(document) => return Ok(VectorStruct::Document(document)),
        Err(err) => compact_serde_error(err),
    };
    let image_err = match Image::deserialize(value) {
        Ok(image) => return Ok(VectorStruct::Image(image)),
        Err(err) => compact_serde_error(err),
    };
    let object_err = match InferenceObject::deserialize(value) {
        Ok(object) => return Ok(VectorStruct::Object(object)),
        Err(err) => compact_serde_error(err),
    };
    Err(pick_vector_struct_map_error(
        map,
        &named_err,
        &document_err,
        &image_err,
        &object_err,
    ))
}

/// Deserialize the `Named` variant: every value of the map must be a [`Vector`].
///
/// The first failing entry (in document order) is reported with its vector name.
fn named_vectors_from_json_map(
    map: &serde_json::Map<String, JsonValue>,
) -> Result<HashMap<VectorNameBuf, Vector>, String> {
    let mut vectors = HashMap::with_capacity(map.len());
    for (name, value) in map {
        match vector_from_json_value(value) {
            Ok(vector) => {
                vectors.insert(name.clone(), vector);
            }
            Err(err) => return Err(format!("invalid vector {name:?}: {err}")),
        }
    }
    Ok(vectors)
}

/// Pick the most informative failure among the object-shaped [`VectorStruct`]
/// variants, using the same discriminating-field heuristic as
/// [`pick_vector_map_error`].
fn pick_vector_struct_map_error(
    map: &serde_json::Map<String, JsonValue>,
    named_err: &str,
    document_err: &str,
    image_err: &str,
    object_err: &str,
) -> String {
    if map.contains_key("text") {
        format!("invalid document: {document_err}")
    } else if map.contains_key("image") {
        format!("invalid image: {image_err}")
    } else if map.contains_key("object") {
        format!("invalid inference object: {object_err}")
    } else {
        named_err.to_owned()
    }
}

#[derive(Clone, Default, Debug, Eq, PartialEq, Deserialize, Serialize, JsonSchema)]
pub struct Options {
    /// Parameters for the model
    /// Values of the parameters are model-specific
    pub options: Option<HashMap<String, JsonValue>>,
}

impl Hash for Options {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Order of keys in the map should not affect the hash
        if let Some(options) = &self.options {
            let mut keys: Vec<_> = options.keys().collect();
            keys.sort();
            for key in keys {
                key.hash(state);
                options.get(key).unwrap().hash(state);
            }
        }
    }
}

/// Configuration of the local bm25 models.
#[derive(Debug, Deserialize, Serialize, Clone, JsonSchema, PartialEq, Eq)]
pub struct Bm25Config {
    /// Controls term frequency saturation. Higher values mean term frequency has more impact.
    /// Default is 1.2
    #[serde(default = "default_k")]
    pub k: NotNan<f64>,
    #[serde(default = "default_b")]
    /// Controls document length normalization. Ranges from 0 (no normalization) to 1 (full normalization).
    /// Higher values mean longer documents have less impact.
    /// Default is 0.75.
    pub b: NotNan<f64>,
    #[serde(default = "default_avg_len")]
    /// Expected average document length in the collection. Default is 256.
    pub avg_len: NotNan<f64>,
    /// Tokenizer type to use for text preprocessing.
    #[serde(default)]
    pub tokenizer: TokenizerType,
    #[serde(default, flatten)]
    pub text_preprocessing_config: TextPreprocessingConfig,
}

impl Default for Bm25Config {
    fn default() -> Self {
        Self {
            k: default_k(),
            b: default_b(),
            avg_len: default_avg_len(),
            tokenizer: TokenizerType::default(),
            text_preprocessing_config: TextPreprocessingConfig::default(),
        }
    }
}

const fn default_k() -> NotNan<f64> {
    unsafe { NotNan::new_unchecked(1.2) }
}

const fn default_b() -> NotNan<f64> {
    unsafe { NotNan::new_unchecked(0.75) }
}

const fn default_avg_len() -> NotNan<f64> {
    unsafe { NotNan::new_unchecked(256.0) }
}

/// Bm25 tokenizer configurations.
#[derive(Debug, Deserialize, Serialize, Clone, Default, JsonSchema, PartialEq, Eq)]
pub struct TextPreprocessingConfig {
    /// Defines which language to use for text preprocessing.
    /// This parameter is used to construct default stopwords filter and stemmer.
    /// To disable language-specific processing, set `stemmer` to `{"type": "none"}`
    /// and configure an empty stopword set. The legacy `"language": "none"` hack is
    /// deprecated and may be rejected in a future release.
    /// If not specified, English is assumed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    /// Lowercase the text before tokenization.
    /// Default is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lowercase: Option<bool>,
    /// If true, normalize tokens by folding accented characters to ASCII (e.g., "ação" -> "acao").
    /// Default is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ascii_folding: Option<bool>,
    /// Configuration of the stopwords filter. Supports list of pre-defined languages and custom stopwords.
    /// Default: initialized for specified `language` or English if not specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopwords: Option<StopwordsInterface>,
    /// Configuration of the stemmer. Processes tokens to their root form.
    /// Default: initialized Snowball stemmer for specified `language` or English if not specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stemmer: Option<StemmingAlgorithm>,
    /// Minimum token length to keep. If token is shorter than this, it will be discarded.
    /// Default is `None`, which means no minimum length.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_token_len: Option<usize>,
    /// Maximum token length to keep. If token is longer than this, it will be discarded.
    /// Default is `None`, which means no maximum length.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_token_len: Option<usize>,
}

impl Bm25Config {
    pub fn to_options(&self) -> HashMap<String, JsonValue> {
        debug_assert!(
            false,
            "this code should never be called, it is only for schema generation",
        );

        let value = serde_json::to_value(self)
            .expect("conversion of internal structure to JSON should never fail");

        match value {
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Number(_)
            | JsonValue::String(_)
            | JsonValue::Array(_) => HashMap::default(), // not expected
            JsonValue::Object(map) => map.into_iter().collect(),
        }
    }
}

/// Option variants for text documents.
/// Ether general-purpose options or BM25-specific options.
/// BM25-specific will only take effect if the `qdrant/bm25` is specified as a model.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum DocumentOptions {
    // This option should go first
    Common(HashMap<String, JsonValue>),
    // This should never be deserialized into, but we keep it for schema generation
    Bm25(Bm25Config),
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn test_document_options_should_deserialize_into_common() {
        let json = Bm25Config {
            tokenizer: TokenizerType::Word,
            ..Default::default()
        };
        let valid_bm25_config = serde_json::to_string(&json).unwrap();
        let options: DocumentOptions = serde_json::from_str(&valid_bm25_config).unwrap();
        // Bm25 option is used only for schema, actual deserialization will happen in specialized code
        assert_matches!(options, DocumentOptions::Common(_));
    }

    #[test]
    fn test_vector_struct_valid_shapes_keep_untagged_parity() {
        // Every shape the old `#[serde(untagged)]` derive accepted must still
        // parse into the same variant, in the same precedence order.
        let single: VectorStruct = serde_json::from_str("[0.1, 0.2]").unwrap();
        assert_eq!(single, VectorStruct::Single(vec![0.1, 0.2]));

        let multi: VectorStruct = serde_json::from_str("[[0.1], [0.2]]").unwrap();
        assert_eq!(multi, VectorStruct::MultiDense(vec![vec![0.1], vec![0.2]]));

        let named: VectorStruct = serde_json::from_str(
            r#"{"dense": [0.1], "sparse": {"indices": [1], "values": [0.5]}}"#,
        )
        .unwrap();
        let VectorStruct::Named(map) = named else {
            panic!("expected Named, got {named:?}");
        };
        assert!(matches!(map["dense"], Vector::Dense(_)));
        assert!(matches!(map["sparse"], Vector::Sparse(_)));

        // `Named` wins over `Document` for `{"text": [...]}`, like untagged order.
        let named_text: VectorStruct = serde_json::from_str(r#"{"text": [0.1]}"#).unwrap();
        assert!(matches!(named_text, VectorStruct::Named(_)));

        let document: VectorStruct =
            serde_json::from_str(r#"{"text": "hello", "model": "model"}"#).unwrap();
        assert!(matches!(document, VectorStruct::Document(_)));

        // A sparse-looking map with extra document fields still parses as sparse,
        // because untagged tries `Sparse` before `Document`.
        let sparse: Vector =
            serde_json::from_str(r#"{"indices": [1], "values": [0.5], "model": "m"}"#).unwrap();
        assert!(matches!(sparse, Vector::Sparse(_)));

        // Serialization is untouched (still untagged).
        assert_eq!(serde_json::to_string(&single).unwrap(), "[0.1,0.2]");
    }

    #[test]
    fn test_vector_struct_malformed_sparse_names_field_and_vector() {
        // Legs from qdrant/qdrant#10555: each 400 must name the offending field
        // and the named-vector slot, not the generic untagged fallthrough.
        let legs = [
            (r#"{"sparse": {"indices": [1, 2]}}"#, "values"),
            (r#"{"sparse": {"values": [0.5]}}"#, "indices"),
            (
                r#"{"sparse": {"indices": [-1], "values": [0.5]}}"#,
                "indices",
            ),
            (
                r#"{"sparse": {"indices": [1.5], "values": [0.5]}}"#,
                "indices",
            ),
            (
                r#"{"sparse": {"indices": [18446744073709551616], "values": [0.5]}}"#,
                "indices",
            ),
        ];
        for (json, field) in legs {
            let err = serde_json::from_str::<VectorStruct>(json).unwrap_err();
            let message = err.to_string();
            assert!(
                !message.contains("did not match any variant"),
                "generic untagged fallthrough leaked for {json}: {message}"
            );
            assert!(
                message.contains(field),
                "error for {json} should name field `{field}`: {message}"
            );
            assert!(
                message.contains("\"sparse\""),
                "error for {json} should name the vector slot: {message}"
            );
        }
    }

    #[test]
    fn test_vector_malformed_sparse_names_field() {
        let err = serde_json::from_str::<Vector>(r#"{"indices": [1, 2]}"#).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains("did not match any variant"),
            "generic untagged fallthrough leaked: {message}"
        );
        assert!(message.contains("sparse"), "got: {message}");
        assert!(message.contains("values"), "got: {message}");
    }

    #[test]
    fn test_vector_struct_malformed_dense_names_variant() {
        let err = serde_json::from_str::<VectorStruct>(r#"[0.1, "oops"]"#).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains("did not match any variant"),
            "generic untagged fallthrough leaked: {message}"
        );
        assert!(message.contains("dense vector"), "got: {message}");

        let err = serde_json::from_str::<VectorStruct>(r#"[[0.1], "oops"]"#).unwrap_err();
        let message = err.to_string();
        assert!(message.contains("multi-dense vector"), "got: {message}");
    }

    #[test]
    fn test_vector_struct_malformed_document_names_variant() {
        let err =
            serde_json::from_str::<VectorStruct>(r#"{"text": 42, "model": "m"}"#).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains("did not match any variant"),
            "generic untagged fallthrough leaked: {message}"
        );
        assert!(message.contains("document"), "got: {message}");
    }

    #[test]
    fn test_vector_struct_rejects_garbage_shapes() {
        for json in [r#""just a string""#, "42", "null", "true"] {
            let err = serde_json::from_str::<VectorStruct>(json).unwrap_err();
            let message = err.to_string();
            assert!(
                !message.contains("did not match any variant"),
                "generic untagged fallthrough leaked for {json}: {message}"
            );
            assert!(message.contains("invalid vector"), "got: {message}");
        }
    }
}

impl DocumentOptions {
    pub fn into_options(self) -> HashMap<String, JsonValue> {
        match self {
            DocumentOptions::Common(options) => options,
            DocumentOptions::Bm25(bm25) => bm25.to_options(),
        }
    }
}

impl Hash for DocumentOptions {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let options = match self {
            DocumentOptions::Common(options) => Cow::Borrowed(options),
            DocumentOptions::Bm25(bm25) => Cow::Owned(bm25.to_options()),
        };

        // Order of keys in the map should not affect the hash
        let mut keys: Vec<_> = options.keys().collect();
        keys.sort();
        for key in keys {
            key.hash(state);
            options.get(key).unwrap().hash(state);
        }
    }
}

/// Text document to be embedded into a vector by the specified model.
///
/// The `qdrant/bm25` model is computed by Qdrant itself and works everywhere.
/// Other models require Qdrant Cloud Inference.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema, Hash, Validate)]
pub struct Document {
    /// Text of the document.
    /// This field will be used as input for the embedding model.
    #[schemars(example = "document_text_example")]
    pub text: String,
    /// Name of the model used to generate the vector.
    /// List of available models depends on a provider.
    #[validate(length(min = 1))]
    #[schemars(length(min = 1), example = "model_example")]
    pub model: String,
    /// Additional options for the model.
    /// For the `qdrant/bm25` model, these are the BM25 parameters.
    /// For other models, they are passed to the inference service as-is; see model cards for available options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<DocumentOptions>,
}

/// Image to be embedded into a vector by the specified model.
///
/// Requires Qdrant Cloud Inference.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize, JsonSchema, Validate, Hash)]
pub struct Image {
    /// Image data: base64 encoded image or an URL
    #[schemars(example = "image_value_example")]
    pub image: JsonValue,
    /// Name of the model used to generate the vector.
    /// List of available models depends on a provider.
    #[validate(length(min = 1))]
    #[schemars(length(min = 1), example = "image_model_example")]
    pub model: String,
    /// Parameters for the model.
    /// Values of the parameters are model-specific.
    #[serde(flatten)]
    pub options: Options,
}

/// Custom object to be embedded into a vector by the specified model.
///
/// Requires Qdrant Cloud Inference.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize, JsonSchema, Hash, Validate)]
pub struct InferenceObject {
    /// Arbitrary data, used as input for the embedding model.
    /// Used if the model requires more than one input or a custom input.
    pub object: JsonValue,
    /// Name of the model used to generate the vector.
    /// List of available models depends on a provider.
    #[validate(length(min = 1))]
    #[schemars(length(min = 1), example = "model_example")]
    pub model: String,
    /// Parameters for the model.
    /// Values of the parameters are model-specific.
    #[serde(flatten)]
    pub options: Options,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged, rename_all = "snake_case")]
pub enum BatchVectorStruct {
    Single(Vec<DenseVector>),
    MultiDense(Vec<MultiDenseVector>),
    Named(HashMap<VectorNameBuf, Vec<Vector>>),
    Document(Vec<Document>),
    Image(Vec<Image>),
    Object(Vec<InferenceObject>),
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct Batch {
    pub ids: Vec<PointIdType>,
    pub vectors: BatchVectorStruct,
    pub payloads: Option<Vec<Option<Payload>>>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, PartialEq, Eq, Hash)]
pub struct ShardKeyWithFallback {
    pub target: ShardKey,
    /// Fallback shard key will be used if target shard key is not created or active
    pub fallback: ShardKey,
}

#[derive(Debug, Deserialize, Serialize, Clone, JsonSchema, PartialEq, Hash)]
#[serde(untagged)]
#[serde(expecting = "Expected a string or an integer")]
pub enum ShardKeySelector {
    ShardKey(ShardKey),
    ShardKeys(Vec<ShardKey>),
    ShardKeyWithFallback(ShardKeyWithFallback),
    // ToDo: select by pattern
}

fn version_example() -> segment::types::SeqNumberType {
    3
}

fn score_example() -> common::types::ScoreType {
    0.75
}

fn document_text_example() -> String {
    "This is a document text".to_string()
}

fn model_example() -> String {
    "jinaai/jina-embeddings-v2-base-en".to_string()
}

fn image_value_example() -> String {
    "https://example.com/image.jpg".to_string()
}

fn image_model_example() -> String {
    "Qdrant/clip-ViT-B-32-vision".to_string()
}

/// Search result
#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct ScoredPoint {
    /// Point id
    pub id: PointIdType,
    /// Point version
    #[schemars(example = "version_example")]
    pub version: segment::types::SeqNumberType,
    /// Points vector distance to the query vector
    #[schemars(example = "score_example")]
    pub score: ScoreType,
    /// Payload - values assigned to the point
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<segment::types::Payload>,
    /// Vector of the point
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector: Option<VectorStructOutput>,
    /// Shard Key
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKey>,
    /// Order-by value
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_value: Option<segment::data_types::order_by::OrderValue>,
    /// Results of the point in each prefetch of the request, returned if `with_prefetch_scores` is enabled.
    /// Element `i` belongs to the prefetch `i` of the request.
    /// `null` if the point did not come out of that prefetch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefetch: Option<Vec<Option<PrefetchResult>>>,
}

/// Result of a point in a single prefetch of a query
#[derive(Serialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct PrefetchResult {
    /// Score the point had in this prefetch, before it was rescored by the parent query.
    /// `null` if this prefetch does not produce a score (order by, sample, no query).
    pub score: Option<ScoreType>,
    /// Results of the inner prefetches of this prefetch, in request order.
    /// Absent if this prefetch has no inner prefetches.
    /// `null` if the point did not come out of that inner prefetch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefetch: Option<Vec<Option<PrefetchResult>>>,
}

impl From<segment::types::PrefetchResult> for PrefetchResult {
    fn from(result: segment::types::PrefetchResult) -> Self {
        let segment::types::PrefetchResult { score, prefetch } = result;
        Self {
            score,
            prefetch: prefetch_results_from_internal(prefetch),
        }
    }
}

pub fn prefetch_results_from_internal(
    results: Option<segment::types::PrefetchResults>,
) -> Option<Vec<Option<PrefetchResult>>> {
    results.map(|results| {
        results
            .into_iter()
            .map(|result| result.map(PrefetchResult::from))
            .collect()
    })
}

/// Point data
#[derive(Clone, Debug, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct Record {
    /// Id of the point
    pub id: segment::types::PointIdType,
    /// Payload - values assigned to the point
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<segment::types::Payload>,
    /// Vector of the point
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector: Option<VectorStructOutput>,
    /// Shard Key
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<segment::types::ShardKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_value: Option<segment::data_types::order_by::OrderValue>,
}

/// Vector data separator for named and unnamed modes
/// Unnamed mode:
///
/// {
///   "vector": [1.0, 2.0, 3.0]
/// }
///
/// or named mode:
///
/// {
///   "vector": {
///     "vector": [1.0, 2.0, 3.0],
///     "name": "image-embeddings"
///   }
/// }
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
#[serde(untagged)]
pub enum NamedVectorStruct {
    Default(segment::data_types::vectors::DenseVector),
    Dense(segment::data_types::vectors::NamedVector),
    Sparse(segment::data_types::vectors::NamedSparseVector),
    // No support for multi-dense vectors in search
}

/// Fusion algorithm allows to combine results of multiple prefetches.
///
/// Available fusion algorithms:
///
/// * `rrf` - Reciprocal Rank Fusion (with default parameters)
/// * `dbsf` - Distribution-Based Score Fusion
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Fusion {
    Rrf,
    Dbsf,
}

/// Parameters for Reciprocal Rank Fusion
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct Rrf {
    /// K parameter for reciprocal rank fusion
    #[validate(range(min = 1))]
    #[serde(default)]
    pub k: Option<usize>,

    /// Weights for each prefetch source. Higher weight gives more influence on the final ranking.
    /// If not specified, all prefetches are weighted equally.
    /// The number of weights should match the number of prefetches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weights: Option<Vec<f32>>,
}

/// Parameters for Distribution-Based Score Fusion
#[derive(Debug, Default, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct Dbsf {
    /// Weights for each prefetch source. Normalized scores of each prefetch are multiplied by its weight
    /// before being summed. Higher weight gives more influence on the final ranking.
    /// If not specified, all prefetches are weighted equally.
    /// The number of weights should match the number of prefetches. Weights must be non-negative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weights: Option<Vec<f32>>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum VectorInput {
    DenseVector(DenseVector),
    SparseVector(SparseVector),
    MultiDenseVector(MultiDenseVector),
    Id(segment::types::PointIdType),
    Document(Document),
    Image(Image),
    Object(InferenceObject),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct QueryRequestInternal {
    /// Sub-requests to perform first. If present, the query will be performed on the results of the prefetch(es).
    #[validate(nested)]
    #[serde(default, with = "MaybeOneOrMany")]
    #[schemars(with = "MaybeOneOrMany<Prefetch>")]
    pub prefetch: Option<Vec<Prefetch>>,

    /// Query to perform. If missing without prefetches, returns points ordered by their IDs.
    #[validate(nested)]
    pub query: Option<QueryInterface>,

    /// Define which vector name to use for querying. If missing, the default vector is used.
    /// For a `text` query, the payload field whose text index to search.
    pub using: Option<VectorNameBuf>,

    /// Filter conditions - return only those points that satisfy the specified conditions.
    #[validate(nested)]
    pub filter: Option<Filter>,

    /// Search params for when there is no prefetch
    #[validate(nested)]
    pub params: Option<SearchParams>,

    /// Return points with scores better than this threshold.
    pub score_threshold: Option<ScoreType>,

    /// Max number of points to return. Default is 10.
    #[validate(range(min = 1))]
    pub limit: Option<usize>,

    /// Offset of the result. Skip this many points. Default is 0
    pub offset: Option<usize>,

    /// Options for specifying which vectors to include into the response. Default is false.
    #[serde(alias = "with_vectors")]
    pub with_vector: Option<WithVector>,

    /// Options for specifying which payload to include or not. Default is false.
    pub with_payload: Option<WithPayloadInterface>,

    /// The location to use for IDs lookup, if not specified - use the current collection and the 'using' vector
    /// Note: the other collection vectors should have the same vector size as the 'using' vector in the current collection
    #[serde(default)]
    pub lookup_from: Option<LookupLocation>,

    /// Options for returning the score of each point in every prefetch of the request. Default is false.
    /// The scores are returned in the `prefetch` field of each point, in the same shape as the request's `prefetch`.
    pub with_prefetch_scores: Option<WithPrefetchScores>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct QueryRequest {
    #[validate(nested)]
    #[serde(flatten)]
    pub internal: QueryRequestInternal,
    pub shard_key: Option<ShardKeySelector>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct QueryRequestBatch {
    #[validate(nested)]
    pub searches: Vec<QueryRequest>,
    /// What to do if one of the queries in the batch fails.
    /// Default: `fail_batch`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<BatchErrorMode>,
}

/// Defines how an error in one of the queries of a batch affects the whole batch
///
/// * `fail_batch` - default, an error in any query fails the whole batch request
/// * `fail_query` - an error caused by a query itself (e.g. a referenced point is not found)
///   fails only that query. Its result is returned with empty `points` and the `error` field set,
///   other queries are executed normally.
///   Errors not related to a specific query (e.g. timeout, unavailable shards, strict mode)
///   still fail the whole batch.
#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BatchErrorMode {
    #[default]
    FailBatch,
    FailQuery,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct QueryResponse {
    pub points: Vec<ScoredPoint>,
    /// Error of this query, if it failed.
    /// Only set in batch responses requested with `on_error: fail_query`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<QueryBatchError>,
}

/// Error of a single query in a batch
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
pub struct QueryBatchError {
    /// Category of the error
    pub code: QueryBatchErrorCode,
    /// Human-readable description of the error
    pub message: String,
    /// ID of the point which was not found, if `code` is `point_not_found`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub point_id: Option<PointIdType>,
}

/// Category of an error of a single query in a batch
///
/// * `point_not_found` - a point referenced by the query (e.g. as a recommend example) does not exist
/// * `not_found` - some other object referenced by the query does not exist
/// * `bad_request` - the query is invalid
/// * `other` - any other error
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum QueryBatchErrorCode {
    PointNotFound,
    NotFound,
    BadRequest,
    Other,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[serde(expecting = "Expected some form of vector, id, or a type of query")]
pub enum QueryInterface {
    Nearest(VectorInput),
    Query(Query),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Query {
    /// Find the nearest neighbors to this vector.
    Nearest(NearestQuery),

    /// Use multiple positive and negative vectors to find the results.
    Recommend(RecommendQuery),

    /// Search for nearest points, but constrain the search space with context
    Discover(DiscoverQuery),

    /// Return points that live in positive areas.
    Context(ContextQuery),

    /// Order the points by a payload field.
    OrderBy(OrderByQuery),

    /// Fuse the results of multiple prefetches.
    Fusion(FusionQuery),

    /// Apply reciprocal rank fusion to multiple prefetches
    Rrf(RrfQuery),

    /// Apply distribution-based score fusion to multiple prefetches
    Dbsf(DbsfQuery),

    /// Score boosting via an arbitrary formula
    Formula(FormulaQuery),

    /// Sample points from the collection, non-deterministically.
    Sample(SampleQuery),

    /// Use feedback from an oracle to improve the results
    RelevanceFeedback(RelevanceFeedbackQuery),

    /// Rank by BM25 over the text index of the payload field named by `using`.
    Text(TextQuery),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct NearestQuery {
    /// The vector to search for nearest neighbors.
    #[validate(nested)]
    pub nearest: VectorInput,

    /// Perform MMR (Maximal Marginal Relevance) reranking after search,
    /// using the same vector in this query to calculate relevance.
    #[validate(nested)]
    pub mmr: Option<Mmr>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct RecommendQuery {
    #[validate(nested)]
    pub recommend: RecommendInput,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct DiscoverQuery {
    #[validate(nested)]
    pub discover: DiscoverInput,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct ContextQuery {
    #[validate(nested)]
    pub context: ContextInput,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct OrderByQuery {
    #[validate(nested)]
    pub order_by: OrderByInterface,
}

/// Rank by BM25 over the text index of the payload field named by `using`, which must have
/// `scoring` set. A point scores when it holds any of the query's terms: required or excluded
/// terms belong in the request's `filter`.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct TextQuery {
    #[validate(nested)]
    pub text: TextInterface,
}

/// The text to search for, or the text with scorer parameters.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[serde(expecting = "Expected a string, or an object with a query and optional scorer parameters")]
pub enum TextInterface {
    Query(String),
    Struct(TextQueryInput),
}

impl Validate for TextInterface {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            TextInterface::Query(_) => Ok(()),
            TextInterface::Struct(input) => input.validate(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct TextQueryInput {
    /// Text to search for, tokenized by the field's text index.
    pub query: String,
    /// Parameters of the scorer, keyed by its name. They must match the `scoring` type of the
    /// field's text index. If absent, the scorer runs with its defaults.
    #[validate(nested)]
    pub scoring: Option<TextQueryScoring>,
}

/// Parameters of one scorer, keyed by its name.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[serde(expecting = "Expected parameters of one scorer, keyed by its name, such as bm25")]
pub enum TextQueryScoring {
    Bm25(Bm25Scoring),
}

impl Validate for TextQueryScoring {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            TextQueryScoring::Bm25(scoring) => scoring.validate(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct Bm25Scoring {
    /// BM25 parameters, for a field scored with BM25.
    #[validate(nested)]
    pub bm25: Bm25Params,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct Bm25Params {
    /// Term frequency saturation. Default is 1.2.
    #[validate(range(min = 0.0))]
    pub k: Option<f32>,
    /// Document length normalization, from 0 (none) to 1 (full). Default is 0.75.
    #[validate(range(min = 0.0, max = 1.0))]
    pub b: Option<f32>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct FusionQuery {
    #[validate(nested)]
    pub fusion: Fusion,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct RrfQuery {
    #[validate(nested)]
    pub rrf: Rrf,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct DbsfQuery {
    #[validate(nested)]
    pub dbsf: Dbsf,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct FormulaQuery {
    pub formula: Expression,

    #[serde(default)]
    pub defaults: HashMap<String, JsonValue>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct SampleQuery {
    #[validate(nested)]
    pub sample: Sample,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct RelevanceFeedbackQuery {
    #[validate(nested)]
    pub relevance_feedback: RelevanceFeedbackInput,
}

/// Maximal Marginal Relevance (MMR) algorithm for re-ranking the points.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct Mmr {
    /// Tunable parameter for the MMR algorithm.
    /// Determines the balance between diversity and relevance.
    ///
    /// A higher value favors diversity (dissimilarity to selected results),
    /// while a lower value favors relevance (similarity to the query vector).
    ///
    /// Must be in the range [0, 1].
    /// Default value is 0.5.
    #[validate(range(min = 0.0, max = 1.0))]
    pub diversity: Option<f32>,

    /// The maximum number of candidates to consider for re-ranking.
    ///
    /// If not specified, the `limit` value is used.
    #[validate(range(max = 16_384))] // artificial maximum, to avoid too expensive query.
    pub candidates_limit: Option<usize>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct Prefetch {
    /// Sub-requests to perform first. If present, the query will be performed on the results of the prefetches.
    #[validate(nested)]
    #[serde(default, with = "MaybeOneOrMany")]
    #[schemars(with = "MaybeOneOrMany<Prefetch>")]
    pub prefetch: Option<Vec<Prefetch>>,

    /// Query to perform. If missing without prefetches, returns points ordered by their IDs.
    #[validate(nested)]
    pub query: Option<QueryInterface>,

    /// Define which vector name to use for querying. If missing, the default vector is used.
    /// For a `text` query, the payload field whose text index to search.
    pub using: Option<VectorNameBuf>,

    /// Filter conditions - return only those points that satisfy the specified conditions.
    #[validate(nested)]
    pub filter: Option<Filter>,

    /// Search params for when there is no prefetch
    #[validate(nested)]
    pub params: Option<SearchParams>,

    /// Return points with scores better than this threshold.
    pub score_threshold: Option<ScoreType>,

    /// Max number of points to return. Default is 10.
    #[validate(range(min = 1))]
    pub limit: Option<usize>,

    /// The location to use for IDs lookup, if not specified - use the current collection and the 'using' vector
    /// Note: the other collection vectors should have the same vector size as the 'using' vector in the current collection
    #[serde(default)]
    pub lookup_from: Option<LookupLocation>,
}

/// How to use positive and negative examples to find the results, default is `average_vector`:
///
/// * `average_vector` - Average positive and negative vectors and create a single query
///   with the formula `query = avg_pos + avg_pos - avg_neg`. Then performs normal search.
///
/// * `best_score` - Uses custom search objective. Each candidate is compared against all
///   examples, its score is then chosen from the `max(max_pos_score, max_neg_score)`.
///   If the `max_neg_score` is chosen then it is squared and negated, otherwise it is just
///   the `max_pos_score`.
///
/// * `sum_scores` - Uses custom search objective. Compares against all inputs, sums all the scores.
///   Scores against positive vectors are added, against negatives are subtracted.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Default, PartialEq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum RecommendStrategy {
    #[default]
    AverageVector,
    BestScore,
    SumScores,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct RecommendInput {
    /// Look for vectors closest to the vectors from these points
    pub positive: Option<Vec<VectorInput>>,

    /// Try to avoid vectors like the vector from these points
    pub negative: Option<Vec<VectorInput>>,

    /// How to use the provided vectors to find the results
    pub strategy: Option<RecommendStrategy>,
}

impl RecommendInput {
    pub fn iter(&self) -> impl Iterator<Item = &VectorInput> {
        self.positive
            .iter()
            .flatten()
            .chain(self.negative.iter().flatten())
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct DiscoverInput {
    /// Use this as the primary search objective
    #[validate(nested)]
    pub target: VectorInput,

    /// Search space will be constrained by these pairs of vectors
    #[validate(nested)]
    #[serde(with = "MaybeOneOrMany")]
    #[schemars(with = "MaybeOneOrMany<ContextPair>")]
    pub context: Option<Vec<ContextPair>>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct ContextInput(
    /// Search space will be constrained by these pairs of vectors
    #[serde(with = "MaybeOneOrMany")]
    #[schemars(with = "MaybeOneOrMany<ContextPair>")]
    pub Option<Vec<ContextPair>>,
);

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct ContextPair {
    /// A positive vector
    #[validate(nested)]
    pub positive: VectorInput,

    /// Repel from this vector
    #[validate(nested)]
    pub negative: VectorInput,
}

impl ContextPair {
    pub fn iter(&self) -> impl Iterator<Item = &VectorInput> {
        std::iter::once(&self.positive).chain(std::iter::once(&self.negative))
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[validate(schema(function = "validate_relevance_feedback_input"))]
pub struct RelevanceFeedbackInput {
    #[validate(nested)]
    pub target: VectorInput,
    #[validate(nested)]
    pub feedback: Vec<FeedbackItem>,
    #[validate(nested)]
    pub strategy: FeedbackStrategy,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct FeedbackItem {
    #[validate(nested)]
    pub example: VectorInput,
    pub score: f32,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum FeedbackStrategy {
    Naive(NaiveFeedbackStrategy),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct NaiveFeedbackStrategy {
    #[validate(nested)]
    pub naive: NaiveFeedbackStrategyParams,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct NaiveFeedbackStrategyParams {
    pub a: f32,
    #[validate(range(min = 0.0))]
    pub b: f32,
    pub c: f32,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Expression {
    Constant(f32),
    Variable(String),
    Condition(Box<Condition>),
    GeoDistance(GeoDistance),
    Datetime(DatetimeExpression),
    DatetimeKey(DatetimeKeyExpression),
    Mult(MultExpression),
    Sum(SumExpression),
    Max(MaxExpression),
    Min(MinExpression),
    Neg(NegExpression),
    Abs(AbsExpression),
    Div(DivExpression),
    Sqrt(SqrtExpression),
    Pow(PowExpression),
    Exp(ExpExpression),
    Log10(Log10Expression),
    Ln(LnExpression),
    Acosh(AcoshExpression),
    LinDecay(LinDecayExpression),
    ExpDecay(ExpDecayExpression),
    GaussDecay(GaussDecayExpression),
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct GeoDistance {
    pub geo_distance: GeoDistanceParams,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct GeoDistanceParams {
    /// The origin geo point to measure from
    pub origin: GeoPoint,
    /// Payload field with the destination geo point. If the field holds several geo points, the distance to the nearest one is used
    pub to: JsonPath,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct DatetimeExpression {
    pub datetime: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct DatetimeKeyExpression {
    pub datetime_key: JsonPath,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct MultExpression {
    #[validate(nested)]
    pub mult: Vec<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct SumExpression {
    #[validate(nested)]
    pub sum: Vec<Expression>,
}

/// Largest of the given expressions. Requires at least one operand.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct MaxExpression {
    #[validate(nested)]
    pub max: Vec<Expression>,
}

/// Smallest of the given expressions. Requires at least one operand.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct MinExpression {
    #[validate(nested)]
    pub min: Vec<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct NegExpression {
    #[validate(nested)]
    pub neg: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct AbsExpression {
    #[validate(nested)]
    pub abs: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct DivExpression {
    #[validate(nested)]
    pub div: DivParams,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct DivParams {
    #[validate(nested)]
    pub left: Box<Expression>,
    #[validate(nested)]
    pub right: Box<Expression>,
    pub by_zero_default: Option<ScoreType>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct SqrtExpression {
    #[validate(nested)]
    pub sqrt: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct PowExpression {
    pub pow: PowParams,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct PowParams {
    #[validate(nested)]
    pub base: Box<Expression>,
    #[validate(nested)]
    pub exponent: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct ExpExpression {
    #[validate(nested)]
    pub exp: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct Log10Expression {
    #[validate(nested)]
    pub log10: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct LnExpression {
    #[validate(nested)]
    pub ln: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct AcoshExpression {
    #[validate(nested)]
    pub acosh: Box<Expression>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct LinDecayExpression {
    #[validate(nested)]
    pub lin_decay: DecayParamsExpression,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct ExpDecayExpression {
    #[validate(nested)]
    pub exp_decay: DecayParamsExpression,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct GaussDecayExpression {
    #[validate(nested)]
    pub gauss_decay: DecayParamsExpression,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct DecayParamsExpression {
    /// The variable to decay.
    #[validate(nested)]
    pub x: Box<Expression>,
    /// The target value to start decaying from. Defaults to 0.
    #[validate(nested)]
    pub target: Option<Box<Expression>>,
    /// The scale factor of the decay, in terms of `x`. Defaults to 1.0. Must be a non-zero positive number.
    pub scale: Option<f32>,
    /// The midpoint of the decay. Should be between 0 and 1.Defaults to 0.5. Output will be this value when `|x - target| == scale`.
    pub midpoint: Option<f32>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Sample {
    Random,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WithLookup {
    /// Name of the collection to use for points lookup
    #[serde(rename = "collection")]
    pub collection_name: String,

    /// Options for specifying which payload to include (or not)
    #[serde(default = "default_with_payload")]
    pub with_payload: Option<WithPayloadInterface>,

    /// Options for specifying which vectors to include (or not)
    #[serde(alias = "with_vector")]
    #[serde(default)]
    pub with_vectors: Option<WithVector>,
}

#[allow(clippy::unnecessary_wraps)] // Used as serde default
const fn default_with_payload() -> Option<WithPayloadInterface> {
    Some(WithPayloadInterface::Bool(true))
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
#[serde(untagged)]
pub enum WithLookupInterface {
    Collection(String),
    WithLookup(WithLookup),
}

/// Defines a location to use for looking up the vector.
/// Specifies collection and vector field name.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct LookupLocation {
    /// Name of the collection used for lookup
    pub collection: String,
    /// Optional name of the vector field within the collection.
    /// If not provided, the default vector field will be used.
    #[serde(default)]
    pub vector: Option<VectorNameBuf>,

    /// Specify in which shards to look for the points, if not specified - look in all shards
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKeySelector>,
}

#[derive(Validate, Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
pub struct BaseGroupRequest {
    /// Payload field to group by, must be a string or number field.
    /// If the field contains more than 1 value, all values will be used for grouping.
    /// One point can be in multiple groups.
    #[schemars(length(min = 1))]
    pub group_by: JsonPath,

    /// Maximum amount of points to return per group
    #[validate(range(min = 1))]
    pub group_size: u32,

    /// Maximum amount of groups to return
    #[validate(range(min = 1))]
    pub limit: u32,

    /// Look for points in another collection using the group ids
    pub with_lookup: Option<WithLookupInterface>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Validate, Clone)]
pub struct SearchGroupsRequestInternal {
    /// Look for vectors closest to this
    #[validate(nested)]
    pub vector: NamedVectorStruct,

    /// Look only for points which satisfies this conditions
    #[validate(nested)]
    pub filter: Option<Filter>,

    /// Additional search params
    #[validate(nested)]
    pub params: Option<SearchParams>,

    /// Select which payload to return with the response. Default is false.
    pub with_payload: Option<WithPayloadInterface>,

    /// Options for specifying which vectors to include into response. Default is false.
    #[serde(default, alias = "with_vectors")]
    pub with_vector: Option<WithVector>,

    /// Define a minimal score threshold for the result.
    /// If defined, less similar results will not be returned.
    /// Score of the returned result might be higher or smaller than the threshold depending on the
    /// Distance function used. E.g. for cosine similarity only higher scores will be returned.
    pub score_threshold: Option<ScoreType>,

    #[serde(flatten)]
    #[validate(nested)]
    pub group_request: BaseGroupRequest,
}

/// Search request.
/// Holds all conditions and parameters for the search of most similar points by vector similarity
/// given the filtering restrictions.
#[derive(Deserialize, Serialize, JsonSchema, Validate, Clone, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SearchRequestInternal {
    /// Look for vectors closest to this
    #[validate(nested)]
    pub vector: NamedVectorStruct,
    /// Look only for points which satisfies this conditions
    #[validate(nested)]
    pub filter: Option<Filter>,
    /// Additional search params
    #[validate(nested)]
    pub params: Option<SearchParams>,
    /// Max number of result to return
    #[serde(alias = "top")]
    #[validate(range(min = 1))]
    pub limit: usize,
    /// Offset of the first result to return.
    /// May be used to paginate results.
    /// Note: large offset values may cause performance issues.
    pub offset: Option<usize>,
    /// Select which payload to return with the response. Default is false.
    pub with_payload: Option<WithPayloadInterface>,
    /// Options for specifying which vectors to include into response. Default is false.
    #[serde(default, alias = "with_vectors")]
    pub with_vector: Option<WithVector>,
    /// Define a minimal score threshold for the result.
    /// If defined, less similar results will not be returned.
    /// Score of the returned result might be higher or smaller than the threshold depending on the
    /// Distance function used. E.g. for cosine similarity only higher scores will be returned.
    pub score_threshold: Option<ScoreType>,
}

#[derive(Validate, Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
pub struct QueryBaseGroupRequest {
    /// Payload field to group by, must be a string or number field.
    /// If the field contains more than 1 value, all values will be used for grouping.
    /// One point can be in multiple groups.
    #[schemars(length(min = 1))]
    pub group_by: JsonPath,

    /// Maximum amount of points to return per group. Default is 3.
    #[validate(range(min = 1))]
    pub group_size: Option<usize>,

    /// Maximum amount of groups to return. Default is 10.
    #[validate(range(min = 1))]
    pub limit: Option<usize>,

    /// Look for points in another collection using the group ids
    pub with_lookup: Option<WithLookupInterface>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct QueryGroupsRequestInternal {
    /// Sub-requests to perform first. If present, the query will be performed on the results of the prefetch(es).
    #[validate(nested)]
    #[serde(default, with = "MaybeOneOrMany")]
    #[schemars(with = "MaybeOneOrMany<Prefetch>")]
    pub prefetch: Option<Vec<Prefetch>>,

    /// Query to perform. If missing without prefetches, returns points ordered by their IDs.
    #[validate(nested)]
    pub query: Option<QueryInterface>,

    /// Define which vector name to use for querying. If missing, the default vector is used.
    /// For a `text` query, the payload field whose text index to search.
    pub using: Option<VectorNameBuf>,

    /// Filter conditions - return only those points that satisfy the specified conditions.
    #[validate(nested)]
    pub filter: Option<Filter>,

    /// Search params for when there is no prefetch
    #[validate(nested)]
    pub params: Option<SearchParams>,

    /// Return points with scores better than this threshold.
    pub score_threshold: Option<ScoreType>,

    /// Options for specifying which vectors to include into the response. Default is false.
    pub with_vector: Option<WithVector>,

    /// Options for specifying which payload to include or not. Default is false.
    pub with_payload: Option<WithPayloadInterface>,

    /// The location to use for IDs lookup, if not specified - use the current collection and the 'using' vector
    /// Note: the other collection vectors should have the same vector size as the 'using' vector in the current collection
    #[serde(default)]
    pub lookup_from: Option<LookupLocation>,

    #[serde(flatten)]
    #[validate(nested)]
    pub group_request: QueryBaseGroupRequest,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct QueryGroupsRequest {
    #[validate(nested)]
    #[serde(flatten)]
    pub search_group_request: QueryGroupsRequestInternal,

    pub shard_key: Option<ShardKeySelector>,
}

#[derive(Serialize, Deserialize, JsonSchema, Validate, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SearchMatrixRequestInternal {
    /// Look only for points which satisfies this conditions
    #[validate(nested)]
    pub filter: Option<Filter>,
    /// How many points to select and search within. Default is 10.
    #[validate(range(min = 2))]
    pub sample: Option<usize>,
    /// How many neighbours per sample to find. Default is 3.
    #[validate(range(min = 1))]
    pub limit: Option<usize>,
    /// Define which vector name to use for querying. If missing, the default vector is used.
    pub using: Option<VectorNameBuf>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct SearchMatrixRequest {
    #[serde(flatten)]
    #[validate(nested)]
    pub search_request: SearchMatrixRequestInternal,
    /// Specify in which shards to look for the points, if not specified - look in all shards
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKeySelector>,
}

#[derive(Debug, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SearchMatrixOffsetsResponse {
    /// Row indices of the matrix
    pub offsets_row: Vec<u64>,
    /// Column indices of the matrix
    pub offsets_col: Vec<u64>,
    /// Scores associated with matrix coordinates
    pub scores: Vec<ScoreType>,
    /// Ids of the points in order
    pub ids: Vec<PointIdType>,
}

#[derive(Debug, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
/// Pair of points (a, b) with score
pub struct SearchMatrixPair {
    pub a: PointIdType,
    pub b: PointIdType,
    pub score: ScoreType,
}

impl SearchMatrixPair {
    pub fn new(a: impl Into<PointIdType>, b: impl Into<PointIdType>, score: ScoreType) -> Self {
        Self {
            a: a.into(),
            b: b.into(),
            score,
        }
    }
}

#[derive(Debug, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct SearchMatrixPairsResponse {
    /// List of pairs of points with scores
    pub pairs: Vec<SearchMatrixPair>,
}

#[derive(Debug, JsonSchema, Serialize, Deserialize, Validate)]
pub struct FacetRequestInternal {
    /// Payload key to use for faceting.
    pub key: JsonPath,

    /// Max number of hits to return. Default is 10.
    #[validate(range(min = 1))]
    pub limit: Option<usize>,

    /// Filter conditions - only consider points that satisfy these conditions.
    #[validate(nested)]
    pub filter: Option<Filter>,

    /// Whether to do a more expensive exact count for each of the values in the facet. Default is false.
    pub exact: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, Validate)]
pub struct FacetRequest {
    #[validate(nested)]
    #[serde(flatten)]
    pub facet_request: FacetRequestInternal,

    pub shard_key: Option<ShardKeySelector>,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum FacetValue {
    String(String),
    Integer(IntPayloadType),
    Bool(bool),
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct FacetValueHit {
    pub value: FacetValue,
    pub count: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct FacetResponse {
    pub hits: Vec<FacetValueHit>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema, Validate)]
#[serde(rename_all = "snake_case")]
pub struct PointStruct {
    /// Point id
    pub id: PointIdType,
    /// Vectors
    #[serde(alias = "vectors")]
    #[validate(nested)]
    pub vector: VectorStruct,
    /// Payload values (optional)
    pub payload: Option<Payload>,
}

/// Defines the mode of the upsert operation
///
/// * `upsert` - default mode, insert new points, update existing points
/// * `insert_only` - only insert new points, do not update existing points
/// * `update_only` - only update existing points, do not insert new points
#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum UpdateMode {
    // Default mode - insert new points, update existing points
    #[default]
    Upsert,
    // Only insert new points, do not update existing points
    InsertOnly,
    // Only update existing points, do not insert new points
    UpdateOnly,
}

#[derive(Debug, Deserialize, Serialize, Clone, Validate, JsonSchema)]
pub struct PointsBatch {
    #[validate(nested)]
    pub batch: Batch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKeySelector>,

    /// Filter to apply when updating existing points. Only points matching this filter will be updated.
    /// Points that don't match will keep their current state. New points will be inserted regardless of the filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[validate(nested)]
    pub update_filter: Option<Filter>,

    /// Mode of the upsert operation: insert_only, upsert (default), update_only
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_mode: Option<UpdateMode>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
pub struct PointVectors {
    /// Point id
    pub id: PointIdType,
    /// Vectors
    #[serde(alias = "vectors")]
    pub vector: VectorStruct,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Validate, Clone)]
pub struct UpdateVectors {
    /// Points with named vectors
    #[validate(nested)]
    #[validate(length(min = 1, message = "must specify points to update"))]
    pub points: Vec<PointVectors>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKeySelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[validate(nested)]
    pub update_filter: Option<Filter>,
}

#[derive(Debug, Deserialize, Serialize, Clone, JsonSchema, Validate)]
pub struct PointsList {
    #[validate(nested)]
    pub points: Vec<PointStruct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_key: Option<ShardKeySelector>,
    /// Filter to apply when updating existing points. Only points matching this filter will be updated.
    /// Points that don't match will keep their current state. New points will be inserted regardless of the filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[validate(nested)]
    pub update_filter: Option<Filter>,
    /// Mode of the upsert operation: insert_only, upsert (default), update_only
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_mode: Option<UpdateMode>,
}

impl<'de> serde::Deserialize<'de> for PointInsertOperations {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = JsonValue::deserialize(deserializer)?;
        match value {
            JsonValue::Object(map) if map.contains_key("batch") => {
                PointsBatch::deserialize(JsonValue::Object(map))
                    .map(PointInsertOperations::PointsBatch)
                    .map_err(serde::de::Error::custom)
            }
            JsonValue::Object(map) if map.contains_key("points") => {
                PointsList::deserialize(JsonValue::Object(map))
                    .map(PointInsertOperations::PointsList)
                    .map_err(serde::de::Error::custom)
            }
            JsonValue::Object(_) => Err(serde::de::Error::custom(
                "Invalid PointInsertOperations format",
            )),
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Number(_)
            | JsonValue::String(_)
            | JsonValue::Array(_) => Err(serde::de::Error::custom(
                "Invalid PointInsertOperations format",
            )),
        }
    }
}

#[derive(Debug, Serialize, Clone, JsonSchema)]
#[serde(untagged)]
pub enum PointInsertOperations {
    /// Insert points from a batch.
    PointsBatch(PointsBatch),
    /// Insert points from a list
    PointsList(PointsList),
}

impl Validate for PointInsertOperations {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match self {
            PointInsertOperations::PointsBatch(batch) => batch.validate(),
            PointInsertOperations::PointsList(list) => list.validate(),
        }
    }
}

impl PointInsertOperations {
    /// Amount of vectors in the operation request.
    pub fn len(&self) -> usize {
        match self {
            PointInsertOperations::PointsBatch(batch) => batch.batch.ids.len(),
            PointInsertOperations::PointsList(list) => list.points.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Hash, Default, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MaxOptimizationThreadsSetting {
    #[default]
    Auto,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Hash, JsonSchema)]
#[serde(untagged)]
pub enum MaxOptimizationThreads {
    Setting(MaxOptimizationThreadsSetting),
    Threads(usize),
}

impl Default for MaxOptimizationThreads {
    fn default() -> Self {
        MaxOptimizationThreads::Setting(MaxOptimizationThreadsSetting::Auto)
    }
}

impl From<MaxOptimizationThreads> for Option<usize> {
    fn from(value: MaxOptimizationThreads) -> Self {
        match value {
            MaxOptimizationThreads::Setting(MaxOptimizationThreadsSetting::Auto) => None,
            MaxOptimizationThreads::Threads(threads) => Some(threads),
        }
    }
}
