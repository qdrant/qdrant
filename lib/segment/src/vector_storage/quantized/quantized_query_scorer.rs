use std::borrow::Cow;

use common::ambient::hw::HwScale;
use common::types::{PointOffsetType, ScoreType};

use crate::common::operation_error::OperationResult;
use crate::data_types::primitive::PrimitiveVectorElement;
use crate::data_types::vectors::DenseVector;
use crate::spaces::metric::Metric;
use crate::types::{Distance, QuantizationConfig};
use crate::vector_storage::query_scorer::QueryScorer;

pub struct QuantizedQueryScorer<'a, TEncodedVectors>
where
    TEncodedVectors: quantization::EncodedVectors,
{
    hw: HwScale,
    query: TEncodedVectors::EncodedQuery,
    quantized_data: &'a TEncodedVectors,
    score_transform: Option<ScoreTransform>,
}

/// Fixes the direction of binary-quantization scores for distance metrics.
///
/// The binary score is `dim - 2 * hamming_distance`: larger means closer. For Euclid and
/// Manhattan, Qdrant reports a distance (smaller means closer), obtained by negating the internal
/// score. Shifting the score by `-dim` gives `-2 * hamming_distance`, so an exact match reports
/// distance 0 and closer points report smaller distances. The values are not scaled to
/// approximate the real metric; only order and direction are meaningful.
///
/// Cosine and Dot keep the raw binary score.
#[derive(Clone, Copy)]
struct ScoreTransform {
    dim: f32,
}

impl ScoreTransform {
    fn new(
        quantization_config: &QuantizationConfig,
        distance: Distance,
        dim: usize,
    ) -> Option<Self> {
        match quantization_config {
            QuantizationConfig::Binary(_) => {}
            QuantizationConfig::Scalar(_)
            | QuantizationConfig::Product(_)
            | QuantizationConfig::Turbo(_) => return None,
        }
        match distance {
            Distance::Euclid | Distance::Manhattan => Some(Self { dim: dim as f32 }),
            Distance::Cosine | Distance::Dot => None,
        }
    }

    fn apply(self, score: ScoreType) -> ScoreType {
        score - self.dim
    }
}

/// Error type returned when [`QuantizedQueryScorer::new_internal`] fails.
pub struct InternalScorerUnsupported;

impl<'a, TEncodedVectors> QuantizedQueryScorer<'a, TEncodedVectors>
where
    TEncodedVectors: quantization::EncodedVectors,
{
    pub fn new<TElement, TMetric>(
        raw_query: DenseVector,
        quantized_data: &'a TEncodedVectors,
        quantization_config: &QuantizationConfig,
    ) -> Self
    where
        TElement: PrimitiveVectorElement,
        TMetric: Metric<TElement>,
    {
        let dim = raw_query.len();
        let raw_preprocessed_query = TMetric::preprocess(raw_query);
        let original_query = TElement::slice_from_float_cow(Cow::Owned(raw_preprocessed_query));
        let original_query_prequantized = TElement::quantization_preprocess(
            quantization_config,
            TMetric::distance(),
            original_query,
        );
        let query = quantized_data.encode_query(&original_query_prequantized);
        let score_transform = ScoreTransform::new(quantization_config, TMetric::distance(), dim);

        Self {
            hw: HwScale {
                cpu: 1,
                vector_io_read: usize::from(quantized_data.is_cold()),
            },
            query,
            quantized_data,
            score_transform,
        }
    }

    /// Build a raw scorer for the specified `point_id`.
    /// If not supported, return [`InternalScorerUnsupported`].
    pub fn new_internal(
        point_id: PointOffsetType,
        quantized_data: &'a TEncodedVectors,
    ) -> Result<Self, InternalScorerUnsupported> {
        let Some(query) = quantized_data.encode_internal_vector(point_id) else {
            return Err(InternalScorerUnsupported);
        };

        Ok(Self {
            hw: HwScale {
                cpu: 1,
                vector_io_read: usize::from(quantized_data.is_cold()),
            },
            query,
            quantized_data,
            score_transform: None,
        })
    }
}

impl<TEncodedVectors> QueryScorer for QuantizedQueryScorer<'_, TEncodedVectors>
where
    TEncodedVectors: quantization::EncodedVectors,
{
    fn score_stored_batch(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        debug_assert_eq!(ids.len(), scores.len());

        self.hw
            .vector_io_read(ids.len() * self.quantized_data.quantized_vector_size());

        self.quantized_data.score_points(&self.query, ids, scores)?;
        if let Some(transform) = self.score_transform {
            for score in scores.iter_mut() {
                *score = transform.apply(*score);
            }
        }
        Ok(())
    }

    fn score_stored_scattered(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        self.score_stored_batch(ids, scores)
    }

    fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        self.quantized_data.score_internal(point_a, point_b)
    }

    type SupportsBytes = TEncodedVectors::SupportsBytes;
    fn score_bytes(&self, enabled: Self::SupportsBytes, bytes: &[u8]) -> ScoreType {
        let score = self.quantized_data.score_bytes(enabled, &self.query, bytes);
        match self.score_transform {
            Some(transform) => transform.apply(score),
            None => score,
        }
    }
}
