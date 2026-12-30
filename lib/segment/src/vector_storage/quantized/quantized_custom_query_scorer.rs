use common::ambient::hw::{self, HwScale};
use common::types::{PointOffsetType, ScoreType};

use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::DenseVector;
use crate::vector_storage::quantized::query_preprocessor::QueryPreprocessor;
use crate::vector_storage::query::{Query, TransformInto};
use crate::vector_storage::query_scorer::QueryScorer;

pub struct QuantizedCustomQueryScorer<'a, TEncodedVectors, TQuery>
where
    TEncodedVectors: quantization::EncodedVectors,
    TQuery: Query<TEncodedVectors::EncodedQuery>,
{
    hw: HwScale,
    query: TQuery,
    quantized_storage: &'a TEncodedVectors,
}

impl<'a, TEncodedVectors, TQuery> QuantizedCustomQueryScorer<'a, TEncodedVectors, TQuery>
where
    TEncodedVectors: quantization::EncodedVectors,
    TQuery: Query<TEncodedVectors::EncodedQuery>,
{
    pub fn new<TInputQuery>(
        raw_query: TInputQuery,
        quantized_storage: &'a TEncodedVectors,
        preprocessor: &QueryPreprocessor<'_>,
    ) -> Self
    where
        TInputQuery: TransformInto<TQuery, DenseVector, TEncodedVectors::EncodedQuery>,
    {
        let query = raw_query
            .transform(&|vector| Ok(quantized_storage.encode_query(&preprocessor.dense(vector))))
            .unwrap();

        Self {
            hw: HwScale {
                cpu: preprocessor.element_size(),
                vector_io_read: usize::from(quantized_storage.is_cold()),
            },
            query,
            quantized_storage,
        }
    }
}

impl<TEncodedVectors, TQuery> QueryScorer
    for QuantizedCustomQueryScorer<'_, TEncodedVectors, TQuery>
where
    TEncodedVectors: quantization::EncodedVectors,
    TQuery: Query<TEncodedVectors::EncodedQuery>,
{
    fn score_stored_batch(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        debug_assert_eq!(ids.len(), scores.len());

        let storage = self.quantized_storage;

        self.hw
            .vector_io_read(ids.len() * storage.quantized_vector_size());

        hw::scale_cpu(self.hw.cpu, || {
            storage.for_each_batch(ids, |idx, vector| {
                scores[idx] = self.query.score_by(|query| {
                    storage.score(query, &vector) // inhibit `rustfmt`
                });
            })
        })?;
        Ok(())
    }

    fn score_stored_scattered(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        self.score_stored_batch(ids, scores)
    }

    fn score_internal(&self, _point_a: PointOffsetType, _point_b: PointOffsetType) -> ScoreType {
        unimplemented!("Custom scorer compares against multiple vectors, not just one")
    }

    type SupportsBytes = TEncodedVectors::SupportsBytes;
    fn score_bytes(&self, enabled: Self::SupportsBytes, bytes: &[u8]) -> ScoreType {
        hw::scale_cpu(self.hw.cpu, || {
            self.query
                .score_by(|this| self.quantized_storage.score_bytes(enabled, this, bytes))
        })
    }
}
