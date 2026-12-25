use common::ambient::hw::{self, HwScale};
use common::typelevel::False;
use common::types::{PointOffsetType, ScoreType};
use quantization::EncodedVectors;

use crate::common::operation_error::OperationResult;
use crate::data_types::vectors::MultiDenseVectorInternal;
use crate::vector_storage::quantized::quantized_multivector_storage::{
    MultivectorOffset, MultivectorOffsetsStorage, QuantizedMultivectorStorage,
};
use crate::vector_storage::quantized::query_preprocessor::QueryPreprocessor;
use crate::vector_storage::query::{Query, TransformInto};
use crate::vector_storage::query_scorer::QueryScorer;

pub struct QuantizedMultiCustomQueryScorer<'a, QuantizedStorage, OffsetStorage, TQuery>
where
    QuantizedStorage: quantization::EncodedVectors,
    OffsetStorage: MultivectorOffsetsStorage,
    TQuery: Query<Vec<QuantizedStorage::EncodedQuery>>,
{
    hw: HwScale,
    query: TQuery,
    quantized_multivector_storage: &'a QuantizedMultivectorStorage<QuantizedStorage, OffsetStorage>,
}

impl<'a, QuantizedStorage, OffsetStorage, TQuery>
    QuantizedMultiCustomQueryScorer<'a, QuantizedStorage, OffsetStorage, TQuery>
where
    QuantizedStorage: quantization::EncodedVectors,
    OffsetStorage: MultivectorOffsetsStorage,
    TQuery: Query<Vec<QuantizedStorage::EncodedQuery>>,
{
    pub fn new_multi<TInputQuery>(
        raw_query: TInputQuery,
        quantized_multivector_storage: &'a QuantizedMultivectorStorage<
            QuantizedStorage,
            OffsetStorage,
        >,
        preprocessor: &QueryPreprocessor<'_>,
    ) -> Self
    where
        TInputQuery:
            TransformInto<TQuery, MultiDenseVectorInternal, Vec<QuantizedStorage::EncodedQuery>>,
    {
        let query = raw_query
            .transform(&|vector| {
                Ok(quantized_multivector_storage.encode_query(&preprocessor.multi_dense(vector)))
            })
            .unwrap();

        Self {
            hw: HwScale {
                cpu: preprocessor.element_size(),
                vector_io_read: usize::from(quantized_multivector_storage.is_cold()),
            },
            query,
            quantized_multivector_storage,
        }
    }
}

impl<QuantizedStorage, OffsetStorage, TQuery> QueryScorer
    for QuantizedMultiCustomQueryScorer<'_, QuantizedStorage, OffsetStorage, TQuery>
where
    QuantizedStorage: quantization::EncodedVectors,
    OffsetStorage: MultivectorOffsetsStorage,
    TQuery: Query<Vec<QuantizedStorage::EncodedQuery>>,
{
    fn score_stored_batch(
        &self,
        ids: &[PointOffsetType],
        scores: &mut [ScoreType],
    ) -> OperationResult<()> {
        debug_assert_eq!(ids.len(), scores.len());

        self.hw
            .vector_io_read(size_of::<MultivectorOffset>() * ids.len());

        hw::scale_cpu(self.hw.cpu, || {
            self.quantized_multivector_storage.score_points_batch(
                ids,
                |score_fn| self.query.score_by(score_fn),
                scores,
            )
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

    type SupportsBytes = False;
    fn score_bytes(&self, enabled: Self::SupportsBytes, _: &[u8]) -> ScoreType {
        match enabled {}
    }
}
