use std::sync::atomic::AtomicBool;

use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UserData;

use super::super::full_text_index_read::{FullTextIndexRead, default_check_match_batch};
use super::super::inverted_index::mutable_inverted_index::MutableInvertedIndex;
use super::super::inverted_index::{InvertedIndex, ParsedQuery, TokenId};
use super::super::tokenizers::Tokenizer;
use crate::common::operation_error::OperationResult;
use crate::data_types::index::TextIndexParams;
use crate::index::field_index::full_text_index::inverted_index::bm25::{Bm25Accept, Bm25Query};
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition};
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::{PointSink, push_all};
use crate::types::{FieldCondition, PayloadKeyType};

/// In-memory state shared by [`MutableFullTextIndex`] and
/// [`ReadOnlyAppendableFullTextIndex`].
///
/// Both wrappers add a different backing storage (`Blobstore` vs
/// `BlobstoreReader`); the in-memory layout that serves every
/// [`FullTextIndexRead`] method is the same, so it lives here once.
///
/// [`MutableFullTextIndex`]: super::MutableFullTextIndex
/// [`ReadOnlyAppendableFullTextIndex`]: super::read_only::ReadOnlyAppendableFullTextIndex
pub struct MutableFullTextIndexInner {
    pub inverted_index: MutableInvertedIndex,
    pub config: TextIndexParams,
    pub tokenizer: Tokenizer,
}

impl FullTextIndexRead for MutableFullTextIndexInner {
    fn tokenizer(&self) -> &Tokenizer {
        &self.tokenizer
    }

    /// Placeholder telemetry tag — the inner is never queried directly; both
    /// wrappers override this on their own [`FullTextIndexRead`] impls.
    fn telemetry_index_type(&self) -> &'static str {
        "mutable_full_text"
    }

    fn points_count(&self) -> usize {
        self.inverted_index.points_count()
    }

    fn document_count(&self) -> usize {
        self.inverted_index.document_count()
    }

    fn values_count(&self, point_id: PointOffsetType) -> OperationResult<usize> {
        self.inverted_index.values_count(point_id)
    }

    fn values_is_empty(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.inverted_index.values_is_empty(point_id)
    }

    fn doc_len_batch(
        &self,
        point_ids: &[PointOffsetType],
        f: impl FnMut(usize, Option<u32>),
    ) -> OperationResult<()> {
        self.inverted_index.doc_len_batch(point_ids, f)
    }

    fn posting_len(&self, token_id: TokenId) -> OperationResult<Option<usize>> {
        self.inverted_index.get_posting_len(token_id)
    }

    fn score_bm25(
        &self,
        query: &Bm25Query,
        accept: &Bm25Accept<'_, '_>,
        limit: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        self.inverted_index
            .score_bm25(query, accept, limit, is_stopped)
    }

    fn total_tokens(&self) -> Option<u64> {
        self.inverted_index.total_tokens()
    }

    fn token_bytes(&self) -> OperationResult<u64> {
        self.inverted_index.token_bytes()
    }

    fn for_each_token_id<'a, U: UserData>(
        &self,
        iter: impl Iterator<Item = (U, &'a str)>,
        f: impl FnMut(U, Option<TokenId>),
    ) -> OperationResult<()> {
        self.inverted_index.for_each_token_id(iter, f)
    }

    fn filter_query<'a>(
        &'a self,
        query: ParsedQuery,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + 'a>> {
        self.inverted_index.filter(query)
    }

    fn filter_query_into(
        &self,
        query: ParsedQuery,
        sink: &mut impl PointSink,
    ) -> OperationResult<()> {
        push_all(self.filter_query(query)?, sink);
        Ok(())
    }

    fn estimate_query_cardinality(
        &self,
        query: &ParsedQuery,
        condition: &FieldCondition,
    ) -> OperationResult<CardinalityEstimation> {
        self.inverted_index.estimate_cardinality(query, condition)
    }

    fn check_match(&self, query: &ParsedQuery, point_id: PointOffsetType) -> OperationResult<bool> {
        self.inverted_index.check_match(query, point_id)
    }

    fn check_match_batch<U: UserData>(
        &self,
        query: &ParsedQuery,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        default_check_match_batch(self, query, items, on_match)
    }

    fn for_each_payload_block_inner(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.inverted_index
            .for_each_payload_block(threshold, key, f)
    }

    /// Placeholder — both wrappers override `get_storage_type()` on their own
    /// [`FullTextIndexRead`] impls to report the concrete storage.
    fn get_storage_type(&self) -> StorageType {
        StorageType::Gridstore
    }

    fn ram_usage_bytes(&self) -> usize {
        self.inverted_index.ram_usage_bytes()
    }

    fn is_cold(&self) -> bool {
        false
    }
}
