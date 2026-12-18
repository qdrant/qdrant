use std::sync::atomic::AtomicBool;

use common::condition_checker::{
    CheckItem, ConditionChecker, ConstantConditionChecker, Partitioner, Rest, Select,
};
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UserData;
use serde_json::Value;

use super::FullTextIndex;
use super::full_text_index_read::{FullTextIndexRead, PayloadMatchQueryType};
use super::inverted_index::{ParsedQuery, TokenId};
use super::tokenizers::Tokenizer;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::full_text_index::inverted_index::bm25::{Bm25Accept, Bm25Query};
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndexRead, PrimaryCondition,
};
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::PointSink;
use crate::types::{
    FieldCondition, Match, MatchAny, MatchExcept, MatchPhrase, MatchPrefix, MatchSubstring,
    MatchText, MatchTextAny, MatchValue, PayloadKeyType,
};

impl FullTextIndexRead for FullTextIndex {
    fn tokenizer(&self) -> &Tokenizer {
        match self {
            Self::Mutable(index) => index.tokenizer(),
            Self::Immutable(index) => index.tokenizer(),
            Self::OnDisk(index) => index.tokenizer(),
        }
    }

    fn telemetry_index_type(&self) -> &'static str {
        match self {
            Self::Mutable(index) => index.telemetry_index_type(),
            Self::Immutable(index) => index.telemetry_index_type(),
            Self::OnDisk(index) => index.telemetry_index_type(),
        }
    }

    fn points_count(&self) -> usize {
        match self {
            Self::Mutable(index) => index.points_count(),
            Self::Immutable(index) => index.points_count(),
            Self::OnDisk(index) => index.points_count(),
        }
    }

    fn document_count(&self) -> usize {
        match self {
            Self::Mutable(index) => index.document_count(),
            Self::Immutable(index) => index.document_count(),
            Self::OnDisk(index) => index.document_count(),
        }
    }

    fn values_count(&self, point_id: PointOffsetType) -> OperationResult<usize> {
        match self {
            Self::Mutable(index) => index.values_count(point_id),
            Self::Immutable(index) => index.values_count(point_id),
            Self::OnDisk(index) => index.values_count(point_id),
        }
    }

    fn doc_len_batch(
        &self,
        point_ids: &[PointOffsetType],
        f: impl FnMut(usize, Option<u32>),
    ) -> OperationResult<()> {
        match self {
            Self::Mutable(index) => index.doc_len_batch(point_ids, f),
            Self::Immutable(index) => index.doc_len_batch(point_ids, f),
            Self::OnDisk(index) => index.doc_len_batch(point_ids, f),
        }
    }

    fn posting_len(&self, token_id: TokenId) -> OperationResult<Option<usize>> {
        match self {
            Self::Mutable(index) => index.posting_len(token_id),
            Self::Immutable(index) => index.posting_len(token_id),
            Self::OnDisk(index) => index.posting_len(token_id),
        }
    }

    fn score_bm25(
        &self,
        query: &Bm25Query,
        accept: &Bm25Accept<'_, '_>,
        limit: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        match self {
            Self::Mutable(index) => index.score_bm25(query, accept, limit, is_stopped),
            Self::Immutable(index) => index.score_bm25(query, accept, limit, is_stopped),
            Self::OnDisk(index) => index.score_bm25(query, accept, limit, is_stopped),
        }
    }

    fn total_tokens(&self) -> Option<u64> {
        match self {
            Self::Mutable(index) => index.total_tokens(),
            Self::Immutable(index) => index.total_tokens(),
            Self::OnDisk(index) => index.total_tokens(),
        }
    }

    fn token_bytes(&self) -> OperationResult<u64> {
        match self {
            Self::Mutable(index) => index.token_bytes(),
            Self::Immutable(index) => index.token_bytes(),
            Self::OnDisk(index) => index.token_bytes(),
        }
    }

    fn values_is_empty(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        match self {
            Self::Mutable(index) => index.values_is_empty(point_id),
            Self::Immutable(index) => index.values_is_empty(point_id),
            Self::OnDisk(index) => index.values_is_empty(point_id),
        }
    }

    fn for_each_token_id<'a, U: UserData>(
        &self,
        iter: impl Iterator<Item = (U, &'a str)>,
        f: impl FnMut(U, Option<TokenId>),
    ) -> OperationResult<()> {
        match self {
            Self::Mutable(index) => index.for_each_token_id(iter, f),
            Self::Immutable(index) => index.for_each_token_id(iter, f),
            Self::OnDisk(index) => index.for_each_token_id(iter, f),
        }
    }

    fn filter_query<'a>(
        &'a self,
        query: ParsedQuery,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + 'a>> {
        match self {
            Self::Mutable(index) => index.filter_query(query),
            Self::Immutable(index) => index.filter_query(query),
            Self::OnDisk(index) => index.filter_query(query),
        }
    }

    fn filter_query_into(
        &self,
        query: ParsedQuery,
        sink: &mut impl PointSink,
    ) -> OperationResult<()> {
        match self {
            Self::Mutable(index) => index.filter_query_into(query, sink),
            Self::Immutable(index) => index.filter_query_into(query, sink),
            Self::OnDisk(index) => index.filter_query_into(query, sink),
        }
    }

    fn estimate_query_cardinality(
        &self,
        query: &ParsedQuery,
        condition: &FieldCondition,
    ) -> OperationResult<CardinalityEstimation> {
        match self {
            Self::Mutable(index) => index.estimate_query_cardinality(query, condition),
            Self::Immutable(index) => index.estimate_query_cardinality(query, condition),
            Self::OnDisk(index) => index.estimate_query_cardinality(query, condition),
        }
    }

    fn check_match(&self, query: &ParsedQuery, point_id: PointOffsetType) -> OperationResult<bool> {
        match self {
            Self::Mutable(index) => index.check_match(query, point_id),
            Self::Immutable(index) => index.check_match(query, point_id),
            Self::OnDisk(index) => index.check_match(query, point_id),
        }
    }

    fn check_match_batch<U: UserData>(
        &self,
        query: &ParsedQuery,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        match self {
            Self::Mutable(index) => index.check_match_batch(query, items, on_match),
            Self::Immutable(index) => index.check_match_batch(query, items, on_match),
            Self::OnDisk(index) => index.check_match_batch(query, items, on_match),
        }
    }

    fn for_each_payload_block_inner(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            Self::Mutable(index) => index.for_each_payload_block_inner(threshold, key, f),
            Self::Immutable(index) => index.for_each_payload_block_inner(threshold, key, f),
            Self::OnDisk(index) => index.for_each_payload_block_inner(threshold, key, f),
        }
    }

    fn get_storage_type(&self) -> StorageType {
        match self {
            Self::Mutable(index) => FullTextIndexRead::get_storage_type(index),
            Self::Immutable(index) => FullTextIndexRead::get_storage_type(index),
            Self::OnDisk(index) => FullTextIndexRead::get_storage_type(index),
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        match self {
            Self::Mutable(index) => FullTextIndexRead::ram_usage_bytes(index),
            Self::Immutable(index) => FullTextIndexRead::ram_usage_bytes(index),
            Self::OnDisk(index) => FullTextIndexRead::ram_usage_bytes(index),
        }
    }

    fn is_cold(&self) -> bool {
        match self {
            Self::Mutable(index) => FullTextIndexRead::is_cold(index),
            Self::Immutable(index) => FullTextIndexRead::is_cold(index),
            Self::OnDisk(index) => FullTextIndexRead::is_cold(index),
        }
    }
}

impl PayloadFieldIndexRead for FullTextIndex {
    fn count_indexed_points(&self) -> OperationResult<usize> {
        Ok(FullTextIndexRead::points_count(self))
    }

    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        filter(self, condition)
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        is_stopped: &AtomicBool,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        filter_into(self, condition, is_stopped, sink)
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        estimate_cardinality(self, condition)
    }

    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        for_each_payload_block(self, threshold, key, f)
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        condition_checker(self, condition, ConditionCheckerEnum::FullTextWritable)
    }

    fn special_check_condition(
        &self,
        condition: &FieldCondition,
        payload_value: &Value,
    ) -> OperationResult<Option<bool>> {
        special_check_condition(self, condition, payload_value)
    }
}

impl FullTextIndex {
    #[cfg(test)]
    pub fn query<'a>(
        &'a self,
        query: &'a str,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + 'a>> {
        let Some(parsed_query) = self.parse_text_query(query)? else {
            return Ok(Box::new(std::iter::empty()));
        };
        self.filter_query(parsed_query)
    }
}

/// The query of a text `condition`: `None` if the condition is not one this index serves,
/// `Some(None)` if it can't match anything (e.g. no tokens).
fn parse_condition_query<T: FullTextIndexRead>(
    index: &T,
    condition: &FieldCondition,
) -> OperationResult<Option<Option<ParsedQuery>>> {
    let Some(r#match) = &condition.r#match else {
        return Ok(None);
    };

    let parsed_query_opt = match r#match {
        Match::Text(MatchText { text }) => index.parse_text_query(text),
        Match::Phrase(MatchPhrase { phrase }) => index.parse_phrase_query(phrase),
        Match::TextAny(MatchTextAny { text_any }) => index.parse_text_any_query(text_any),
        Match::Value(_)
        | Match::Any(_)
        | Match::Except(_)
        | Match::Prefix(_)
        | Match::Substring(_) => {
            return Ok(None);
        }
    }?;

    Ok(Some(parsed_query_opt))
}

/// Body for [`PayloadFieldIndexRead::filter`]. Shared between [`FullTextIndex`]
/// and `ReadOnlyFullTextIndex<S>`.
pub fn filter<'a, T: FullTextIndexRead>(
    index: &'a T,
    condition: &FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
    let Some(parsed_query_opt) = parse_condition_query(index, condition)? else {
        return Ok(None);
    };

    let Some(parsed_query) = parsed_query_opt else {
        return Ok(Some(Box::new(std::iter::empty())));
    };

    Ok(Some(index.filter_query(parsed_query)?))
}

/// Body for [`PayloadFieldIndexRead::filter_into`]. Shared between [`FullTextIndex`]
/// and `ReadOnlyFullTextIndex<S>`.
pub fn filter_into<T: FullTextIndexRead>(
    index: &T,
    condition: &FieldCondition,
    _is_stopped: &AtomicBool,
    sink: &mut impl PointSink,
) -> OperationResult<bool> {
    let Some(parsed_query_opt) = parse_condition_query(index, condition)? else {
        return Ok(false);
    };

    if let Some(parsed_query) = parsed_query_opt {
        index.filter_query_into(parsed_query, sink)?;
    }

    Ok(true)
}

/// Body for [`PayloadFieldIndexRead::estimate_cardinality`]. Shared.
pub fn estimate_cardinality<T: FullTextIndexRead>(
    index: &T,
    condition: &FieldCondition,
) -> OperationResult<Option<CardinalityEstimation>> {
    let Some(r#match) = &condition.r#match else {
        return Ok(None);
    };

    let parsed_query_opt = match r#match {
        Match::Text(MatchText { text }) => index.parse_text_query(text),
        Match::Phrase(MatchPhrase { phrase }) => index.parse_phrase_query(phrase),
        Match::TextAny(MatchTextAny { text_any }) => index.parse_text_any_query(text_any),
        Match::Value(_)
        | Match::Any(_)
        | Match::Except(_)
        | Match::Prefix(_)
        | Match::Substring(_) => {
            return Ok(None);
        }
    }?;

    let Some(parsed_query) = parsed_query_opt else {
        // Matches nothing, e.g. an unseen token. Keep the condition primary, so it is
        // read from the index (as empty) rather than checked against every point.
        return Ok(Some(CardinalityEstimation::exact(0).with_primary_clause(
            PrimaryCondition::Condition(Box::new(condition.clone())),
        )));
    };

    Ok(Some(
        index.estimate_query_cardinality(&parsed_query, condition)?,
    ))
}

/// Body for [`PayloadFieldIndexRead::for_each_payload_block`]. Shared.
pub fn for_each_payload_block<T: FullTextIndexRead>(
    index: &T,
    threshold: usize,
    key: PayloadKeyType,
    f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
) -> OperationResult<()> {
    index.for_each_payload_block_inner(threshold, key, f)
}

/// Body for [`PayloadFieldIndexRead::condition_checker`]. Shared.
pub fn condition_checker<'a, T: FullTextIndexRead>(
    index: &'a T,
    condition: &FieldCondition,
    to_enum: impl FnOnce(FullTextConditionChecker<'a, T>) -> ConditionCheckerEnum<'a>,
) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
    // Destructure explicitly (no `..`) so a new field added to
    // `FieldCondition` forces this method to be revisited.
    let FieldCondition {
        key: _,
        r#match,
        range: _,
        geo_radius: _,
        geo_bounding_box: _,
        geo_polygon: _,
        values_count: _,
        is_empty: _,
        is_null: _,
    } = condition;

    let Some(cond_match) = r#match.as_ref() else {
        return Ok(None);
    };

    // FullTextIndex serves Text / TextAny / Phrase only. Other
    // Match variants are explicitly listed so a new `Match`
    // variant forces a decision.
    let (text, query_type): (&str, _) = match cond_match {
        Match::Text(MatchText { text }) => (text, PayloadMatchQueryType::Text),
        Match::TextAny(MatchTextAny { text_any }) => (text_any, PayloadMatchQueryType::TextAny),
        Match::Phrase(MatchPhrase { phrase }) => (phrase, PayloadMatchQueryType::Phrase),
        Match::Value(MatchValue { value: _ })
        | Match::Any(MatchAny { any: _ })
        | Match::Except(MatchExcept { except: _ })
        | Match::Prefix(MatchPrefix { prefix: _ })
        | Match::Substring(MatchSubstring { substring: _ }) => return Ok(None),
    };

    let query_opt = match query_type {
        PayloadMatchQueryType::Phrase => index.parse_phrase_query(text),
        PayloadMatchQueryType::Text => index.parse_text_query(text),
        PayloadMatchQueryType::TextAny => index.parse_text_any_query(text),
    }?;

    let Some(parsed_query) = query_opt else {
        return Ok(Some(ConditionCheckerEnum::Constant(
            ConstantConditionChecker::MATCH_NONE,
        )));
    };

    Ok(Some(to_enum(FullTextConditionChecker {
        index,
        parsed_query,
    })))
}

pub struct FullTextConditionChecker<'a, T> {
    index: &'a T,
    parsed_query: ParsedQuery,
}

impl<'a, T> FullTextConditionChecker<'a, T> {
    pub fn index(&self) -> &'a T {
        self.index
    }
}

impl<T: FullTextIndexRead> ConditionChecker for FullTextConditionChecker<'_, T> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.index.check_match(&self.parsed_query, point_id)
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        _rest: Rest,
    ) -> OperationResult<usize> {
        let p = Partitioner::new(ids);
        self.index.check_match_batch(
            &self.parsed_query,
            p.iter().map(|item| (item, item.point_id())),
            |item, matched| p.write(item, matched == select.is_match()),
        )?;
        Ok(p.finish())
    }
}

/// Body for [`PayloadFieldIndexRead::special_check_condition`]. Shared.
pub fn special_check_condition<T: FullTextIndexRead>(
    index: &T,
    condition: &FieldCondition,
    payload_value: &serde_json::Value,
) -> OperationResult<Option<bool>> {
    Ok(match &condition.r#match {
        Some(Match::Text(MatchText { text })) => {
            Some(index.check_payload_match(payload_value, text, PayloadMatchQueryType::Text)?)
        }
        Some(Match::Phrase(MatchPhrase { phrase })) => {
            Some(index.check_payload_match(payload_value, phrase, PayloadMatchQueryType::Phrase)?)
        }
        Some(Match::TextAny(MatchTextAny { text_any })) => Some(index.check_payload_match(
            payload_value,
            text_any,
            PayloadMatchQueryType::TextAny,
        )?),
        Some(
            Match::Value(_)
            | Match::Any(_)
            | Match::Except(_)
            | Match::Prefix(_)
            | Match::Substring(_),
        )
        | None => None,
    })
}
