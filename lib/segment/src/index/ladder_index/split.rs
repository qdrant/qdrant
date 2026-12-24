//! Which conditions of a filter to list, and which to ask about.
//!
//! The payload index answers a condition in one of two ways. It can list the points that pass,
//! after which any point is checked in RAM. Or it is asked about single candidates, two reads for
//! each, whatever the size of the base. A filter that asks for several things at once is split: the
//! conditions that are cheap to list leave fewer candidates to ask about by the others. A search
//! takes the cheapest split.
//!
//! The price of asking goes by the share of the points that pass. When fewer of the candidates near
//! the query do, the conditions are listed after all.

use std::cell::OnceCell;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::bitvec::BitSlice;
use common::condition_checker::ConditionChecker as _;
use common::iterator_ext::IteratorExt as _;
use common::types::{DeferredBehavior, PointOffsetType};

use super::alive::Alive;
use super::env::WideAnswers;
use super::estimates::Estimates;
use super::listed_form::listed_form;
use super::matching::expected_to_ask;
use super::search::REQUEST_BYTES;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::PayloadIndexRead;
use crate::index::field_index::{CardinalityEstimation, PrimaryClause, PrimaryCondition};
use crate::index::payload_index_base::FilterCandidates;
use crate::index::query_optimization::optimized_filter::OptimizedFilter;
use crate::types::{Condition, FieldCondition, Filter, MinShould, PayloadKeyType};

/// What the index reads for a point of a range (its value and offset), of a value (its offset) and
/// of a place on the map (its geohash, the range of its offsets, and the offset).
const RANGE_ENTRY_BYTES: usize = 16;
const VALUE_ENTRY_BYTES: usize = 4;
const PLACE_ENTRY_BYTES: usize = 20;

/// Reads to check a candidate by a condition: where its values are, and the values.
const READS_PER_CHECK: usize = 2;

/// Candidates are asked about if that is so many times cheaper than the lists: they may have to
/// be read after all.
const ASKING_MARGIN: f64 = 2.0;

/// Up to so many conditions every way to split them is tried. Of more, the shortest lists are read.
const MOST_TO_TRY: usize = 8;

/// How the points of a filter get known.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Reach {
    /// Every condition is answered from RAM or has a list. The bytes of the lists on storage.
    Listed(usize),
    /// Some condition is only answered point by point.
    ByPoint,
}

/// A part of a filter. A point passes the filter if it passes every part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    Must(usize),
    MustNot(usize),
    Should,
    MinShould,
}

/// A part and what is expected of it.
struct Priced {
    part: Part,
    /// The share of all points that pass.
    share: f64,
    /// Conditions on fields.
    fields: usize,
    reach: Reach,
}

/// A filter in two parts, both of which a point has to pass.
pub(super) struct Split {
    pub(super) listed: Option<ListedPart>,
    pub(super) asked: Option<AskedPart>,
    /// Whether it is cheaper to check every point of the shortest list there is by all of the filter:
    /// so few points that asking about the best of all others would take longer.
    pub(super) checks_every_point: bool,
}

/// Conditions whose points get listed.
pub(super) struct ListedPart {
    /// In the form that is the cheapest to list.
    filter: Filter,
    /// The condition that the fewest points pass, as it is in the filter, and the others in the
    /// form that is the cheapest to list. `None` if the index has no list of the points of any.
    base: Option<(Filter, Option<Filter>)>,
    /// Points expected to pass all of them.
    pub(super) points: usize,
}

/// Conditions the index is asked about for the best candidates.
pub(super) struct AskedPart {
    filter: Filter,
    /// The same in the form that is the cheapest to list, and the bytes of the lists. `None` if some
    /// condition has none.
    lists: Option<(Filter, usize)>,
    /// Conditions on fields.
    fields: usize,
    /// Whether a check reads storage.
    reads_storage: bool,
    /// The share expected to pass of the points that pass the listed conditions.
    pub(super) passing: f64,
}

/// The cheapest split of `filter`, which `expected` of the `points` pass, for a search that looks
/// for `wanted` candidates that pass.
pub(super) fn split_filter(
    estimates: &Estimates<'_, impl PayloadIndexRead>,
    filter: &Filter,
    expected: usize,
    points: usize,
    wanted: usize,
    answers: WideAnswers,
) -> OperationResult<Split> {
    let indexed: AHashSet<PayloadKeyType> = estimates.index.indexed_fields().into_keys().collect();
    // Those in RAM are always listed, and those without a list never are
    let (mut listed, mut asked, mut priced) = (Vec::new(), Vec::new(), Vec::new());
    for part in parts(filter) {
        let alone = filter_of(filter, &[part]);
        let mut fields = 0usize;
        let form = listed_form(estimates, &alone, points)?;
        let reach = reach(estimates, &indexed, &form, &mut fields)?;
        let share = estimates.of(&alone)?.exp.max(1) as f64 / points.max(1) as f64;
        let known = Priced {
            part,
            share: share.min(1.0),
            fields,
            reach,
        };
        match reach {
            Reach::ByPoint => asked.push(known),
            Reach::Listed(_) if !estimates.reads_storage(&alone)? => {
                listed.push(known);
            }
            Reach::Listed(_) => priced.push(known),
        }
    }
    let list_bytes = |part: &Priced| match part.reach {
        Reach::Listed(bytes) => bytes,
        Reach::ByPoint => 0,
    };
    priced.sort_by_key(list_bytes);

    let price = |is_listed: &dyn Fn(usize) -> bool| {
        let left = listed.iter().map(|part| part.share).product::<f64>() * points as f64;
        let mut left = left;
        let mut bytes = 0usize;
        let mut passing: f64 = asked.iter().map(|part| part.share).product();
        let mut fields: usize = asked.iter().map(|part| part.fields.max(1)).sum();
        for (place, part) in priced.iter().enumerate() {
            if is_listed(place) {
                bytes += list_bytes(part);
                left *= part.share;
            } else {
                passing *= part.share;
                fields += part.fields.max(1);
            }
        }
        bytes as f64 + asking(wanted, fields, passing, left)
    };
    let count = priced.len();
    // The parts to list as bits, or the number of the first ones
    let is_listed: Box<dyn Fn(usize) -> bool> = match answers {
        WideAnswers::Listed => Box::new(|_| true),
        WideAnswers::Shortest => Box::new(|place| place == 0),
        WideAnswers::Asked => Box::new(|_| false),
        WideAnswers::Cheapest if count <= MOST_TO_TRY => {
            let best = (0u32..1 << count).rev().min_by(|&a, &b| {
                let price_of = |bits: u32| price(&move |place| bits >> place & 1 == 1);
                price_of(a).total_cmp(&price_of(b))
            });
            let bits = best.unwrap_or(0);
            Box::new(move |place| bits >> place & 1 == 1)
        }
        WideAnswers::Cheapest => {
            let best = (0..=count).rev().min_by(|&a, &b| {
                let price_of = |first: usize| price(&move |place| place < first);
                price_of(a).total_cmp(&price_of(b))
            });
            let first = best.unwrap_or(0);
            Box::new(move |place| place < first)
        }
    };
    let checks_every_point = match answers {
        WideAnswers::Cheapest => {
            let split = price(&is_listed);
            price_of_every_point(estimates, filter)?.is_some_and(|every| every < split)
        }
        WideAnswers::Listed | WideAnswers::Shortest | WideAnswers::Asked => false,
    };
    for (place, part) in priced.into_iter().enumerate() {
        if is_listed(place) {
            listed.push(part);
        } else {
            asked.push(part);
        }
    }

    let listed = if listed.is_empty() {
        None
    } else {
        Some(ListedPart::new(estimates, filter, &listed, points)?)
    };
    let asked = if asked.is_empty() {
        None
    } else {
        let parts: Vec<Part> = asked.iter().map(|part| part.part).collect();
        let mut lists = Some(0usize);
        for part in &asked {
            lists = match part.reach {
                Reach::Listed(bytes) => lists.map(|sum| sum + bytes),
                Reach::ByPoint => None,
            };
        }
        let filter = filter_of(filter, &parts);
        let lists = match lists {
            Some(bytes) => Some((listed_form(estimates, &filter, points)?, bytes)),
            None => None,
        };
        let among = listed.as_ref().map_or(points, |listed| listed.points);
        Some(AskedPart {
            reads_storage: estimates.reads_storage(&filter)?,
            filter,
            lists,
            fields: asked.iter().map(|part| part.fields.max(1)).sum(),
            passing: (expected.max(1) as f64 / among.max(1) as f64).min(1.0),
        })
    };
    Ok(Split {
        listed,
        asked,
        checks_every_point,
    })
}

/// The price of asking about candidates by conditions on `fields`, in bytes read: until `wanted`
/// pass, when the share `passing` of them does, or about all `points` there are.
fn asking(wanted: usize, fields: usize, passing: f64, points: f64) -> f64 {
    let candidates = (expected_to_ask(wanted, passing) as f64).min(points);
    candidates * (fields * READS_PER_CHECK * REQUEST_BYTES) as f64 * ASKING_MARGIN
}

/// The price of the points that pass `filter` when each point of its shortest list is checked by all
/// of it, in bytes read. `None` if none of its conditions has a list.
fn price_of_every_point(
    estimates: &Estimates<'_, impl PayloadIndexRead>,
    filter: &Filter,
) -> OperationResult<Option<f64>> {
    let cardinality = estimates.of(filter)?;
    if !has_list(&cardinality) {
        return Ok(None);
    }
    let mut list = 0u64;
    for PrimaryClause { condition, exp } in &cardinality.primary_clauses {
        let known = match condition {
            PrimaryCondition::Condition(condition) => estimates.index.list_bytes(condition)?,
            PrimaryCondition::Ids(_)
            | PrimaryCondition::HasVector(_)
            | PrimaryCondition::Points(_) => None,
        };
        // Whatever the kind of the list, at most
        list += known.unwrap_or(exp.saturating_mul(PLACE_ENTRY_BYTES) as u64);
    }
    let check = count_conditions(filter) * READS_PER_CHECK * REQUEST_BYTES;
    let checks = estimates.left_to_check(filter)? as f64 * check as f64;
    Ok(Some(list as f64 + checks))
}

/// Conditions of `filter`, those of the filters in it too.
fn count_conditions(filter: &Filter) -> usize {
    conditions(filter)
        .map(|condition| match condition {
            Condition::Filter(filter) => count_conditions(filter),
            Condition::Field(_)
            | Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => 1,
        })
        .sum()
}

/// Whether the index has lists of the points that `cardinality` was estimated from.
fn has_list(cardinality: &CardinalityEstimation) -> bool {
    !cardinality.primary_clauses.is_empty()
        && cardinality
            .primary_clauses
            .iter()
            .all(|PrimaryClause { condition, exp: _ }| match condition {
                PrimaryCondition::Condition(_)
                | PrimaryCondition::Ids(_)
                | PrimaryCondition::Points(_) => true,
                PrimaryCondition::HasVector(_) => false,
            })
}

/// A `part` of `filter` alone, without the braces of a nested filter around it.
fn unwrapped(filter: &Filter, part: Part) -> Filter {
    let condition = match (part, &filter.must) {
        (Part::Must(place), Some(must)) => must.get(place),
        (Part::Must(_), None) | (Part::MustNot(_) | Part::Should | Part::MinShould, _) => None,
    };
    match condition {
        Some(Condition::Filter(inner)) => inner.clone(),
        Some(
            Condition::Field(_)
            | Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_),
        )
        | None => filter_of(filter, &[part]),
    }
}

impl ListedPart {
    fn new(
        estimates: &Estimates<'_, impl PayloadIndexRead>,
        filter: &Filter,
        listed: &[Priced],
        points: usize,
    ) -> OperationResult<Self> {
        let parts: Vec<Part> = listed.iter().map(|part| part.part).collect();
        let whole = filter_of(filter, &parts);
        let mut smallest: Option<&Priced> = None;
        for part in listed {
            if smallest.is_none_or(|smallest| part.share < smallest.share) {
                let alone = estimates.of(&unwrapped(filter, part.part))?;
                if has_list(&alone) {
                    smallest = Some(part);
                }
            }
        }
        let base = match smallest {
            Some(smallest) => {
                let others: Vec<Part> = parts
                    .iter()
                    .copied()
                    .filter(|&part| part != smallest.part)
                    .collect();
                let others = if others.is_empty() {
                    None
                } else {
                    Some(listed_form(estimates, &filter_of(filter, &others), points)?)
                };
                Some((unwrapped(filter, smallest.part), others))
            }
            None => None,
        };
        Ok(Self {
            points: estimates.of(&whole)?.exp,
            filter: listed_form(estimates, &whole, points)?,
            base,
        })
    }

    /// The points that pass, in no order: some may be deleted. `None` if more than `most` pass the
    /// first condition. All `points` of the segment are checked if no condition has a list of its
    /// points, as in a filter that only says what is not wanted.
    pub(super) fn read(
        &self,
        estimates: &Estimates<'_, impl PayloadIndexRead>,
        points: PointOffsetType,
        most: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Option<Vec<PointOffsetType>>> {
        let index = estimates.index;
        let Some((base, others)) = &self.base else {
            let filter = index.filter_context_for_serial_checks(&self.filter)?;
            let all = (0..points).stop_if(is_stopped);
            let passing = all.filter(|&id| filter.check_infallible(id)).collect();
            check_process_stopped(is_stopped)?;
            return Ok(Some(passing));
        };
        let cardinality = estimates.of(base)?;
        let behavior = DeferredBehavior::VisibleOnly;
        let candidates = index.filter_candidates(base, &cardinality, most, is_stopped, behavior)?;
        let (mut points, unchecked) = match candidates {
            Some(FilterCandidates::Matches(points)) => (points, others.as_ref()),
            Some(FilterCandidates::Superset(points)) => (points, Some(&self.filter)),
            None => return Ok(None),
        };
        if let Some(unchecked) = unchecked {
            let filter = index.filter_context_for_serial_checks(unchecked)?;
            points.retain(|&id| filter.check_infallible(id));
        }
        Ok(Some(points))
    }
}

/// Checks any point in RAM by the conditions that were listed.
#[derive(Clone, Copy)]
pub(super) struct Known<'a> {
    listed: Option<&'a OptimizedFilter<'a>>,
    others: Option<&'a OptimizedFilter<'a>>,
    alive: Option<&'a Alive>,
}

impl<'a> Known<'a> {
    /// The points that pass and are not deleted, if they are known all at once.
    pub(super) fn alive(&self) -> Option<&'a Alive> {
        self.alive
    }

    pub(super) fn passes(&self, id: PointOffsetType) -> bool {
        let Self {
            listed,
            others,
            alive: _,
        } = self;
        [listed, others]
            .into_iter()
            .flatten()
            .all(|filter| filter.check_infallible(id))
    }
}

/// The conditions of a filter that is split, ready to be asked.
pub(super) struct SplitFilter<'a, P> {
    index: &'a P,
    split: &'a Split,
    /// Candidates a search looks for.
    wanted: usize,
    /// The conditions to list, once they are.
    listed: OnceCell<OptimizedFilter<'a>>,
    /// The others, once they had to be listed too.
    others: OnceCell<OptimizedFilter<'a>>,
    asked: Option<Asked<'a>>,
    deleted: DeletedPoints<'a>,
    /// The points that pass the conditions to list, and those that pass all, once a search needs them.
    /// `None` inside if some condition has to be checked point by point.
    alive_listed: OnceCell<Option<Alive>>,
    alive_all: OnceCell<Option<Alive>>,
}

/// The points that no search returns.
#[derive(Clone, Copy)]
pub(super) struct DeletedPoints<'a> {
    /// The deleted points, and the points whose vector is.
    pub(super) flags: [&'a BitSlice; 2],
    /// All points of the segment, the deleted ones too.
    pub(super) total_points: usize,
}

/// The conditions to ask about.
pub(super) struct Asked<'a> {
    pub(super) filter: OptimizedFilter<'a>,
    part: &'a AskedPart,
}

impl Asked<'_> {
    /// The share expected to pass of the points that pass the listed conditions.
    pub(super) fn passing(&self) -> f64 {
        self.part.passing
    }

    /// Whether a check reads storage. The conditions of an array do not tell so themselves.
    pub(super) fn reads_storage(&self) -> bool {
        self.part.reads_storage
    }

    /// Whether every condition has a list.
    pub(super) fn can_list(&self) -> bool {
        self.part.lists.is_some()
    }
}

impl<'a, P: PayloadIndexRead> SplitFilter<'a, P> {
    pub(super) fn new(
        index: &'a P,
        split: &'a Split,
        wanted: usize,
        deleted: DeletedPoints<'a>,
    ) -> OperationResult<Self> {
        let asked = match &split.asked {
            Some(part) => Some(Asked {
                filter: index.filter_context(&part.filter)?,
                part,
            }),
            None => None,
        };
        Ok(Self {
            index,
            split,
            wanted,
            listed: OnceCell::new(),
            others: OnceCell::new(),
            asked,
            deleted,
            alive_listed: OnceCell::new(),
            alive_all: OnceCell::new(),
        })
    }

    /// The conditions to ask about, if there are any that no query had to list yet.
    pub(super) fn asked(&self) -> Option<&Asked<'a>> {
        self.asked.as_ref().filter(|_| self.others.get().is_none())
    }

    /// The share expected to pass the conditions to ask about, of the points that pass the others.
    pub(super) fn passing(&self) -> Option<f64> {
        self.split.asked.as_ref().map(|part| part.passing)
    }

    /// Whether it takes less than the lists to ask about candidates once more, now that the share
    /// `passing` of those around the query is known to pass.
    pub(super) fn is_cheaper_to_ask(&self, passing: f64) -> bool {
        let Some(part) = &self.split.asked else {
            return false;
        };
        match &part.lists {
            Some((_, bytes)) => {
                let points = self.split.listed.as_ref().map_or(f64::INFINITY, |listed| {
                    // Not counted yet, only expected
                    listed.points as f64
                });
                passing > 0.0 && asking(self.wanted, part.fields, passing, points) < *bytes as f64
            }
            None => true,
        }
    }

    /// The conditions that are listed from the start; the first call reads their lists.
    pub(super) fn listed(&self) -> OperationResult<Option<Known<'_>>> {
        let Some(part) = &self.split.listed else {
            return Ok(None);
        };
        let listed = Some(self.list(&self.listed, &part.filter)?);
        Ok(Some(Known {
            listed,
            others: None,
            alive: self.alive(&self.alive_listed, [listed, None]),
        }))
    }

    /// Only the conditions to ask about; the first call reads their lists. `None` if there are none,
    /// or if some has no list.
    pub(super) fn others(&self) -> OperationResult<Option<Known<'_>>> {
        let lists = self
            .split
            .asked
            .as_ref()
            .and_then(|part| part.lists.as_ref());
        let Some((filter, _)) = lists else {
            return Ok(None);
        };
        Ok(Some(Known {
            listed: None,
            others: Some(self.list(&self.others, filter)?),
            alive: None,
        }))
    }

    /// All conditions. `None` if some has no list.
    pub(super) fn all(&self) -> OperationResult<Option<Known<'_>>> {
        let listed = self.listed()?;
        if self.split.asked.is_none() {
            return Ok(listed);
        }
        let listed = listed.and_then(|listed| listed.listed);
        Ok(self.others()?.map(|others| Known {
            listed,
            others: others.others,
            alive: self.alive(&self.alive_all, [listed, others.others]),
        }))
    }

    /// The points that pass `filters` and are not deleted. `known` keeps them for the next query.
    fn alive<'b>(
        &self,
        known: &'b OnceCell<Option<Alive>>,
        filters: [Option<&OptimizedFilter<'_>>; 2],
    ) -> Option<&'b Alive> {
        let DeletedPoints {
            flags,
            total_points,
        } = self.deleted;
        known
            .get_or_init(|| Alive::new(filters.into_iter().flatten(), flags, total_points))
            .as_ref()
    }

    fn list<'b>(
        &self,
        known: &'b OnceCell<OptimizedFilter<'a>>,
        filter: &'a Filter,
    ) -> OperationResult<&'b OptimizedFilter<'a>> {
        if let Some(known) = known.get() {
            return Ok(known);
        }
        let read = self.index.filter_context_for_serial_checks(filter)?;
        Ok(known.get_or_init(|| read))
    }
}

/// Whether there is anything to pass in `filter`: every point passes one without conditions.
pub(super) fn has_conditions(filter: &Filter) -> bool {
    !parts(filter).is_empty()
}

/// The parts of `filter`.
fn parts(filter: &Filter) -> Vec<Part> {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let count = |conditions: &Option<Vec<Condition>>| conditions.as_ref().map_or(0, Vec::len);
    let mut parts: Vec<Part> = (0..count(must)).map(Part::Must).collect();
    parts.extend((0..count(must_not)).map(Part::MustNot));
    if count(should) > 0 {
        parts.push(Part::Should);
    }
    if min_should.is_some() {
        parts.push(Part::MinShould);
    }
    parts
}

/// Only these `parts` of `filter`.
fn filter_of(filter: &Filter, parts: &[Part]) -> Filter {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let mut of_parts = Filter {
        should: None,
        min_should: None,
        must: None,
        must_not: None,
    };
    let add = |to: &mut Option<Vec<Condition>>, from: &Option<Vec<Condition>>, place: usize| {
        let condition = from.as_ref().and_then(|conditions| conditions.get(place));
        to.get_or_insert_default().extend(condition.cloned());
    };
    for &part in parts {
        match part {
            Part::Must(place) => add(&mut of_parts.must, must, place),
            Part::MustNot(place) => add(&mut of_parts.must_not, must_not, place),
            Part::Should => of_parts.should.clone_from(should),
            Part::MinShould => of_parts.min_should.clone_from(min_should),
        }
    }
    of_parts
}

/// Every condition of `filter`, not looking into nested filters.
fn conditions(filter: &Filter) -> impl Iterator<Item = &Condition> {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let min_should = min_should.as_ref().map(
        |MinShould {
             conditions,
             min_count: _,
         }| conditions,
    );
    [
        should.as_ref(),
        min_should,
        must.as_ref(),
        must_not.as_ref(),
    ]
    .into_iter()
    .flatten()
    .flatten()
}

/// How the points of `filter` get known. Adds the conditions on fields to `fields`.
fn reach(
    estimates: &Estimates<'_, impl PayloadIndexRead>,
    indexed: &AHashSet<PayloadKeyType>,
    filter: &Filter,
    fields: &mut usize,
) -> OperationResult<Reach> {
    let mut bytes = 0usize;
    for condition in conditions(filter) {
        let of_condition = match condition {
            Condition::Field(condition) => {
                *fields += 1;
                if indexed.contains(&condition.key) {
                    reach_of_field(estimates, condition)?
                } else {
                    Reach::ByPoint
                }
            }
            Condition::Filter(filter) => reach(estimates, indexed, filter, fields)?,
            // An index of such points comes with any other one of the field, in RAM
            Condition::IsEmpty(condition) if indexed.contains(&condition.is_empty.key) => {
                Reach::Listed(0)
            }
            Condition::IsNull(condition) if indexed.contains(&condition.is_null.key) => {
                Reach::Listed(0)
            }
            Condition::IsEmpty(_) | Condition::IsNull(_) => Reach::ByPoint,
            Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => Reach::Listed(0),
            // The external id of every point, or the elements of an array
            Condition::Slice(_) | Condition::Nested(_) => Reach::ByPoint,
        };
        match of_condition {
            Reach::Listed(more) => bytes += more,
            Reach::ByPoint => return Ok(Reach::ByPoint),
        }
    }
    Ok(Reach::Listed(bytes))
}

fn reach_of_field(
    estimates: &Estimates<'_, impl PayloadIndexRead>,
    condition: &FieldCondition,
) -> OperationResult<Reach> {
    let FieldCondition {
        key: _,
        r#match,
        range,
        geo_bounding_box,
        geo_radius,
        geo_polygon,
        values_count,
        is_empty,
        is_null,
    } = condition;
    if values_count.is_some() {
        return Ok(Reach::ByPoint);
    }
    // An index of the field may be of a kind that does not know such conditions
    let cardinality = estimates.of_field(condition)?;
    if !has_list(&cardinality) {
        return Ok(Reach::ByPoint);
    }
    let by_place = geo_bounding_box.is_some() || geo_radius.is_some() || geo_polygon.is_some();
    let entry_bytes = match (r#match, range) {
        (None, None) if by_place => PLACE_ENTRY_BYTES,
        (_, Some(_)) => RANGE_ENTRY_BYTES,
        (Some(_), None) => VALUE_ENTRY_BYTES,
        (None, None) if is_empty.is_some() || is_null.is_some() => return Ok(Reach::Listed(0)),
        (None, None) => return Ok(Reach::ByPoint),
    };
    let bytes = match estimates.index.list_bytes(condition)? {
        Some(bytes) => usize::try_from(bytes).unwrap_or(usize::MAX),
        // As if every point of the list was read with its value
        None => cardinality.exp.saturating_mul(entry_bytes),
    };
    Ok(Reach::Listed(bytes))
}
