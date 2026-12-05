//! Per-prefetch results of the points returned by a query (`with_prefetch_scores`).
//!
//! Each level of a query that rescores the results of its prefetches records, before rescoring,
//! the score every point had in each of its prefetches, together with the results of that
//! prefetch's own inner prefetches. After rescoring, the recorded results are attached to the
//! points that come out, so the tree of results mirrors the tree of prefetches of the request.

use std::mem;

use ahash::AHashMap;
use segment::types::{PointIdType, PrefetchResult, PrefetchResults, ScoredPoint};

use super::ScoringQuery;

/// Whether points coming out of a query carry a meaningful score.
///
/// Scroll based queries (no query, order-by, sample) give all points a constant score.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceScore {
    /// The score of the points is the value produced by the query.
    Scored,
    /// The points have no meaningful score.
    Unscored,
}

impl SourceScore {
    pub fn from_scoring_query(query: Option<&ScoringQuery>) -> Self {
        match query {
            None | Some(ScoringQuery::OrderBy(_)) | Some(ScoringQuery::Sample(_)) => {
                SourceScore::Unscored
            }
            Some(ScoringQuery::Vector(_))
            | Some(ScoringQuery::Fusion(_))
            | Some(ScoringQuery::Formula(_))
            | Some(ScoringQuery::Mmr(_))
            | Some(ScoringQuery::Text(_)) => SourceScore::Scored,
        }
    }
}

/// Results of the points in each of the sources (prefetches) of one query level.
#[derive(Debug, Default)]
pub struct PrefetchResultsCollector {
    /// One table per source, in the order of the prefetches of the request
    sources: Vec<AHashMap<PointIdType, PrefetchResult>>,
}

impl PrefetchResultsCollector {
    /// Record the results of the points in each source.
    ///
    /// Takes the inner prefetch results out of the source points, so they are not carried
    /// further by the rescoring of this level.
    pub fn collect(sources: &mut [Vec<ScoredPoint>], sources_score: &[SourceScore]) -> Self {
        debug_assert_eq!(sources.len(), sources_score.len());
        let sources = sources
            .iter_mut()
            .enumerate()
            .map(|(idx, points)| {
                let source_score = sources_score
                    .get(idx)
                    .copied()
                    .unwrap_or(SourceScore::Scored);
                let mut table = AHashMap::with_capacity(points.len());
                for point in points.iter_mut() {
                    let score = match source_score {
                        SourceScore::Scored => Some(point.score),
                        SourceScore::Unscored => None,
                    };
                    let result = PrefetchResult {
                        score,
                        prefetch: mem::take(&mut point.prefetch_scores),
                    };
                    // Order-by may return the same point several times, keep the first (best) one
                    table.entry(point.id).or_insert(result);
                }
                table
            })
            .collect();

        Self { sources }
    }

    /// Results of a point in every source, `None` where the point is not in that source.
    pub fn results_for(&self, point_id: PointIdType) -> PrefetchResults {
        self.sources
            .iter()
            .map(|table| table.get(&point_id).cloned())
            .collect()
    }

    /// Attach the recorded results to the points produced by rescoring the sources.
    pub fn attach(&self, points: &mut [ScoredPoint]) {
        for point in points {
            point.prefetch_scores = Some(self.results_for(point.id));
        }
    }
}

#[cfg(test)]
mod tests {
    use segment::types::ExtendedPointId;

    use super::*;

    fn point(id: u64, score: f32, prefetch: Option<PrefetchResults>) -> ScoredPoint {
        ScoredPoint {
            id: ExtendedPointId::from(id),
            version: 0,
            score,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch_scores: prefetch,
        }
    }

    #[test]
    fn test_collect_and_attach() {
        let inner = vec![Some(PrefetchResult {
            score: Some(0.88),
            prefetch: None,
        })];
        let mut sources = vec![
            vec![point(1, 0.55, Some(inner.clone())), point(2, 0.51, None)],
            vec![point(1, 11.3, None), point(3, 9.7, None)],
            vec![point(3, 1.0, None)],
        ];

        let collector = PrefetchResultsCollector::collect(
            &mut sources,
            &[
                SourceScore::Scored,
                SourceScore::Scored,
                SourceScore::Unscored,
            ],
        );

        // inner results are moved out of the sources
        assert!(
            sources
                .iter()
                .flatten()
                .all(|p| p.prefetch_scores.is_none())
        );

        let mut rescored = vec![point(1, 1.0, None), point(3, 0.5, None)];
        collector.attach(&mut rescored);

        assert_eq!(
            rescored[0].prefetch_scores,
            Some(vec![
                Some(PrefetchResult {
                    score: Some(0.55),
                    prefetch: Some(inner),
                }),
                Some(PrefetchResult {
                    score: Some(11.3),
                    prefetch: None,
                }),
                None,
            ])
        );
        assert_eq!(
            rescored[1].prefetch_scores,
            Some(vec![
                None,
                Some(PrefetchResult {
                    score: Some(9.7),
                    prefetch: None,
                }),
                Some(PrefetchResult {
                    score: None,
                    prefetch: None,
                }),
            ])
        );
    }
}
