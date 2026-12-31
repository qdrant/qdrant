//! Per-prefetch results of the points returned by a query (`with_prefetch_scores`).
//!
//! Each level of a query that rescores the results of its prefetches records, before rescoring,
//! the score every point had in each of its prefetches, together with the results of that
//! prefetch's own inner prefetches. After rescoring, the recorded results are attached to the
//! points that come out, so the tree of results mirrors the tree of prefetches of the request.

use std::mem;

use ahash::AHashMap;
use segment::types::{PointIdType, PrefetchResult, PrefetchResults, ScoredPoint, ShardKey};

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
    sources: Vec<AHashMap<(Option<ShardKey>, PointIdType), PrefetchResult>>,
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
                        prefetch: mem::take(&mut point.prefetch),
                    };
                    // Order-by may return the same point several times, keep the first (best) one
                    table
                        .entry((point.shard_key.clone(), point.id))
                        .or_insert(result);
                }
                table
            })
            .collect();

        Self { sources }
    }

    /// Results of a point in every source, `None` where the point is not in that source.
    pub fn results_for(&self, point: &ScoredPoint) -> PrefetchResults {
        let key = (point.shard_key.clone(), point.id);
        self.sources
            .iter()
            .map(|table| table.get(&key).cloned())
            .collect()
    }

    /// Attach the recorded results to the points produced by rescoring the sources.
    pub fn attach(&self, points: &mut [ScoredPoint]) {
        for point in points {
            let prefetch = self.results_for(point);
            point.prefetch = Some(prefetch);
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
            prefetch,
        }
    }

    #[test]
    fn test_collect_keeps_same_id_across_shard_keys() {
        let mut point_x = point(1, 0.5, None);
        point_x.shard_key = Some("x".into());
        let mut point_y = point(1, 0.7, None);
        point_y.shard_key = Some("y".into());

        let mut sources = vec![vec![point_x.clone()], vec![point_y.clone()]];
        let collector = PrefetchResultsCollector::collect(
            &mut sources,
            &[SourceScore::Scored, SourceScore::Scored],
        );

        let mut rescored = vec![point_x, point_y];
        collector.attach(&mut rescored);

        let prefetch_x = rescored[0].prefetch.as_ref().unwrap();
        assert_eq!(prefetch_x[0].as_ref().unwrap().score, Some(0.5));
        assert!(prefetch_x[1].is_none());

        let prefetch_y = rescored[1].prefetch.as_ref().unwrap();
        assert!(prefetch_y[0].is_none());
        assert_eq!(prefetch_y[1].as_ref().unwrap().score, Some(0.7));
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
        assert!(sources.iter().flatten().all(|p| p.prefetch.is_none()));

        let mut rescored = vec![point(1, 1.0, None), point(3, 0.5, None)];
        collector.attach(&mut rescored);

        assert_eq!(
            rescored[0].prefetch,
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
            rescored[1].prefetch,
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
