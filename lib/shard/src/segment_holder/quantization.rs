//! Quantization configs of the segments of a shard, to tell whether the quantized scores of
//! their rescoring candidates can be compared.
//!
//! The shard cuts the candidates of all segments by quantized score (`SegmentSearch::Candidates`).
//! Quantized scores of different quantization configs are on different scales: binary
//! quantization scores bit agreement, up to the vector dimension, while scalar or TurboQuant
//! approximate the original score. While a quantization config change is being applied,
//! segments of both configs coexist, and the candidates of one config could push out every
//! better candidate of the other before rescoring. Such searches rescore in each segment
//! (see the collection's `search_plan`).
//!
//! The [`SegmentHolder`](super::SegmentHolder) keeps the configs of its segments up to date
//! ([`QuantizationCache`]), so that a search reads them without locking any segment.

use std::sync::Arc;

use ahash::AHashMap;
use parking_lot::Mutex;
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, ProductQuantization, ProductQuantizationConfig,
    QuantizationConfig, ScalarQuantization, ScalarQuantizationConfig, SegmentConfig,
    TurboQuantQuantizationConfig, TurboQuantization, VectorNameBuf,
};

use super::SegmentId;
use crate::search::BatchSearchParams;

/// Quantization configs that the segments of a shard search each vector with.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ShardQuantization {
    /// Distinct configs of each vector, as far as they decide the quantized scores, over the
    /// segments that may rescore a search of the vector
    configs: AHashMap<VectorNameBuf, Vec<QuantizationConfig>>,
}

impl ShardQuantization {
    /// Adds the configs of a segment.
    pub fn add(&mut self, segment_config: &SegmentConfig) {
        for (vector_name, vector_config) in &segment_config.vector_data {
            let Some(config) = &vector_config.quantization_config else {
                continue;
            };
            // A graph with inline storage scores with the original vectors: it never returns
            // candidates (see `search_plan::rescores_quantized`)
            if vector_config.check_inline_vectors() == Ok(true) {
                continue;
            }
            let key = scoring_key(config);
            let configs = self.configs.entry(vector_name.clone()).or_default();
            if !configs.contains(&key) {
                configs.push(key);
            }
        }
    }

    /// Adds the configs of other segments.
    fn merge(&mut self, other: &Self) {
        let Self { configs } = other;
        for (vector_name, other_configs) in configs {
            let configs = self.configs.entry(vector_name.clone()).or_default();
            for config in other_configs {
                if !configs.contains(config) {
                    configs.push(config.clone());
                }
            }
        }
    }

    /// Whether the segments that rescore the quantized results of `request` all score them
    /// with the same quantization config, so that their candidates can be compared.
    pub fn rescores_on_one_scale(&self, request: &BatchSearchParams) -> bool {
        let Some(configs) = self.configs.get(request.vector_name) else {
            return true;
        };
        let rescore = request
            .params
            .and_then(|params| params.quantization)
            .and_then(|quantization| quantization.rescore);
        let rescoring_configs = configs
            .iter()
            .filter(|config| rescore.unwrap_or_else(|| config.rescores_by_default()))
            .count();
        rescoring_configs <= 1
    }

    /// Quantization configs that rescore the quantized results of `request` in some segment of
    /// the shard.
    pub fn rescoring_configs<'a>(
        &'a self,
        request: &BatchSearchParams,
    ) -> impl Iterator<Item = &'a QuantizationConfig> + 'a {
        let rescore = request
            .params
            .and_then(|params| params.quantization)
            .and_then(|quantization| quantization.rescore);
        self.configs
            .get(request.vector_name)
            .into_iter()
            .flatten()
            .filter(move |config| rescore.unwrap_or_else(|| config.rescores_by_default()))
    }
}

/// The config without where the quantized vectors are kept: that does not change their scores.
fn scoring_key(config: &QuantizationConfig) -> QuantizationConfig {
    #[expect(
        deprecated,
        reason = "the structs still have the deprecated `always_ram` field"
    )]
    match config {
        QuantizationConfig::Scalar(ScalarQuantization {
            scalar:
                ScalarQuantizationConfig {
                    r#type,
                    quantile,
                    always_ram: _,
                    memory: _,
                },
        }) => QuantizationConfig::Scalar(ScalarQuantization {
            scalar: ScalarQuantizationConfig {
                r#type: *r#type,
                quantile: *quantile,
                always_ram: None,
                memory: None,
            },
        }),
        QuantizationConfig::Product(ProductQuantization {
            product:
                ProductQuantizationConfig {
                    compression,
                    always_ram: _,
                    memory: _,
                },
        }) => QuantizationConfig::Product(ProductQuantization {
            product: ProductQuantizationConfig {
                compression: *compression,
                always_ram: None,
                memory: None,
            },
        }),
        QuantizationConfig::Binary(BinaryQuantization {
            binary:
                BinaryQuantizationConfig {
                    always_ram: _,
                    memory: _,
                    encoding,
                    query_encoding,
                },
        }) => QuantizationConfig::Binary(BinaryQuantization {
            binary: BinaryQuantizationConfig {
                always_ram: None,
                memory: None,
                encoding: *encoding,
                query_encoding: *query_encoding,
            },
        }),
        QuantizationConfig::Turbo(TurboQuantization {
            turbo:
                TurboQuantQuantizationConfig {
                    always_ram: _,
                    memory: _,
                    bits,
                },
        }) => QuantizationConfig::Turbo(TurboQuantization {
            turbo: TurboQuantQuantizationConfig {
                always_ram: None,
                memory: None,
                bits: *bits,
            },
        }),
    }
}

/// [`ShardQuantization`] of the segments of a holder, updated as segments are added, removed,
/// or change their vectors.
#[derive(Debug, Default)]
pub(super) struct QuantizationCache {
    inner: Mutex<CachedQuantization>,
}

#[derive(Debug, Default)]
struct CachedQuantization {
    /// Configs of each segment
    segments: AHashMap<SegmentId, ShardQuantization>,
    /// Configs of all segments
    shard: Arc<ShardQuantization>,
}

impl QuantizationCache {
    /// Sets the configs of a segment, added or changed.
    pub fn set(&self, segment_id: SegmentId, segment_config: &SegmentConfig) {
        let mut segment = ShardQuantization::default();
        segment.add(segment_config);
        let mut inner = self.inner.lock();
        inner.segments.insert(segment_id, segment);
        inner.rebuild();
    }

    /// Forgets the configs of a removed segment.
    pub fn remove(&self, segment_id: SegmentId) {
        let mut inner = self.inner.lock();
        if inner.segments.remove(&segment_id).is_some() {
            inner.rebuild();
        }
    }

    /// Configs of all segments.
    pub fn get(&self) -> Arc<ShardQuantization> {
        self.inner.lock().shard.clone()
    }

    /// Segments the cache holds configs of.
    #[cfg(debug_assertions)]
    pub fn segment_ids(&self) -> Vec<SegmentId> {
        self.inner.lock().segments.keys().copied().collect()
    }

    /// Cached configs of a segment.
    #[cfg(debug_assertions)]
    pub fn segment(&self, segment_id: SegmentId) -> Option<ShardQuantization> {
        self.inner.lock().segments.get(&segment_id).cloned()
    }
}

impl CachedQuantization {
    fn rebuild(&mut self) {
        let mut shard = ShardQuantization::default();
        for segment in self.segments.values() {
            shard.merge(segment);
        }
        self.shard = Arc::new(shard);
    }
}

#[cfg(test)]
#[path = "quantization_tests.rs"]
mod tests;
