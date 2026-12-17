//! Quantization configs of the segments of a shard, to tell whether the quantized scores of
//! their rescoring candidates can be compared.
//!
//! The shard cuts the candidates of all segments by quantized score (`SegmentSearch::Candidates`).
//! Quantized scores of different quantization configs are on different scales: binary
//! quantization scores bit agreement, up to the vector dimension, while scalar or TurboQuant
//! approximate the original score. While a quantization config change is being applied,
//! segments of both configs coexist, and the candidates of one config could push out every
//! better candidate of the other before rescoring. Such searches rescore in each segment
//! (see `search_plan`).

use std::time::Duration;

use ahash::AHashMap;
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, ProductQuantization, ProductQuantizationConfig,
    QuantizationConfig, ScalarQuantization, ScalarQuantizationConfig, SegmentConfig,
    TurboQuantQuantizationConfig, TurboQuantization, VectorNameBuf,
};
use shard::search::BatchSearchParams;

use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::operations::types::{CollectionError, CollectionResult};

/// Quantization configs that the non-empty segments of a shard search each vector with.
#[derive(Debug, Default)]
pub(super) struct ShardQuantization {
    /// Distinct configs of each vector, as far as they decide the quantized scores, over the
    /// segments that may rescore a search of the vector
    configs: AHashMap<VectorNameBuf, Vec<QuantizationConfig>>,
}

impl ShardQuantization {
    /// Configs of the segments that hold points.
    pub fn of_segments(segments: &[LockedSegment], timeout: Duration) -> CollectionResult<Self> {
        let mut shard_quantization = Self::default();
        for segment in segments {
            let locked_segment = segment.get();
            let Some(read_segment) = locked_segment.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "search"));
            };
            // An empty segment returns no candidates, whatever its config
            if read_segment.available_point_count_without_deferred() > 0 {
                shard_quantization.add(read_segment.config());
            }
        }
        Ok(shard_quantization)
    }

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
