use std::collections::HashMap;

use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal};
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, Indexes, PayloadStorageType,
    QuantizationConfig, QuantizationSearchParams, ScalarQuantization, ScalarQuantizationConfig,
    ScalarType, SearchParams, SegmentConfig, VectorDataConfig, VectorStorageType,
};
use shard::query::query_enum::QueryEnum;
use shard::search::{CoreSearchRequest, CoreSearchRequestBatch};
use shard::segment_holder::quantization::ShardQuantization;

use super::*;

fn binary() -> QuantizationConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: None,
            memory: None,
            encoding: None,
            query_encoding: None,
        },
    })
}

fn scalar() -> QuantizationConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    QuantizationConfig::Scalar(ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: None,
            memory: None,
        },
    })
}

fn shard(configs: &[QuantizationConfig]) -> ShardQuantization {
    let mut shard = ShardQuantization::default();
    for config in configs {
        let vector = VectorDataConfig {
            size: 4,
            distance: Distance::Dot,
            storage_type: VectorStorageType::Mmap,
            index: Indexes::Plain {},
            quantization_config: Some(config.clone()),
            multivector_config: None,
            datatype: None,
        };
        shard.add(&SegmentConfig {
            vector_data: HashMap::from([(String::new(), vector)]),
            sparse_vector_data: HashMap::new(),
            payload_storage_type: PayloadStorageType::Mmap,
            id_tracker_memory: None,
        });
    }
    shard
}

fn request(limit: usize, quantization: Option<QuantizationSearchParams>) -> CoreSearchRequest {
    CoreSearchRequest {
        query: QueryEnum::Nearest(NamedQuery::new(
            VectorInternal::from(vec![1.0, 0.0, 0.0, 0.0]),
            DEFAULT_VECTOR_NAME,
        )),
        filter: None,
        params: Some(SearchParams {
            quantization,
            ..SearchParams::default()
        }),
        limit,
        offset: 0,
        with_payload: None,
        with_vector: None,
        score_threshold: None,
    }
}

fn oversampling_of(
    request: CoreSearchRequest,
    shard_quantization: &ShardQuantization,
) -> Option<f64> {
    let batch = CoreSearchRequestBatch {
        searches: vec![request],
    };
    let batch = with_auto_oversampling(&batch, shard_quantization);
    batch.searches[0]
        .params
        .as_ref()
        .and_then(|params| params.quantization)
        .and_then(|quantization| quantization.oversampling)
}

#[test]
fn binary_rescores_top_plus_extra() {
    let shard = shard(&[binary()]);
    // `limit` 10: 150 candidates
    assert_eq!(oversampling_of(request(10, None), &shard), Some(15.0));
    // `limit` 100: 240 candidates
    assert_eq!(oversampling_of(request(100, None), &shard), Some(2.4));
}

#[test]
fn explicit_oversampling_is_kept() {
    let shard = shard(&[binary()]);
    let explicit = QuantizationSearchParams {
        ignore: false,
        rescore: None,
        oversampling: Some(3.0),
    };
    assert_eq!(
        oversampling_of(request(10, Some(explicit)), &shard),
        Some(3.0)
    );
}

#[test]
fn no_rescoring_is_unchanged() {
    // Scalar does not rescore by default
    assert_eq!(
        oversampling_of(request(10, None), &shard(&[scalar()])),
        None
    );
    // Rescoring turned off
    let no_rescore = QuantizationSearchParams {
        ignore: false,
        rescore: Some(false),
        oversampling: None,
    };
    assert_eq!(
        oversampling_of(request(10, Some(no_rescore)), &shard(&[binary()])),
        None,
    );
    // Scalar rescored on request keeps rescoring `limit`
    let rescore = QuantizationSearchParams {
        ignore: false,
        rescore: Some(true),
        oversampling: None,
    };
    assert_eq!(
        oversampling_of(request(10, Some(rescore)), &shard(&[scalar()])),
        None,
    );
}

#[test]
fn mixed_configs_take_the_largest_extra() {
    let shard = shard(&[scalar(), binary()]);
    assert_eq!(oversampling_of(request(10, None), &shard), Some(15.0));
}
