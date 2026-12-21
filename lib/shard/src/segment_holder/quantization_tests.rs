//! The holder keeps the quantization configs of its segments up to date.

use segment::segment::Segment;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, Memory, QuantizationConfig,
    QuantizationSearchParams, ScalarQuantization, ScalarQuantizationConfig, ScalarType,
    SearchParams,
};
use tempfile::Builder;

use super::*;
use crate::operations::vector_name_ops::{DeleteVectorName, VectorNameOperations};
use crate::search::SearchType;
use crate::segment_holder::SegmentHolder;
use crate::update::process_vector_name_operation;

fn binary(memory: Option<Memory>) -> QuantizationConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: None,
            memory,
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

/// Segment whose default vector has `quantization` in its config.
fn segment(path: &std::path::Path, quantization: Option<QuantizationConfig>) -> Segment {
    let mut segment = build_simple_segment(path, 4, Distance::Dot).unwrap();
    for vector_config in segment.segment_config.vector_data.values_mut() {
        vector_config.quantization_config = quantization.clone();
    }
    segment
}

/// Whether a search of the default vector that rescores in every quantized segment compares
/// candidates of one quantization config only.
fn on_one_scale(holder: &SegmentHolder) -> bool {
    let params = SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: Some(true),
            oversampling: None,
        }),
        ..SearchParams::default()
    };
    let request = BatchSearchParams {
        search_type: SearchType::Nearest,
        vector_name: "",
        filter: None,
        with_payload: false.into(),
        with_vector: false.into(),
        top: 10,
        params: Some(&params),
    };
    holder.quantization().rescores_on_one_scale(&request)
}

#[test]
fn holder_follows_added_removed_and_replaced_segments() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut holder = SegmentHolder::default();
    assert!(on_one_scale(&holder));

    let binary_id = holder.add_new(segment(dir.path(), Some(binary(None))));
    holder.add_new(segment(dir.path(), None));
    // Where the quantized vectors are kept does not change their scores
    holder.add_new(segment(dir.path(), Some(binary(Some(Memory::Pinned)))));
    assert!(on_one_scale(&holder));

    let scalar_id = holder.add_new(segment(dir.path(), Some(scalar())));
    assert!(!on_one_scale(&holder));

    holder.remove(&[scalar_id]);
    assert!(on_one_scale(&holder));

    // As when the optimizer rebuilds a segment with the new config
    let (scalar_id, _) = holder.swap_new(segment(dir.path(), Some(scalar())), &[]);
    assert!(!on_one_scale(&holder));
    holder
        .replace(scalar_id, segment(dir.path(), Some(binary(None))))
        .unwrap();
    assert!(on_one_scale(&holder));

    holder
        .replace(binary_id, segment(dir.path(), Some(scalar())))
        .unwrap();
    assert!(!on_one_scale(&holder));
}

#[test]
fn holder_follows_deleted_vectors() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut holder = SegmentHolder::default();
    holder.add_new(segment(dir.path(), Some(binary(None))));
    holder.add_new(segment(dir.path(), Some(scalar())));
    assert!(!on_one_scale(&holder));

    let delete = VectorNameOperations::DeleteVectorName(DeleteVectorName {
        vector_name: String::new(),
    });
    process_vector_name_operation(&holder, 1, &delete).unwrap();
    assert!(on_one_scale(&holder));
}

/// Debug builds check the cache when it is read: a config changed in place without
/// `refresh_quantization` is caught.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "is stale")]
fn debug_check_catches_a_config_changed_without_refresh() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let mut holder = SegmentHolder::default();
    holder.add_new(segment(dir.path(), Some(binary(None))));
    holder
        .apply_segments(|write_segment| {
            write_segment.with_upgraded(|segment| segment.delete_vector_name(1, ""))
        })
        .unwrap();
    holder.quantization();
}
