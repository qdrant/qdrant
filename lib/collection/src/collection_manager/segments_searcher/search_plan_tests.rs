//! The rules of [`plan_segment_search`], case by case, as in the table of the module docs.

use std::collections::HashMap;

use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, HnswConfig, Indexes, Memory,
    PayloadStorageType, QuantizationConfig, QuantizationSearchParams, ScalarQuantization,
    ScalarQuantizationConfig, ScalarType, SearchParams, SegmentConfig, TurboQuantBitSize,
    TurboQuantQuantizationConfig, TurboQuantization, VectorDataConfig, VectorStorageType,
};
use shard::search::{BatchSearchParams, SearchType};
use shard::segment_holder::quantization::ShardQuantization;

use super::*;

const SEGMENT: usize = 62_500;
const SHARD: usize = 16 * SEGMENT;
const LIMIT: usize = 100;
const HNSW_EF: usize = 128;

#[derive(Clone, Copy)]
enum Vectors {
    InRam,
    Cold,
}

#[derive(Clone, Copy)]
enum Index {
    Hnsw,
    Plain,
}

fn segment_config(vectors: Vectors, index: Index) -> SegmentConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    let quantization = QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: None,
            memory: None,
            encoding: None,
            query_encoding: None,
        },
    });
    let storage_type = match vectors {
        Vectors::InRam => VectorStorageType::InRamMmap,
        Vectors::Cold => VectorStorageType::Mmap,
    };
    let index = match index {
        Index::Hnsw => Indexes::Hnsw(HnswConfig {
            ef_construct: Some(HNSW_EF),
            ..HnswConfig::default()
        }),
        Index::Plain => Indexes::Plain {},
    };
    let vector = VectorDataConfig {
        size: 4,
        distance: Distance::Dot,
        storage_type,
        index,
        quantization_config: Some(quantization),
        multivector_config: None,
        datatype: None,
    };
    SegmentConfig {
        vector_data: HashMap::from([(String::new(), vector)]),
        sparse_vector_data: HashMap::new(),
        payload_storage_type: PayloadStorageType::Mmap,
        id_tracker_memory: None,
    }
}

fn params(rescore: Option<bool>) -> SearchParams {
    SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore,
            oversampling: Some(2.0),
        }),
        ..SearchParams::default()
    }
}

/// Plans a search of `LIMIT` with `oversampling` 2 that rescores by default (binary), in a
/// shard whose segments all have `config`.
fn plan(
    strategy: RescoringStrategy,
    sampling: Sampling,
    config: &SegmentConfig,
    params: &SearchParams,
    segment_points: usize,
) -> SegmentSearch {
    let mut shard_quantization = ShardQuantization::default();
    shard_quantization.add(config);
    plan_in(
        strategy,
        sampling,
        config,
        params,
        segment_points,
        &shard_quantization,
    )
}

/// Same, in a shard with `shard_quantization`.
fn plan_in(
    strategy: RescoringStrategy,
    sampling: Sampling,
    config: &SegmentConfig,
    params: &SearchParams,
    segment_points: usize,
    shard_quantization: &ShardQuantization,
) -> SegmentSearch {
    let vector_name = String::new();
    let request = BatchSearchParams {
        search_type: SearchType::Nearest,
        vector_name: vector_name.as_str(),
        filter: None,
        with_payload: false.into(),
        with_vector: false.into(),
        top: LIMIT,
        params: Some(params),
    };
    plan_segment_search(&SegmentSearchInput {
        strategy,
        sampling,
        request: &request,
        segment_config: config,
        shard_quantization,
        segment_points,
        total_points: SHARD,
    })
}

#[derive(Debug, PartialEq)]
enum Kind {
    AsRequested,
    RescoreShare,
    Candidates,
}

fn kind(search: &SegmentSearch) -> Kind {
    match search {
        SegmentSearch::AsRequested {
            top: _,
            auto_params: _,
        } => Kind::AsRequested,
        SegmentSearch::RescoreShare { top: _, params: _ } => Kind::RescoreShare,
        SegmentSearch::Candidates { top: _, params: _ } => Kind::Candidates,
    }
}

/// Every row of the table in the module docs.
#[test]
fn every_rule_of_the_table() {
    use RescoringStrategy::{Auto, BySegment, ByShard};
    use Sampling::{Disabled, Enabled};

    let rescoring = params(None);
    let no_rescoring = params(Some(false));
    let in_ram = segment_config(Vectors::InRam, Index::Hnsw);
    let cold = segment_config(Vectors::Cold, Index::Hnsw);
    let in_ram_plain = segment_config(Vectors::InRam, Index::Plain);

    #[rustfmt::skip]
    let cases = [
        // the search does not rescore
        (Auto, Enabled, &in_ram, &no_rescoring, SEGMENT, Kind::AsRequested),
        (ByShard, Enabled, &cold, &no_rescoring, SEGMENT, Kind::AsRequested),
        // the segment holds every point of the shard
        (Auto, Disabled, &cold, &rescoring, SHARD, Kind::AsRequested),
        (ByShard, Enabled, &in_ram, &rescoring, SHARD, Kind::AsRequested),
        // in RAM, sampled, HNSW
        (BySegment, Enabled, &in_ram, &rescoring, SEGMENT, Kind::AsRequested),
        (ByShard, Enabled, &in_ram, &rescoring, SEGMENT, Kind::Candidates),
        (Auto, Enabled, &in_ram, &rescoring, SEGMENT, Kind::RescoreShare),
        // anything else
        (BySegment, Enabled, &cold, &rescoring, SEGMENT, Kind::AsRequested),
        (ByShard, Enabled, &cold, &rescoring, SEGMENT, Kind::Candidates),
        (Auto, Enabled, &cold, &rescoring, SEGMENT, Kind::Candidates),
        (Auto, Disabled, &in_ram, &rescoring, SEGMENT, Kind::Candidates),
        (Auto, Enabled, &in_ram_plain, &rescoring, SEGMENT, Kind::Candidates),
    ];
    for (i, (strategy, sampling, config, params, points, expected)) in cases.into_iter().enumerate()
    {
        let search = plan(strategy, sampling, config, params, points);
        assert_eq!(kind(&search), expected, "case {i}: {search:?}");
    }
}

/// `RescoreShare` returns its share of the limit and rescores its share of
/// `oversampling * limit`, within the beam it searches when it rescores by itself.
#[test]
fn rescore_share_takes_its_share_of_limit_and_candidates() {
    let config = segment_config(Vectors::InRam, Index::Hnsw);
    let search = plan(
        RescoringStrategy::Auto,
        Sampling::Enabled,
        &config,
        &params(None),
        SEGMENT,
    );
    let SegmentSearch::RescoreShare { top, params } = search else {
        panic!("{search:?}");
    };
    let share = sampling_limit(LIMIT, Some(0), SEGMENT, SHARD);
    let candidates = sampling_limit(2 * LIMIT, Some(0), SEGMENT, SHARD);
    assert_eq!(top, share);
    assert!(share < LIMIT && candidates < 2 * LIMIT && candidates > share);
    // The segment rescores floor(oversampling * top)
    let oversampling = params.quantization.unwrap().oversampling.unwrap();
    assert_eq!((oversampling * top as f64) as usize, candidates);
    // Beam: oversampling * the sampled top, which hnsw_ef raises to the whole limit (128 > 100)
    assert_eq!(params.hnsw_ef, Some(2 * LIMIT));
}

/// Candidates of a sampled search: the share of `oversampling * limit`, with rescoring off and
/// the beam of a segment that rescores by itself.
#[test]
fn candidates_take_their_share_of_oversampling_times_limit() {
    let config = segment_config(Vectors::Cold, Index::Hnsw);
    let search = plan(
        RescoringStrategy::ByShard,
        Sampling::Enabled,
        &config,
        &params(None),
        SEGMENT,
    );
    let SegmentSearch::Candidates {
        top,
        params: candidate_params,
    } = search
    else {
        panic!("{search:?}");
    };
    assert_eq!(
        top,
        sampling_limit(2 * LIMIT, Some(HNSW_EF), SEGMENT, SHARD)
    );
    let quantization = candidate_params.quantization.unwrap();
    assert_eq!(quantization.rescore, Some(false));
    assert_eq!(quantization.oversampling, None);
    assert_eq!(candidate_params.hnsw_ef, Some(2 * LIMIT));

    let search = plan(
        RescoringStrategy::ByShard,
        Sampling::Disabled,
        &config,
        &params(None),
        SEGMENT,
    );
    assert_eq!(search.top(), 2 * LIMIT);
}

#[test]
fn empty_segment_returns_nothing() {
    let config = segment_config(Vectors::InRam, Index::Hnsw);
    for strategy in [
        RescoringStrategy::Auto,
        RescoringStrategy::ByShard,
        RescoringStrategy::BySegment,
    ] {
        let search = plan(strategy, Sampling::Enabled, &config, &params(None), 0);
        assert_eq!(search.top(), 0, "{search:?}");
    }
}

#[test]
fn candidate_limit_is_oversampled_top() {
    assert_eq!(candidate_limit(100, None), 100);
    assert_eq!(candidate_limit(100, Some(&params(None))), 200);
    let oversampling = |x| SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: None,
            oversampling: Some(x),
        }),
        ..SearchParams::default()
    };
    assert_eq!(candidate_limit(100, Some(&oversampling(1.0))), 100);
    assert_eq!(candidate_limit(100, Some(&oversampling(0.5))), 100);
    assert_eq!(candidate_limit(100, Some(&oversampling(2.4))), 240);
    assert_eq!(candidate_limit(0, Some(&oversampling(2.4))), 0);
}

/// Segments with different quantization configs rescore their share by themselves, when the
/// search rescores in more than one of them: their quantized scores are on different scales.
#[test]
fn mixed_quantization_rescores_shares_in_segments() {
    use RescoringStrategy::{Auto, BySegment, ByShard};
    use Sampling::{Disabled, Enabled};

    let binary = segment_config(Vectors::Cold, Index::Hnsw);
    let in_ram = segment_config(Vectors::InRam, Index::Hnsw);
    let plain = segment_config(Vectors::Cold, Index::Plain);
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    let scalar_quantization = QuantizationConfig::Scalar(ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: None,
            memory: None,
        },
    });
    let mut scalar = binary.clone();
    for vector in scalar.vector_data.values_mut() {
        vector.quantization_config = Some(scalar_quantization.clone());
    }

    let mut mixed = ShardQuantization::default();
    mixed.add(&binary);
    mixed.add(&scalar);
    // Placement of the original or quantized vectors does not change the scores
    let mut pinned = in_ram.clone();
    for vector in pinned.vector_data.values_mut() {
        if let Some(QuantizationConfig::Binary(binary)) = &mut vector.quantization_config {
            binary.binary.memory = Some(Memory::Pinned);
        }
    }
    let mut same = ShardQuantization::default();
    same.add(&binary);
    same.add(&pinned);

    let rescore_all = params(Some(true));
    let rescore_default = params(None);
    #[rustfmt::skip]
    let cases = [
        // both configs rescore: no candidates, each segment rescores its share
        (ByShard, Enabled, &binary, &rescore_all, &mixed, Kind::RescoreShare),
        (Auto, Enabled, &binary, &rescore_all, &mixed, Kind::RescoreShare),
        (Auto, Enabled, &in_ram, &rescore_all, &mixed, Kind::RescoreShare),
        // no share without sampling or an HNSW index
        (ByShard, Disabled, &binary, &rescore_all, &mixed, Kind::AsRequested),
        (Auto, Disabled, &in_ram, &rescore_all, &mixed, Kind::AsRequested),
        (ByShard, Enabled, &plain, &rescore_all, &mixed, Kind::AsRequested),
        (BySegment, Enabled, &binary, &rescore_all, &mixed, Kind::AsRequested),
        // only binary rescores by default: its candidates are on one scale
        (ByShard, Enabled, &binary, &rescore_default, &mixed, Kind::Candidates),
        (Auto, Enabled, &binary, &rescore_default, &mixed, Kind::Candidates),
        // same config, kept elsewhere
        (ByShard, Enabled, &binary, &rescore_all, &same, Kind::Candidates),
        (Auto, Enabled, &in_ram, &rescore_all, &same, Kind::RescoreShare),
    ];
    for (i, (strategy, sampling, config, params, shard, expected)) in cases.into_iter().enumerate()
    {
        let search = plan_in(strategy, sampling, config, params, SEGMENT, shard);
        assert_eq!(kind(&search), expected, "case {i}: {search:?}");
    }
}

/// Candidates that a shard of `segments` rescores for a search of `limit` under `auto`, without
/// an `oversampling` in the request. Segments that rescore by themselves add up, candidates are
/// cut to one number for the shard.
fn auto_rescored(config: &SegmentConfig, segments: &[usize], limit: usize) -> usize {
    let mut shard_quantization = ShardQuantization::default();
    shard_quantization.add(config);
    let vector_name = String::new();
    let request = BatchSearchParams {
        search_type: SearchType::Nearest,
        vector_name: vector_name.as_str(),
        filter: None,
        with_payload: false.into(),
        with_vector: false.into(),
        top: limit,
        params: None,
    };
    let auto_params = auto_search_params(&request, &shard_quantization);
    let shard_candidates = candidate_limit(limit, auto_params.as_ref());
    let total_points = segments.iter().sum();
    let rescored = segments.iter().map(|&segment_points| {
        let search = plan_segment_search(&SegmentSearchInput {
            strategy: RescoringStrategy::Auto,
            sampling: Sampling::Enabled,
            request: &request,
            segment_config: config,
            shard_quantization: &shard_quantization,
            segment_points,
            total_points,
        });
        match search {
            SegmentSearch::AsRequested { top, auto_params } => {
                Some(candidate_limit(top, auto_params.as_ref()))
            }
            SegmentSearch::RescoreShare { top, params } => {
                assert_eq!(
                    top,
                    sampling_limit(limit, Some(0), segment_points, total_points)
                );
                let candidates = candidate_limit(top, Some(&params));
                assert_eq!(params.hnsw_ef, Some(HNSW_EF.max(candidates)));
                Some(candidates)
            }
            SegmentSearch::Candidates { top, params } => {
                // The segment fetches its share of the candidates that `auto` chose for the
                // shard, not of `limit`, and leaves the rescoring to the shard
                let share =
                    |ef| sampling_limit(shard_candidates, Some(ef), segment_points, total_points);
                assert_eq!(top, share(HNSW_EF));
                assert_eq!(params.hnsw_ef, Some(HNSW_EF.max(share(0))));
                let quantization = params.quantization.unwrap();
                assert_eq!(quantization.rescore, Some(false));
                assert_eq!(quantization.oversampling, None);
                None
            }
        }
    });
    // Plan every segment before adding up: collecting into an `Option` stops at the first `None`
    let rescored: Vec<Option<usize>> = rescored.collect();
    let rescored: Option<Vec<usize>> = rescored.into_iter().collect();
    match rescored {
        Some(rescored) => rescored.into_iter().sum(),
        None => shard_candidates,
    }
}

/// `auto` rescores the same number of candidates in a shard of any number of segments, in RAM
/// or cold, until the padded shares of `limit` alone exceed it.
#[test]
fn auto_rescores_alike_for_any_number_of_segments() {
    let cold_config = segment_config(Vectors::Cold, Index::Hnsw);
    let in_ram_config = segment_config(Vectors::InRam, Index::Hnsw);
    let one: &[usize] = &[SHARD];
    let uneven = &[SHARD / 2, SHARD / 4, SHARD / 8, SHARD / 8];
    let eight = &[SHARD / 8; 8];
    let sixteen = &[SHARD / 16; 16];

    // Binary 1-bit: 4 * limit, at most 500 beyond it
    for (limit, expected) in [(10, 40), (100, 400), (300, 800), (1000, 1500)] {
        for segments in [one, uneven, eight, sixteen] {
            let cold = auto_rescored(&cold_config, segments, limit);
            assert_eq!(cold, expected, "limit {limit}, {segments:?}");

            let in_ram = auto_rescored(&in_ram_config, segments, limit);
            let padded_shares: usize = segments
                .iter()
                .map(|&points| sampling_limit(limit, Some(0), points, SHARD))
                .sum();
            // A small segment may need its padded share while a large one needs its exact share
            assert!(in_ram >= expected, "limit {limit}, {segments:?}: {in_ram}");
            assert!(
                in_ram <= expected.max(padded_shares) * 5 / 4 + segments.len(),
                "limit {limit}, {segments:?}: {in_ram}",
            );
        }
    }
    // The padded shares of a small limit are enough by themselves
    assert_eq!(auto_rescored(&in_ram_config, eight, 10), 64);
}

fn turbo_config(vectors: Vectors, bits: TurboQuantBitSize) -> SegmentConfig {
    let mut config = segment_config(vectors, Index::Hnsw);
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    let quantization = QuantizationConfig::Turbo(TurboQuantization {
        turbo: TurboQuantQuantizationConfig {
            always_ram: None,
            memory: None,
            bits: Some(bits),
        },
    });
    for vector in config.vector_data.values_mut() {
        vector.quantization_config = Some(quantization.clone());
    }
    config
}

/// The numbers of rescored candidates `auto` is tuned to, for TurboQuant.
#[test]
fn auto_rescored_candidates_of_turbo_quant() {
    use TurboQuantBitSize::{Bits1, Bits1_5, Bits2};

    #[rustfmt::skip]
    let cases = [
        // bits, limit, cold, in RAM with 1, 4, 8 and 16 equal segments
        (Bits2,     10,   20, [  20,   40,   64,   96]),
        (Bits2,    100,  200, [ 200,  200,  224,  288]),
        (Bits2,   1000, 1500, [1500, 1500, 1504, 1536]),
        (Bits1_5,   10,   30, [  30,   40,   64,   96]),
        (Bits1_5,  100,  300, [ 300,  300,  304,  304]),
        (Bits1_5, 1000, 1500, [1500, 1500, 1504, 1536]),
        (Bits1,     10,   40, [  40,   40,   64,   96]),
        (Bits1,    100,  400, [ 400,  400,  400,  400]),
        (Bits1,   1000, 1500, [1500, 1500, 1504, 1536]),
    ];
    for (bits, limit, cold, in_ram) in cases {
        for (count, in_ram) in [1, 4, 8, 16].into_iter().zip(in_ram) {
            let segments = vec![SHARD / count; count];
            let case = format!("{bits:?}, limit {limit}, {count} segments");
            let config = turbo_config(Vectors::Cold, bits);
            assert_eq!(
                auto_rescored(&config, &segments, limit),
                cold,
                "cold, {case}"
            );
            let config = turbo_config(Vectors::InRam, bits);
            assert_eq!(
                auto_rescored(&config, &segments, limit),
                in_ram,
                "in RAM, {case}"
            );
        }
    }
}

/// TurboQuant 4 and 8 bits do not rescore by default, and `auto` does not change that.
#[test]
fn auto_does_not_rescore_fine_turbo_quant() {
    for bits in [TurboQuantBitSize::Bits4, TurboQuantBitSize::Bits8] {
        for vectors in [Vectors::Cold, Vectors::InRam] {
            let config = turbo_config(vectors, bits);
            let params = SearchParams::default();
            let search = plan(
                RescoringStrategy::Auto,
                Sampling::Enabled,
                &config,
                &params,
                SEGMENT,
            );
            assert_eq!(
                search,
                SegmentSearch::AsRequested {
                    top: sampling_limit(LIMIT, Some(HNSW_EF), SEGMENT, SHARD),
                    auto_params: None,
                },
            );
        }
    }
}
