// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::sync::atomic::AtomicBool;

use common::ambient;
use common::generic_consts::Random;
use common::sorted_slice::SortedSlice;
use common::types::PointOffsetType;
use common::universal_io::{CachedFs, CachedReadFs, MmapFile, MmapFs, Populate};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rstest::rstest;

use super::ReadOnlyQuantizedVectors;
use crate::common::live_reload::LiveReload;
use crate::data_types::vectors::{QueryVector, VectorRef};
use crate::fixtures::payload_fixtures::random_multi_vector;
use crate::segment_constructor::batched_reader::merge_from_single_source;
use crate::types::{
    BinaryQuantizationConfig, Distance, Memory, MultiVectorConfig, ProductQuantizationConfig,
    QuantizationConfig, ScalarQuantizationConfig, TurboQuantQuantizationConfig, VectorDataConfig,
};
use crate::vector_storage::VectorStorageEnum;
use crate::vector_storage::dense::dense_vector_storage::open_dense_vector_storage;
use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
use crate::vector_storage::multi_dense::volatile_multi_dense_vector_storage::new_volatile_multi_dense_vector_storage;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use crate::vector_storage::vector_storage_base::{VectorStorage, VectorStorageRead};

const DIMS: usize = 32;
const NUM_POINTS: usize = 300;
const DISTANCE: Distance = Distance::Dot;
const SEED: u64 = 0x5eed_dead;

fn build_on_disk_storage(dir: &std::path::Path, rng: &mut StdRng) -> VectorStorageEnum {
    // Fill a volatile storage with random vectors, then copy it into an on-disk
    // (memmap) storage so quantization can pick the mmap backend.
    let _scope = ambient::test_guard();
    let mut raw = new_volatile_dense_vector_storage(DIMS, DISTANCE);
    for id in 0..NUM_POINTS as PointOffsetType {
        let vector: Vec<f32> = (0..DIMS).map(|_| rng.random_range(-1.0..1.0)).collect();
        raw.insert_vector(id, VectorRef::from(vector.as_slice()))
            .unwrap();
    }

    let mut storage = open_dense_vector_storage(dir, DIMS, DISTANCE, Memory::Cold).unwrap();
    merge_from_single_source(&mut storage, &raw, NUM_POINTS as PointOffsetType).unwrap();
    storage
}

fn scalar_config(always_ram: bool) -> QuantizationConfig {
    ScalarQuantizationConfig {
        memory: None,
        r#type: crate::types::ScalarType::Int8,
        quantile: Some(0.99),
        always_ram: Some(always_ram),
    }
    .into()
}

/// Scalar quantization with the `cached` memory placement: mmap-backed data,
/// page cache primed on load.
fn scalar_cached_config() -> QuantizationConfig {
    ScalarQuantizationConfig {
        memory: Some(crate::types::Memory::Cached),
        r#type: crate::types::ScalarType::Int8,
        quantile: Some(0.99),
        always_ram: None,
    }
    .into()
}

fn binary_config(always_ram: bool) -> QuantizationConfig {
    BinaryQuantizationConfig {
        memory: None,
        always_ram: Some(always_ram),
        encoding: None,
        query_encoding: None,
    }
    .into()
}

fn product_config(always_ram: bool) -> QuantizationConfig {
    ProductQuantizationConfig {
        memory: None,
        compression: crate::types::CompressionRatio::X4,
        always_ram: Some(always_ram),
    }
    .into()
}

fn turbo_config(always_ram: bool) -> QuantizationConfig {
    QuantizationConfig::Turbo(crate::types::TurboQuantization {
        turbo: TurboQuantQuantizationConfig {
            memory: None,
            always_ram: Some(always_ram),
            bits: None,
        },
    })
}

/// The read-only [`ReadOnlyQuantizedVectors`] opened over the same on-disk data must
/// produce bit-identical scores to the read-write [`QuantizedVectors`].
#[rstest]
#[case::scalar_mmap(scalar_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::scalar_ram(scalar_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_mmap(binary_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::binary_ram(binary_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::product_mmap(product_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::product_ram(product_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_mmap(turbo_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_ram(turbo_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_chunked(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn read_only_matches_read_write(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let dir = tempfile::Builder::new().prefix("src").tempdir().unwrap();
    let quant_dir = tempfile::Builder::new().prefix("quant").tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);

    let storage = build_on_disk_storage(dir.path(), &mut rng);
    let on_disk = storage.is_cold();

    let rw = QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        on_disk,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    assert_eq!(ro.default_rescoring(), rw.default_rescoring());
    assert_eq!(ro.is_cold(), rw.get_storage().is_cold());

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(7).collect();

    for _ in 0..20 {
        let query_id = rng.random_range(0..NUM_POINTS as PointOffsetType);
        let query = QueryVector::Nearest(storage.get_vector::<Random>(query_id).to_owned());

        let _scope = ambient::test_guard();
        let rw_scorer = rw.raw_scorer(query.clone()).unwrap();
        let ro_scorer = ro.raw_scorer(query).unwrap();

        for &id in &sample {
            assert_eq!(
                rw_scorer.score_point(id),
                ro_scorer.score_point(id),
                "raw_scorer score mismatch at point {id}",
            );
        }

        assert_internal_scorer_eq(&rw, &ro, &sample);
    }
}

/// A read past the stored vectors stands in for a failed object-storage read.
#[rstest]
#[case::scalar_mmap(scalar_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::turbo_chunked(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn score_point_reports_a_failed_read(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let dir = tempfile::Builder::new().prefix("src").tempdir().unwrap();
    let quant_dir = tempfile::Builder::new().prefix("quant").tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);

    let storage = build_on_disk_storage(dir.path(), &mut rng);
    QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();
    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        storage.is_cold(),
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let _scope = ambient::test_guard();
    let query = QueryVector::Nearest(storage.get_vector::<Random>(0).to_owned());
    let scorer = ro.raw_scorer(query).unwrap();
    assert!(scorer.score_point(0).is_ok());
    assert!(
        scorer
            .score_point(NUM_POINTS as PointOffsetType + 8)
            .is_err(),
        "a read past the stored vectors must be an error, not a panic",
    );
}

/// A cold populate override (request-specific load profile) demotes a pinned
/// storage kind to its mmap counterpart over the same flat files: the open
/// must not materialize the data in RAM, and scores must stay bit-identical
/// to the read-write pinned storage.
#[rstest]
#[case::scalar_ram(scalar_config(true))]
#[case::binary_ram(binary_config(true))]
#[case::product_ram(product_config(true))]
#[case::turbo_ram(turbo_config(true))]
fn cold_override_demotes_pinned_to_mmap(#[case] config: QuantizationConfig) {
    let dir = tempfile::Builder::new().prefix("src").tempdir().unwrap();
    let quant_dir = tempfile::Builder::new().prefix("quant").tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);

    let storage = build_on_disk_storage(dir.path(), &mut rng);
    let on_disk = storage.is_cold();

    let rw = QuantizedVectors::create(
        &storage,
        &config,
        QuantizedVectorsStorageType::Immutable,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        on_disk,
        storage.total_vector_count(),
        Some(Populate::No),
    )
    .unwrap()
    .expect("quantization config exists");

    // The pinned (always_ram) config materializes in RAM; the demoted open
    // stays mmap-backed.
    assert!(!rw.get_storage().is_cold());
    assert!(ro.is_cold());

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(7).collect();

    for _ in 0..10 {
        let query_id = rng.random_range(0..NUM_POINTS as PointOffsetType);
        let query = QueryVector::Nearest(storage.get_vector::<Random>(query_id).to_owned());

        let _scope = ambient::test_guard();
        let rw_scorer = rw.raw_scorer(query.clone()).unwrap();
        let ro_scorer = ro.raw_scorer(query).unwrap();

        for &id in &sample {
            assert_eq!(
                rw_scorer.score_point(id),
                ro_scorer.score_point(id),
                "raw_scorer score mismatch at point {id}",
            );
        }

        assert_internal_scorer_eq(&rw, &ro, &sample);
    }
}

fn build_multivector_storage(
    multivector_config: MultiVectorConfig,
    rng: &mut StdRng,
) -> VectorStorageEnum {
    let mut storage = new_volatile_multi_dense_vector_storage(DIMS, DISTANCE, multivector_config);
    for id in 0..NUM_POINTS as PointOffsetType {
        let count = rng.random_range(1..=4);
        let multi = random_multi_vector(rng, DIMS, count);
        storage.insert_vector(id, VectorRef::from(&multi)).unwrap();
    }
    storage
}

/// Same parity check for multi-vector storages, exercising the `*Multi` variants
/// and the [`UniversalRead`]-backed multivector offsets loaders.
#[rstest]
#[case::scalar_multi(scalar_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_multi(binary_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked_multi(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::turbo_chunked_multi(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn read_only_matches_read_write_multivector(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let quant_dir = tempfile::Builder::new()
        .prefix("quant-multi")
        .tempdir()
        .unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);
    let multivector_config = MultiVectorConfig::default();

    let _scope = ambient::test_guard();
    let storage = build_multivector_storage(multivector_config, &mut rng);
    let on_disk = storage.is_cold();

    let rw = QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        Some(&multivector_config),
        on_disk,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(11).collect();

    for _ in 0..10 {
        let query_id = rng.random_range(0..NUM_POINTS as PointOffsetType);
        let query = QueryVector::Nearest(storage.get_vector::<Random>(query_id).to_owned());

        let rw_scorer = rw.raw_scorer(query.clone()).unwrap();
        let ro_scorer = ro.raw_scorer(query).unwrap();

        for &id in &sample {
            assert_eq!(
                rw_scorer.score_point(id),
                ro_scorer.score_point(id),
                "multivector raw_scorer score mismatch at point {id}",
            );
        }
    }
}

/// A read past the stored multi-vectors stands in for a failed object-storage
/// read. These storages score through the in-RAM path, which reads each
/// point's offset and sub-vectors one point at a time.
#[rstest]
#[case::scalar_mmap_multi(scalar_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked_multi(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::turbo_chunked_multi(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn multivector_score_point_reports_a_failed_read(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let quant_dir = tempfile::Builder::new()
        .prefix("quant-multi-err")
        .tempdir()
        .unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);
    let multivector_config = MultiVectorConfig::default();

    let _scope = ambient::test_guard();
    let storage = build_multivector_storage(multivector_config, &mut rng);
    QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();
    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        Some(&multivector_config),
        // Cold, so the scalar storage is mapped rather than loaded into RAM:
        // a read past offsets held in RAM is an index panic, not a failed read.
        true,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let query = QueryVector::Nearest(storage.get_vector::<Random>(0).to_owned());
    let scorer = ro.raw_scorer(query).unwrap();
    assert!(scorer.score_point(0).is_ok());
    assert!(
        scorer
            .score_point(NUM_POINTS as PointOffsetType + 8)
            .is_err(),
        "a read past the stored vectors must be an error, not a panic",
    );
}

/// Build a `CachedFs` over `dir` with the listing snapshot taken, the way the
/// segment open path does before `preopen`, then remove every entry in `dir`
/// after `preopen` ran.
///
/// Merely opening after a `preopen` proves nothing: `CachedFs` falls back to a
/// plain inner open for any path that was never scheduled, so a
/// scheduled-vs-opened path mismatch would still yield correct data. Emptying
/// the directory makes the prefetch pool the *only* possible source: the
/// already-open handles parked in the pool stay readable, while any fallback
/// open hits `NotFound`.
///
fn preopen_and_unlink(
    dir: &std::path::Path,
    quantization_config: &QuantizationConfig,
    multivector: bool,
    on_disk: bool,
) -> CachedFs<MmapFs> {
    // Segment-side config of the quantized vector, as `first_preopen` has it.
    let vector_config = VectorDataConfig {
        size: DIMS,
        distance: DISTANCE,
        storage_type: if on_disk {
            crate::types::VectorStorageType::Mmap
        } else {
            crate::types::VectorStorageType::InRamMmap
        },
        index: crate::types::Indexes::Plain {},
        quantization_config: Some(quantization_config.clone()),
        multivector_config: multivector.then(crate::types::MultiVectorConfig::default),
        datatype: None,
    };

    let mut cached_fs = CachedFs::new(MmapFs, dir).unwrap();
    cached_fs.cache_file_info().unwrap();
    ReadOnlyQuantizedVectors::<MmapFile>::preopen(&cached_fs, dir, &vector_config, None).unwrap();
    futures::executor::block_on(cached_fs.wait_all());

    for entry in fs_err::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            fs_err::remove_dir_all(&path).unwrap();
        } else {
            fs_err::remove_file(&path).unwrap();
        }
    }

    cached_fs
}

/// `preopen` must schedule exactly the files `open` goes on to consume; see
/// [`preopen_and_unlink`]. The cases mirror [`read_only_matches_read_write`]'s
/// full matrix, so every storage kind's file set is covered.
#[rstest]
#[case::scalar_mmap(scalar_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::scalar_ram(scalar_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::scalar_cached(scalar_cached_config(), QuantizedVectorsStorageType::Immutable)]
#[case::binary_mmap(binary_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::binary_ram(binary_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::product_mmap(product_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::product_ram(product_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_mmap(turbo_config(false), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_ram(turbo_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::turbo_chunked(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn preopen_then_open_through_cached_fs(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new().prefix("src").tempdir().unwrap();
    let quant_dir = tempfile::Builder::new().prefix("quant").tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);

    let storage = build_on_disk_storage(dir.path(), &mut rng);
    let on_disk = storage.is_cold();

    let rw = QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let cached_fs = preopen_and_unlink(quant_dir.path(), &config, false, on_disk);

    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &cached_fs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        on_disk,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(7).collect();
    let query = QueryVector::Nearest(storage.get_vector::<Random>(0).to_owned());
    let _scope = ambient::test_guard();
    let rw_scorer = rw.raw_scorer(query.clone()).unwrap();
    let ro_scorer = ro.raw_scorer(query).unwrap();
    for &id in &sample {
        assert_eq!(
            rw_scorer.score_point(id),
            ro_scorer.score_point(id),
            "raw_scorer score mismatch at point {id}",
        );
    }
}

/// [`preopen_then_open_through_cached_fs`], for multi-vector storages — adds
/// the flat and chunked multivector offsets to the file set. The cases mirror
/// [`read_only_matches_read_write_multivector`]'s.
#[rstest]
#[case::scalar_multi(scalar_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_multi(binary_config(true), QuantizedVectorsStorageType::Immutable)]
#[case::binary_chunked_multi(binary_config(false), QuantizedVectorsStorageType::Mutable)]
#[case::turbo_chunked_multi(turbo_config(false), QuantizedVectorsStorageType::Mutable)]
fn preopen_then_open_multivector_through_cached_fs(
    #[case] config: QuantizationConfig,
    #[case] storage_type: QuantizedVectorsStorageType,
) {
    let quant_dir = tempfile::Builder::new()
        .prefix("quant-multi")
        .tempdir()
        .unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);
    let multivector_config = MultiVectorConfig::default();

    let _scope = ambient::test_guard();
    let storage = build_multivector_storage(multivector_config, &mut rng);
    let on_disk = storage.is_cold();

    let rw = QuantizedVectors::create(
        &storage,
        &config,
        storage_type,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let cached_fs = preopen_and_unlink(quant_dir.path(), &config, true, on_disk);

    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &cached_fs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        Some(&multivector_config),
        on_disk,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(11).collect();
    let query = QueryVector::Nearest(storage.get_vector::<Random>(0).to_owned());
    let rw_scorer = rw.raw_scorer(query.clone()).unwrap();
    let ro_scorer = ro.raw_scorer(query).unwrap();
    for &id in &sample {
        assert_eq!(
            rw_scorer.score_point(id),
            ro_scorer.score_point(id),
            "multivector raw_scorer score mismatch at point {id}",
        );
    }
}

fn assert_internal_scorer_eq(
    rw: &QuantizedVectors,
    ro: &ReadOnlyQuantizedVectors<MmapFile>,
    sample: &[PointOffsetType],
) {
    let pivot = sample[0];
    let rw_internal = rw.raw_internal_scorer(pivot);
    let ro_internal = ro.raw_internal_scorer(pivot);

    match (rw_internal, ro_internal) {
        (Ok(rw_scorer), Ok(ro_scorer)) => {
            for &id in sample {
                assert_eq!(
                    rw_scorer.score_point(id),
                    ro_scorer.score_point(id),
                    "raw_internal_scorer score mismatch at point {id}",
                );
            }
        }
        (Err(_), Err(_)) => {}
        _ => panic!("read-only and read-write internal scorer support diverged"),
    }
}

/// `live_reload` on a chunked quantized storage reopens its backing without
/// disturbing the data: scores match before and after. There is no public append
/// API to drive growth here; the chunked reload primitive is covered by
/// `ReadOnlyChunkedVectors`'s own tests.
#[test]
fn live_reload_chunked_preserves_scores() {
    reload_chunked_preserves_scores(false);
}

/// Preload must stage every file the reload opens: after the preload the
/// quantized storage's files are deleted, so the reload can only succeed from
/// the prefetch pool (parked mmap handles keep reading deleted files on unix).
#[test]
fn live_preload_then_reload_chunked_preserves_scores() {
    let _scope = ambient::test_guard();
    reload_chunked_preserves_scores(true);
}

fn reload_chunked_preserves_scores(preload: bool) {
    use common::universal_io::{CachedFs, CachedReadFs};

    let dir = tempfile::Builder::new().prefix("src").tempdir().unwrap();
    let quant_dir = tempfile::Builder::new().prefix("quant").tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);

    let storage = build_on_disk_storage(dir.path(), &mut rng);
    let on_disk = storage.is_cold();

    // Binary quantization with the mutable storage type produces the chunked
    // (appendable) layout — the only one `live_reload` acts on.
    QuantizedVectors::create(
        &storage,
        &binary_config(false),
        QuantizedVectorsStorageType::Mutable,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let mut ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        on_disk,
        storage.total_vector_count(),
        None,
    )
    .unwrap()
    .expect("quantization config exists");

    let sample: Vec<PointOffsetType> = (0..NUM_POINTS as PointOffsetType).step_by(7).collect();
    let query = QueryVector::Nearest(storage.get_vector::<Random>(0).to_owned());

    let before: Vec<_> = {
        let _scope = ambient::test_guard();
        let scorer = ro.raw_scorer(query.clone()).unwrap();
        sample.iter().map(|&id| scorer.score_point(id)).collect()
    };

    let empty = SortedSlice::new(&[]).unwrap();
    if preload {
        let mut cached_fs = CachedFs::new(MmapFs, quant_dir.path()).unwrap();
        cached_fs.cache_file_info().unwrap();
        ro.live_preload(&cached_fs).unwrap();
        futures::executor::block_on(cached_fs.wait_all());

        fs_err::remove_dir_all(quant_dir.path()).unwrap();

        ambient::test(|| ro.live_reload(&cached_fs, &empty, &empty)).unwrap();
    } else {
        ambient::test(|| ro.live_reload(&MmapFs, &empty, &empty)).unwrap();
    }

    let after: Vec<_> = {
        let _scope = ambient::test_guard();
        let scorer = ro.raw_scorer(query).unwrap();
        sample.iter().map(|&id| scorer.score_point(id)).collect()
    };

    assert_eq!(before, after);
}

/// Turn off shared scoring to keep an independent reference to the previous search path.
struct IndependentScoring<'a, Q>(&'a Q);

impl<Q: super::QuantizedVectorsRead> super::QuantizedVectorsRead for IndependentScoring<'_, Q> {
    /// Preserve the wrapped storage's quantization configuration for the reference path.
    fn config(&self) -> &super::QuantizedVectorsConfig {
        self.0.config()
    }
    /// Preserve the wrapped storage's default rescoring policy.
    fn default_rescoring(&self) -> bool {
        self.0.default_rescoring()
    }
    /// Forward independent query scoring without enabling the optional shared batch scorer.
    fn raw_scorer<'a>(
        &'a self,
        query: QueryVector,
    ) -> crate::common::operation_error::OperationResult<
        Box<dyn crate::vector_storage::RawScorer + 'a>,
    > {
        self.0.raw_scorer(query)
    }
    /// Preserve the wrapped storage's internal-scorer support and errors.
    fn raw_internal_scorer<'a>(
        &'a self,
        id: PointOffsetType,
    ) -> Result<Box<dyn crate::vector_storage::RawScorer + 'a>, super::InternalScorerUnsupported>
    {
        self.0.raw_internal_scorer(id)
    }
}

/// Compare shared and independent scans across storage modes, visibility masks and cancellation.
#[rstest]
#[case::mmap(scalar_config(false))]
#[case::ram(scalar_config(true))]
#[case::cached(scalar_cached_config())]
fn scalar_batch_matches_independent_scans(#[case] config: QuantizationConfig) {
    use common::bitvec::BitVec;

    use super::QuantizedVectorsRead;
    use crate::index::hnsw_index::point_scorer::BatchFilteredSearcher;

    let _scope = ambient::test_guard();
    let dir = tempfile::tempdir().unwrap();
    let quant_dir = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(SEED);
    let mut storage = build_on_disk_storage(dir.path(), &mut rng);
    let rw = QuantizedVectors::create(
        &storage,
        &config,
        QuantizedVectorsStorageType::Immutable,
        quant_dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();
    let ro = ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        quant_dir.path(),
        storage.distance(),
        storage.datatype(),
        None,
        storage.is_cold(),
        None,
    )
    .unwrap()
    .unwrap();
    let queries: Vec<_> = (0..17)
        .map(|q| QueryVector::Nearest(storage.get_vector::<Random>(q).to_owned()))
        .collect();
    let refs: Vec<_> = queries.iter().collect();
    if ro.raw_batch_scorer(&refs).is_none() {
        return;
    } // CPU without a blocked SQ8 kernel.
    let mut deleted = BitVec::repeat(false, NUM_POINTS);
    let mut shadowed = BitVec::repeat(false, NUM_POINTS);
    for id in 0..NUM_POINTS {
        deleted.set(id, id % 13 == 0);
        shadowed.set(id, id % 7 == 0);
        if id % 11 == 0 {
            storage.delete_vector(id as PointOffsetType).unwrap();
        }
    }
    let stopped = AtomicBool::new(false);
    /// Check both scan drivers across batch/top-k sizes, then verify cancellation is propagated.
    fn verify<Q: QuantizedVectorsRead>(
        q: &Q,
        storage: &VectorStorageEnum,
        queries: &[&QueryVector],
        deleted: &common::bitvec::BitSlice,
        shadowed: &common::bitvec::BitSlice,
        stopped: &AtomicBool,
    ) {
        let reference = IndependentScoring(q);
        for count in [1, 3, 8, 17] {
            for top in [1, 10, 31, 32, 350] {
                let queries = &queries[..count];
                let expected = BatchFilteredSearcher::new(
                    queries,
                    storage,
                    Some(&reference),
                    None,
                    top,
                    deleted,
                )
                .unwrap()
                .peek_top_iter((0..287).filter(|id| id % 3 == 0), stopped)
                .unwrap();
                let actual =
                    BatchFilteredSearcher::new(queries, storage, Some(q), None, top, deleted)
                        .unwrap()
                        .peek_top_iter((0..287).filter(|id| id % 3 == 0), stopped)
                        .unwrap();
                assert_eq!(actual, expected);
                let expected = BatchFilteredSearcher::new(
                    queries,
                    storage,
                    Some(&reference),
                    None,
                    top,
                    deleted,
                )
                .unwrap()
                .peek_top_visible(Some(287), &BitVec::new(), shadowed, stopped)
                .unwrap();
                let actual =
                    BatchFilteredSearcher::new(queries, storage, Some(q), None, top, deleted)
                        .unwrap()
                        .peek_top_visible(Some(287), &BitVec::new(), shadowed, stopped)
                        .unwrap();
                assert_eq!(actual, expected);
            }
        }
        let stopped = AtomicBool::new(true);
        assert!(
            BatchFilteredSearcher::new(queries, storage, Some(q), None, 10, deleted)
                .unwrap()
                .peek_top_iter(0..NUM_POINTS as PointOffsetType, &stopped)
                .is_err()
        );
        assert!(
            BatchFilteredSearcher::new(queries, storage, Some(q), None, 10, deleted)
                .unwrap()
                .peek_top_visible(None, &BitVec::new(), shadowed, &stopped)
                .is_err()
        );
    }
    verify(&rw, &storage, &refs, &deleted, &shadowed, &stopped);
    verify(&ro, &storage, &refs, &deleted, &shadowed, &stopped);
    // An invalid id exercises the read-only storage's fallible batch read.
    if !matches!(
        ro.get_storage(),
        super::ReadOnlyQuantizedVectorStorage::ScalarMmap(_)
    ) {
        return;
    }
    let mut scorer = ro.raw_batch_scorer(&refs).unwrap();
    assert!(
        scorer
            .score_points(
                &[NUM_POINTS as PointOffsetType + 8],
                &mut vec![0.0; refs.len()]
            )
            .is_err()
    );
}
