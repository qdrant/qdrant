//! Loading quantized vectors must reject vectors quantized for another dimension than the vector
//! storage has, such as from a crafted snapshot. Queries are checked against the dimension of the
//! vector storage, while scoring reads as many query elements as the quantized vectors hold.

// Deprecated `always_ram` fields must still be set in struct literals
#![allow(deprecated)]

use std::path::Path;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, MmapFs};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rstest::rstest;

use super::{QuantizedVectors, QuantizedVectorsStorageType, ReadOnlyQuantizedVectors};
use crate::common::operation_error::OperationError;
use crate::data_types::vectors::VectorRef;
use crate::fixtures::payload_fixtures::random_vector;
use crate::types::{
    BinaryQuantizationConfig, CompressionRatio, Distance, ProductQuantizationConfig,
    QuantizationConfig, ScalarQuantizationConfig, ScalarType, TurboQuantQuantizationConfig,
    TurboQuantization,
};
use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
use crate::vector_storage::{VectorStorage, VectorStorageEnum, VectorStorageRead};

const DIMS: usize = 16;
const NUM_POINTS: usize = 100;
const SEED: u64 = 0xd1_5eed;

#[derive(Clone, Copy, Debug)]
enum Method {
    Scalar,
    Product,
    Binary,
    Turbo,
}

fn config(method: Method) -> QuantizationConfig {
    match method {
        Method::Scalar => ScalarQuantizationConfig {
            memory: None,
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: None,
        }
        .into(),
        Method::Product => ProductQuantizationConfig {
            memory: None,
            compression: CompressionRatio::X4,
            always_ram: None,
        }
        .into(),
        Method::Binary => BinaryQuantizationConfig {
            memory: None,
            always_ram: None,
            encoding: None,
            query_encoding: None,
        }
        .into(),
        Method::Turbo => QuantizationConfig::Turbo(TurboQuantization {
            turbo: TurboQuantQuantizationConfig {
                memory: None,
                always_ram: None,
                bits: None,
            },
        }),
    }
}

fn build_storage() -> VectorStorageEnum {
    let mut rng = StdRng::seed_from_u64(SEED);
    let mut storage = new_volatile_dense_vector_storage(DIMS, Distance::Dot);
    for id in 0..NUM_POINTS as PointOffsetType {
        let vector = random_vector(&mut rng, DIMS);
        storage
            .insert_vector(id, VectorRef::from(vector.as_slice()))
            .unwrap();
    }
    storage
}

fn create(storage: &VectorStorageEnum, config: &QuantizationConfig, path: &Path) {
    QuantizedVectors::create(
        storage,
        config,
        QuantizedVectorsStorageType::Immutable,
        path,
        1,
        &AtomicBool::new(false),
    )
    .unwrap();
}

fn load(
    storage: &VectorStorageEnum,
    config: &QuantizationConfig,
    vector_dim: usize,
    path: &Path,
) -> Result<QuantizedVectors, OperationError> {
    QuantizedVectors::load(config, storage, vector_dim, path, &AtomicBool::new(false))
        .map(|quantized| quantized.expect("quantization config exists"))
}

fn open_read_only(
    storage: &VectorStorageEnum,
    vector_dim: usize,
    path: &Path,
) -> Result<ReadOnlyQuantizedVectors<MmapFile>, OperationError> {
    ReadOnlyQuantizedVectors::<MmapFile>::open(
        &MmapFs,
        path,
        storage.distance(),
        storage.datatype(),
        vector_dim,
        None,
        storage.is_cold(),
        storage.total_vector_count(),
        None,
    )
    .map(|quantized| quantized.expect("quantization config exists"))
}

fn assert_inconsistent_storage<T>(result: Result<T, OperationError>, context: &str) {
    let Err(err) = result else {
        panic!("{context}: loaded quantized vectors of another dimension");
    };
    assert!(
        matches!(err, OperationError::InconsistentStorage { .. }),
        "{context}: unexpected error {err}",
    );
}

#[rstest]
fn load_rejects_other_dimension(
    #[values(Method::Scalar, Method::Product, Method::Binary, Method::Turbo)] method: Method,
) {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new()
        .prefix("quant-dim")
        .tempdir()
        .unwrap();
    let storage = build_storage();
    let config = config(method);
    create(&storage, &config, dir.path());

    // Quantized vectors of the storage's own dimension load
    load(&storage, &config, DIMS, dir.path()).unwrap();
    open_read_only(&storage, DIMS, dir.path()).unwrap();

    for vector_dim in [DIMS / 2, DIMS * 2] {
        let context = format!("{method:?}, vector storage dimension {vector_dim}");
        assert_inconsistent_storage(load(&storage, &config, vector_dim, dir.path()), &context);
        assert_inconsistent_storage(open_read_only(&storage, vector_dim, dir.path()), &context);
    }
}

/// The crafted snapshot from the advisory: scalar quantized vectors of the storage rewritten for a
/// larger dimension, consistently across the config, the metadata and the data. The data still
/// matches the metadata, so only the check against the vector storage dimension catches it.
#[test]
fn load_rejects_consistently_inflated_scalar_quantization() {
    const INFLATED_DIMS: usize = 1024;

    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new()
        .prefix("quant-dim-inflated")
        .tempdir()
        .unwrap();
    let path = dir.path();
    let storage = build_storage();
    let config = config(Method::Scalar);
    create(&storage, &config, path);

    let set_dim = |json_path: &Path, set: &dyn Fn(&mut serde_json::Value)| {
        let mut json: serde_json::Value =
            serde_json::from_str(&fs_err::read_to_string(json_path).unwrap()).unwrap();
        set(&mut json);
        fs_err::write(json_path, serde_json::to_string(&json).unwrap()).unwrap();
    };
    set_dim(&QuantizedVectors::get_config_path(path), &|config| {
        config["vector_parameters"]["dim"] = INFLATED_DIMS.into();
    });
    set_dim(&QuantizedVectors::get_meta_path(path), &|meta| {
        assert_eq!(meta["actual_dim"].as_u64(), Some(DIMS as u64));
        meta["actual_dim"] = INFLATED_DIMS.into();
        meta["vector_parameters"]["dim"] = INFLATED_DIMS.into();
    });

    // Each record is a 4 byte offset followed by `actual_dim` codes, pad the codes with zeros
    let data_path = QuantizedVectors::get_data_path(path, QuantizedVectorsStorageType::Immutable);
    let data = fs_err::read(&data_path).unwrap();
    let record_size = size_of::<f32>() + DIMS;
    assert_eq!(data.len(), NUM_POINTS * record_size);
    let inflated: Vec<u8> = data
        .chunks_exact(record_size)
        .flat_map(|record| {
            let mut record = record.to_vec();
            record.resize(size_of::<f32>() + INFLATED_DIMS, 0);
            record
        })
        .collect();
    fs_err::write(&data_path, inflated).unwrap();

    assert_inconsistent_storage(load(&storage, &config, DIMS, path), "load");
    assert_inconsistent_storage(open_read_only(&storage, DIMS, path), "read-only open");
}
