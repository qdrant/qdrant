use segment::types;

use crate::grpc::qdrant::HnswBuildDatatype;

impl From<types::HnswBuildDatatype> for HnswBuildDatatype {
    fn from(build_datatype: types::HnswBuildDatatype) -> Self {
        match build_datatype {
            types::HnswBuildDatatype::Float32 => HnswBuildDatatype::Float32,
            types::HnswBuildDatatype::Turbo8 => HnswBuildDatatype::Turbo8,
            types::HnswBuildDatatype::Int8 => HnswBuildDatatype::Int8,
        }
    }
}

/// Convert an optional proto `HnswBuildDatatype` value into the segment one. The `Unknown`
/// sentinel and invalid values map to `None`, the default, as for the memory placement.
pub fn convert_hnsw_build_datatype_from_proto_lossy(
    build_datatype: Option<i32>,
) -> Option<types::HnswBuildDatatype> {
    match HnswBuildDatatype::try_from(build_datatype?).ok()? {
        HnswBuildDatatype::Unknown => None,
        HnswBuildDatatype::Float32 => Some(types::HnswBuildDatatype::Float32),
        HnswBuildDatatype::Turbo8 => Some(types::HnswBuildDatatype::Turbo8),
        HnswBuildDatatype::Int8 => Some(types::HnswBuildDatatype::Int8),
    }
}

/// Convert an optional segment `HnswBuildDatatype` into the proto enum value.
pub fn convert_hnsw_build_datatype_to_proto(
    build_datatype: Option<types::HnswBuildDatatype>,
) -> Option<i32> {
    build_datatype.map(|build_datatype| HnswBuildDatatype::from(build_datatype) as i32)
}

#[cfg(test)]
mod tests {
    use segment::types::HnswBuildDatatype;

    use super::*;

    #[test]
    fn proto_round_trip() {
        for value in [
            HnswBuildDatatype::Float32,
            HnswBuildDatatype::Turbo8,
            HnswBuildDatatype::Int8,
        ] {
            let proto = convert_hnsw_build_datatype_to_proto(Some(value));
            assert_eq!(
                convert_hnsw_build_datatype_from_proto_lossy(proto),
                Some(value)
            );
        }
        assert_eq!(convert_hnsw_build_datatype_from_proto_lossy(None), None);
        // `Unknown`
        assert_eq!(convert_hnsw_build_datatype_from_proto_lossy(Some(0)), None);
        // Not a value of the enum
        assert_eq!(convert_hnsw_build_datatype_from_proto_lossy(Some(99)), None);
    }
}
