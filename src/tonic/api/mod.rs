pub mod collections_api;
pub mod collections_internal_api;
pub mod indexing_task_api;
pub mod points_api;
pub mod points_internal_api;
pub mod qdrant_internal_api;
pub mod raft_api;
pub mod snapshots_api;
pub mod storage_read_api;
pub mod telemetry_wrapper;

mod collections_common;
mod query_common;
mod update_common;

use collection::operations::validation;
use tonic::Status;
use validator::Validate;

/// Validate the given request and fail on error.
///
/// Returns validation error on failure.
fn validate(request: &impl Validate) -> Result<(), Status> {
    request.validate().map_err(|ref err| {
        Status::invalid_argument(validation::label_errors("Validation error in body", err))
    })
}

/// Validate the given request. Returns validation error on failure.
fn validate_and_log(request: &impl Validate) {
    if let Err(ref err) = request.validate() {
        validation::warn_validation_errors("Internal gRPC", err);
    }
}

#[cfg(test)]
mod tests {
    use api::grpc::qdrant::RecommendPoints;
    use tonic::Code;
    use validator::Validate;

    use super::*;

    #[derive(Validate, Debug)]
    struct SomeThing {
        #[validate(range(min = 1))]
        pub idx: usize,
    }

    #[derive(Validate, Debug)]
    struct OtherThing {
        #[validate(nested)]
        pub things: Vec<SomeThing>,
    }

    #[test]
    fn test_validation() {
        let bad_config = OtherThing {
            things: vec![SomeThing { idx: 0 }],
        };

        let validation =
            validate(&bad_config).expect_err("validation of bad request payload should fail");
        assert_eq!(validation.code(), Code::InvalidArgument);
        assert_eq!(
            validation.message(),
            "Validation error in body: [things[0].idx: value 0 invalid, must be 1 or larger]"
        )
    }

    #[test]
    fn test_recommend_points_zero_limit_is_invalid_argument() {
        let request = |limit| RecommendPoints {
            collection_name: "test".into(),
            limit,
            ..Default::default()
        };

        let validation = validate(&request(0))
            .expect_err("RecommendPoints with limit 0 should fail gRPC validation");
        assert_eq!(validation.code(), Code::InvalidArgument);
        assert_eq!(
            validation.message(),
            "Validation error in body: [limit: value 0 invalid, must be 1 or larger]"
        );

        validate(&request(1)).expect("RecommendPoints with limit >= 1 should pass gRPC validation");
    }
}
