//! gRPC conversions of [`ShardGenerationsInfo`].

use std::str::FromStr as _;

use api::grpc::qdrant as grpc;
use uuid::Uuid;

use super::{Generation, GenerationId, ShardGenerations, ShardGenerationsInfo};

impl From<ShardGenerationsInfo> for grpc::ShardGenerationsInfo {
    fn from(info: ShardGenerationsInfo) -> Self {
        let ShardGenerationsInfo {
            version,
            generations,
        } = info;

        Self {
            version,
            generations: Vec::from(generations)
                .into_iter()
                .map(|Generation { id, start }| grpc::ShardGeneration {
                    id: id.as_uuid().to_string(),
                    start,
                })
                .collect(),
        }
    }
}

/// Checks that the generations, from a peer, are ones a shard could have.
impl TryFrom<grpc::ShardGenerationsInfo> for ShardGenerationsInfo {
    type Error = tonic::Status;

    fn try_from(info: grpc::ShardGenerationsInfo) -> Result<Self, Self::Error> {
        let grpc::ShardGenerationsInfo {
            version,
            generations,
        } = info;

        let generations = generations
            .into_iter()
            .map(|grpc::ShardGeneration { id, start }| {
                let id = Uuid::from_str(&id).map_err(|err| {
                    tonic::Status::invalid_argument(format!("invalid generation id {id:?}: {err}"))
                })?;
                Ok(Generation {
                    id: GenerationId::from(id),
                    start,
                })
            })
            .collect::<Result<Vec<_>, tonic::Status>>()?;

        let generations = ShardGenerations::try_from(generations).map_err(|err| {
            tonic::Status::invalid_argument(format!("invalid shard generations: {err}"))
        })?;

        Ok(Self {
            version,
            generations,
        })
    }
}
