//! gRPC conversions of [`ShardHistory`].

use std::str::FromStr as _;

use api::grpc::qdrant as grpc;
use uuid::Uuid;

use super::{Generation, ShardGenerations, ShardHistory};

impl From<ShardHistory> for grpc::ShardHistory {
    fn from(history: ShardHistory) -> Self {
        let ShardHistory {
            version,
            generations,
        } = history;

        Self {
            version,
            generations: generations
                .as_slice()
                .iter()
                .map(|&Generation { id, start }| grpc::ShardGeneration {
                    id: id.to_string(),
                    start,
                })
                .collect(),
        }
    }
}

/// Checks that the generations, from a peer, are ones a shard could have.
impl TryFrom<grpc::ShardHistory> for ShardHistory {
    type Error = tonic::Status;

    fn try_from(history: grpc::ShardHistory) -> Result<Self, Self::Error> {
        let grpc::ShardHistory {
            version,
            generations,
        } = history;

        let generations = generations
            .into_iter()
            .map(|grpc::ShardGeneration { id, start }| {
                let id = Uuid::from_str(&id).map_err(|err| {
                    tonic::Status::invalid_argument(format!("invalid generation id {id:?}: {err}"))
                })?;
                Ok(Generation { id, start })
            })
            .collect::<Result<Vec<_>, tonic::Status>>()?;

        let generations = ShardGenerations(generations);
        generations.validate().map_err(|err| {
            tonic::Status::invalid_argument(format!("invalid shard generations: {err}"))
        })?;

        Ok(Self {
            version,
            generations,
        })
    }
}
