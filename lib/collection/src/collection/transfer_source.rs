use std::time::Duration;

use futures::future;

use crate::shards::remote_shard::RemoteRecoveryPoint;
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::shard::PeerId;
use crate::shards::transfer::ShardTransferMethod;
use crate::wal_delta::source_rank::SourceRank;

/// How long to wait for a candidate source's recovery point
///
/// `sync_local_state` runs on the consensus thread, so waiting delays consensus.
const SOURCE_RECOVERY_POINT_TIMEOUT: Duration = Duration::from_secs(1);

/// Candidate source of an automatic shard transfer to this peer's replica
#[derive(Debug)]
pub(super) struct TransferSource {
    pub peer_id: PeerId,

    /// Rank of the source, `None` if we didn't rank the sources
    ///
    /// A ranked source answered our recovery point request, which shows that its replica is
    /// available.
    pub rank: Option<SourceRank>,
}

impl TransferSource {
    fn unranked(peer_id: PeerId) -> Self {
        Self {
            peer_id,
            rank: None,
        }
    }
}

/// Order the candidate sources of an automatic transfer to this peer's replica, best first
///
/// For a WAL delta, ask the candidates for their recovery points and tagged records, and sort
/// them by [`SourceRank`]. Ties keep the order of `candidates`. Drop candidates that fail to answer
/// or time out, like candidates that fail a health check: each dead shard then waits at most one
/// timeout per call, however many candidates are down.
///
/// Other methods keep the order of `candidates`, unranked.
pub(super) async fn order_transfer_sources(
    collection_name: &str,
    replica_set: &ShardReplicaSet,
    method: ShardTransferMethod,
    candidates: Vec<PeerId>,
) -> Vec<TransferSource> {
    match method {
        ShardTransferMethod::WalDelta => (),

        ShardTransferMethod::StreamRecords
        | ShardTransferMethod::Snapshot
        | ShardTransferMethod::ReshardingStreamRecords => {
            return candidates
                .into_iter()
                .map(TransferSource::unranked)
                .collect();
        }
    }

    let recovery_point = match replica_set.shard_recovery_point().await {
        Ok(recovery_point) => recovery_point,

        Err(err) => {
            log::debug!(
                "Can't rank WAL delta sources for shard {}:{}, \
                 failed to get the local recovery point: {err}",
                collection_name,
                replica_set.shard_id,
            );

            return candidates
                .into_iter()
                .map(TransferSource::unranked)
                .collect();
        }
    };

    let this_peer_id = replica_set.this_peer_id();

    let responses = future::join_all(candidates.into_iter().map(|peer_id| async move {
        let response = tokio::time::timeout(
            SOURCE_RECOVERY_POINT_TIMEOUT,
            replica_set.remote_shard_recovery_point(peer_id),
        )
        .await;

        (peer_id, response)
    }))
    .await;

    let mut sources: Vec<_> = responses
        .into_iter()
        .filter_map(|(peer_id, response)| {
            let remote_recovery_point = match response {
                Ok(Ok(remote_recovery_point)) => remote_recovery_point,

                Ok(Err(err)) => {
                    log::trace!("Failed to get recovery point from peer {peer_id}: {err}");
                    return None;
                }

                Err(_elapsed) => {
                    log::trace!("Timed out getting recovery point from peer {peer_id}");
                    return None;
                }
            };

            let RemoteRecoveryPoint {
                recovery_point: source_clocks,
                tagged_records,
            } = remote_recovery_point;

            let rank = SourceRank::new(&recovery_point, &source_clocks, tagged_records);

            Some(TransferSource {
                peer_id,
                rank: Some(rank),
            })
        })
        .collect();

    // Stable sort, so ties keep the order of the candidates
    sources.sort_by_key(|source| source.rank.as_ref().map(SourceRank::sort_key));

    log::debug!(
        "Ranked transfer sources for shard {}:{} on peer {this_peer_id}: {sources:?}",
        collection_name,
        replica_set.shard_id,
    );

    sources
}
