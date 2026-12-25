# Collection, shard and segment ownership

A simplified ownership overview on one peer. One replica set is shown; there may be many. The local shard is optional and shown in its normal Local variant; proxy/transfer states are omitted. Arrows mean holds/references, not query execution order or a production deployment. The existing “Collection structure” image is retained in the [collection README](../README.md).

Verified against `75fd53ba58498d83d0429b1ddf36698276c3c6ba` on `dev` (2026-12-02).

- [lib/collection/src/collection/mod.rs:70–76](https://github.com/qdrant/qdrant/blob/75fd53ba58498d83d0429b1ddf36698276c3c6ba/lib/collection/src/collection/mod.rs#L70-L76): Collection owns a shared ShardHolder.
- [lib/collection/src/shards/shard_holder/mod.rs:39–52](https://github.com/qdrant/qdrant/blob/75fd53ba58498d83d0429b1ddf36698276c3c6ba/lib/collection/src/shards/shard_holder/mod.rs#L39-L52): ShardHolder maps IDs to `Arc<ShardReplicaSet>`.
- [lib/collection/src/shards/replica_set/mod.rs:97–107](https://github.com/qdrant/qdrant/blob/75fd53ba58498d83d0429b1ddf36698276c3c6ba/lib/collection/src/shards/replica_set/mod.rs#L97-L107): A replica set has optional local Shard and a vector of RemoteShard.
- [lib/collection/src/shards/shard.rs:50–57](https://github.com/qdrant/qdrant/blob/75fd53ba58498d83d0429b1ddf36698276c3c6ba/lib/collection/src/shards/shard.rs#L50-L57): LocalShard is one Shard variant; proxy variants also exist.
- [lib/collection/src/shards/local_shard/mod.rs:108–120](https://github.com/qdrant/qdrant/blob/75fd53ba58498d83d0429b1ddf36698276c3c6ba/lib/collection/src/shards/local_shard/mod.rs#L108-L120): LocalShard holds segments, RecoverableWal and UpdateHandler.

## Maintenance

Readers use the checked-in SVG; no renderer is required. When the cited structure changes, edit `ownership-overview.yaml`, render and review the SVG at the README display width. Rendering is an optional maintainer step, not part of the application build.

Renderer: iso-topology commit `395a5bb0ea94a4eb42b3bac12eaaff2e03960b5c`. With that version of `isotopo` on `PATH`, run from the repository root:

```sh
cd lib/collection/docs
isotopo render --readable --projection top ownership-overview.yaml out
cp out/topology.svg ownership-overview.svg
```

No network assets or runtime dependency changes.

Prepared with AI assistance by the iso-topology maintainer. This is a contribution proposal, not evidence of adoption or endorsement.
