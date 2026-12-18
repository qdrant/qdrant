# Collection

Crate, which implements all functions required for operations with a single collection of points.
Points within a collection should share the same payload schema and have same vector size.
So that search requests could be performed over all points of a single collection.

## Structure

### Collection, shard and segment ownership

![Collection, shard and segment ownership](docs/ownership-overview.svg)

A simplified ownership overview on one peer. One replica set is shown; there may be many. The local shard is optional and shown in its normal Local variant; proxy/transfer states are omitted. Arrows mean holds/references, not query execution order or a production deployment. The existing “Collection structure” image remains below.

[Editable source](docs/ownership-overview.yaml) · [Source references and regeneration](docs/ownership-overview.md)

![Collection structure](./docs/collection-struct.mmd.png)

## Update process

![Update process](./docs/update-sequence.mmd.png)

