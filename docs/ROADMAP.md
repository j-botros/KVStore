# Roadmap

Work left to meet the functional requirements and design, grouped into features.
Each feature is one branch and each task is one commit. The branches are stacked:
every branch starts from the one before it, so merge them in order.

Bug numbers (B-n) match the tags in the test suites.

## 1. Per-shard storage engines — `feature/1-per-shard-engines`
- [x] 1.1 Storage engine takes its data directory as a parameter
- [x] 1.2 Coordinator holds a list of shards, each with its own engine, role, range and peers; replication RPCs carry a shard ID
- [x] 1.3 Topology resolves every shard a node belongs to, the cluster config is validated, and `main` opens one engine per shard under `data_dir` (B-6)

## 2. Storage engine durability — `feature/2-engine-durability`
- [x] 2.1 Tombstones hide older values; the empty key survives a flush (B-16, B-17)
- [x] 2.2 WAL replay keeps the first write and cuts off a torn tail (B-I18)
- [x] 2.3 Flushes are serialized and resume after a restart (B-10a, B-14)
- [x] 2.4 Compaction keeps newest data, drops no entries and emits no empty files (B-2, B-10b, B-10c, B-I17)
- [x] 2.5 Manifest plus temp files make flush and compaction crash-safe
- [x] 2.6 Corrupt SSTables are quarantined instead of blocking startup
- [x] 2.7 Deleting a missing key is reported, and the key count is exact (B-7, B-15, B-I15, B-I16)

## 3. Replication log — `feature/3-replication-log`
- [x] 3.1 Engine applies batches of entries at given sequence numbers
- [x] 3.2 Engine replaces all its data with a snapshot, atomically (B-5)
- [x] 3.3 Leader sends through one ordered, retrying queue per follower (B-3)
- [x] 3.4 Shards take their sequence number from the engine, so it survives restarts, and followers drop duplicates (B-4, B-5)
- [x] 3.5 Followers catch up after a gap, and check the sender and key range

## 4. Replica recovery — `feature/4-replica-recovery`
- [x] 4.1 Recovery reads a consistent view without blocking writes, in bounded batches
- [x] 4.2 Replay sends only missing entries when it can; terms detect diverged logs
- [x] 4.3 Nodes serve gRPC before recovering, and replicas catch up while running
- [x] 4.4 Values too large to replicate are refused instead of blocking the queue

## 5. Routing errors and failover — `feature/5-routing-failover`
- [x] 5.1 Errors map to 404, 503 and 504 (B-8, B-I14)
- [x] 5.2 Remote reads fail over to another replica
- [x] 5.3 Forwarded requests have a hop limit
- [x] 5.4 Connections to a restarted or frozen peer recover quickly

## 6. Observability — `feature/6-observability`
- [x] 6.1 Replication lag, total disk usage and key-value size metrics
- [x] 6.2 Structured JSON logs for failures, recovery, flush and compaction
- [x] 6.3 Service info reports the node ID (B-I13)

## 7. Deployment — `feature/7-deployment`
- [x] 7.1 Node identity, data directory and config path from the environment
- [x] 7.2 Graceful shutdown on SIGTERM
- [x] 7.3 `PUT /kv/{key}` and raw reads store binary values unchanged
- [x] 7.4 Dockerfile
- [x] 7.5 Kubernetes manifests

## 8. Bug fixes — `fix/shutdown-and-bloom-filters`
- [x] 8.1 Shutdown no longer cuts off requests on open connections
- [x] 8.2 Bloom filters spare lookups of absent keys the disk read

## 9. Raft core — `feature/9-raft-core`
Raft is written from scratch in `pkg/kvstore/raft`. A write is confirmed once a majority
of the shard's nodes has it.
- [x] 9.1 Consensus state machine: elections, log replication, snapshots, leadership transfer
- [x] 9.2 Simulator that checks Raft's guarantees under random failures

## 10. Raft storage — `feature/10-raft-storage`
- [x] 10.1 Durable Raft log in segment files
- [x] 10.2 The engine can apply entries without its own sync, because the Raft log has them

## 11. Shards on Raft — `feature/11-raft-shards`
- [x] 11.1 Raft messages travel over gRPC
- [x] 11.2 Each shard runs a Raft group, which replaces the replication queue and recovery
- [x] 11.3 Leadership moves before a shutdown and returns to the preferred node
- [x] 11.4 Leader metrics, and integration tests that crash leaders
- [x] 11.5 READMEs, config and manifests describe Raft

## Not planned here
- Adding or removing nodes of a running cluster
- Authentication and TLS between nodes
- Idempotency keys for client writes
