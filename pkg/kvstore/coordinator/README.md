# `coordinator` package

The `coordinator` package contains the **core business logic** of the KVStore node. It sits in the middle of the dependency stack — above the storage engine, below the transport layer (HTTP/gRPC).

```
cmd/kvstore/main.go
       │
       ├── interface/http     (HTTP controllers)  ──┐
       ├── interface/grpc     (gRPC server)       ──┤──▶  coordinator  ──▶  storageEngine
       └── kvstore.go         (lifecycle)         ──┘
```

The coordinator layer **never imports** `interface/grpc` or `interface/http`. Transport concerns stay outside; the coordinator only knows about keys, values, and errors.

---

## Files

| File | Purpose |
|---|---|
| `coordinator.go` | `Coordinator`: picks the shard for a key, or passes the request on; `NodeClient` interface |
| `shard.go` | `Shard`: this node's copy of one shard, with its own storage engine |
| `shard_router.go` | `ShardRouter`: finds nodes for shards this node does not hold |
| `replicator.go` | Sends a leader's writes to one follower, in order |
| `recovery.go` | Brings a shard that is behind, empty or damaged up to date |
| `replication_stats.go` | Replication state for metrics and the readiness check |
| `log_entry.go` | `LogEntry`, the unit of replication, and its size limit |
| `coordinator_errors.go` | Sentinel errors |

---

## Key Concepts

### Shards

A shard is a key range. The lower bound is inclusive and the **upper bound is exclusive**; an empty bound means no limit. Each shard has one leader and any number of followers, all fixed in `config.yaml`. A node can lead some shards and follow others, and keeps a separate storage engine for each.

### `NodeClient` interface

`coordinator` defines the `NodeClient` interface describing what it needs from other nodes; `NodeClientAdapter` in `interface/grpc` implements it and `main.go` wires them together. Importing `interface/grpc` here would create an import cycle.

---

## Requests

| | This node leads the shard | This node follows it | This node does not hold it |
|---|---|---|---|
| **Read** | local | local; from the leader while recovering | any node of the shard, round-robin; the next one if it is unavailable |
| **Write** | local, then replicated | passed on to the leader | passed on to the leader |

A write is acknowledged once the **leader** has it. Replication happens afterwards, so a read from a follower can return an older value, and a leader that loses its disk loses writes that no follower had received.

---

## Replication

Every write gets the storage engine's next sequence number. The leader keeps a queue per follower and sends entries in order, retrying until the follower has them. The queue holds at most 10,000 entries or 64 MiB; past that the oldest are dropped and the follower has to recover.

A follower applies an entry only if it directly follows its last one. It ignores entries it already has and starts a recovery if any are missing.

A **term** names one history of a shard's log. Sequence numbers are only comparable within a term, so a leader that lost data starts a new one if a follower may still have writes it lost. Followers on another term take a full copy.

---

## Recovery

`Coordinator.Start` checks every shard at startup, and followers compare themselves with their leader every 5 seconds.

- **Follower** behind, empty, damaged or on another term: copies from the leader. It gets only the missing entries if the leader still has them, otherwise the whole shard. An empty leader never overwrites a follower that has data.
- **Leader** empty or damaged: copies from its most up-to-date follower. It refuses requests with `ErrRecovering` until all followers have answered, or at least one after 10 seconds. Serving earlier could lose the data the followers still have.

A full copy is installed in one step, so a crash in the middle leaves the old data in place.

---

## Errors

`interface/http` and `interface/grpc` map these to status codes with `errors.Is`.

| Sentinel | Meaning |
|---|---|
| `ErrNotFound` | The key does not exist |
| `ErrTooLarge` | Key and value together exceed 16 MiB |
| `ErrUnavailable` | The node responsible for the key cannot be reached |
| `ErrRecovering` | The shard is being recovered |
| `ErrReadOnly` | This node follows the shard and knows no leader to pass the write to |
| `ErrUnknownShard` | A peer asked for a shard this node does not hold |
| `ErrNotLeader`, `ErrWrongShard`, `ErrOutOfSync` | Reasons to refuse a replicated entry |

---

## Testing

Run from the repository root:

```bash
# All coordinator tests
go test ./pkg/kvstore/coordinator -v -count=1

# With the race detector (replication is asynchronous)
go test ./pkg/kvstore/coordinator -race -count=1

# Startup recovery tests only
go test ./pkg/kvstore/coordinator -run TestRecoverIfNeeded -v -count=1

# A single test
go test ./pkg/kvstore/coordinator -run TestRecoverIfNeeded_FollowerRecoversEmptyDisk -v -count=1
```

Tests use `mockNodeClient` (in `coordinator_test.go`) in place of real gRPC peers, backed by a real storage engine in a temp directory.

---

## Not implemented

- **Leader election:** leaders are fixed in the config, so a shard accepts no writes while its leader is down.
- **Quorum writes:** waiting for followers before acknowledging a write.
