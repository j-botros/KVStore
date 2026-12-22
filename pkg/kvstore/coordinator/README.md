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
| `shard.go` | `Shard`: this node's copy of one shard. Reads, writes, and who leads |
| `group.go` | Runs the shard's Raft group: disk, messages, applying writes, compacting the log |
| `outbox.go` | Sends Raft messages to one other node |
| `snapshot.go` | Full copies for nodes that are too far behind |
| `command.go` | How a write is stored in the Raft log |
| `shard_router.go` | `ShardRouter`: finds nodes for shards this node does not hold |
| `coordinator_errors.go` | Sentinel errors |

---

## Key Concepts

### Shards

A shard is a key range. The lower bound is inclusive and the **upper bound is exclusive**; an empty bound means no limit. `config.yaml` says which nodes hold a shard. They form a [Raft](../raft/README.md) group and elect one of them as leader. A node keeps a separate storage engine and Raft log for each of its shards.

The node listed as `leader` is the preferred one. It usually wins the first election, and gets the leadership back once it has kept up for ten seconds. This spreads the leaders over the nodes.

### `NodeClient` interface

`coordinator` defines the `NodeClient` interface describing what it needs from other nodes; `NodeClientAdapter` in `interface/grpc` implements it and `main.go` wires them together. Importing `interface/grpc` here would create an import cycle.

---

## Requests

| | This node leads the shard | This node follows it | This node does not hold it |
|---|---|---|---|
| **Read** | local | local; from another node until it has caught up | any node of the shard, round-robin; the next one if it is unavailable |
| **Write** | through the Raft log | passed on to the leader | passed on to the shard's nodes until one of them leads |

**Writes** are confirmed once a majority of the shard's nodes has them on disk and the leader has applied them. With three nodes, one can fail without losing a confirmed write or stopping the shard.

**Reads** come from the local copy, which can be a moment behind the leader's, so a read right after a write can return the old value. A node that is cut off keeps serving what it has.

A request that another node passed on is never passed on again, so nodes that disagree about the leader cannot send it in circles.

If the leader fails, a write waits up to five seconds for a new one. It is only tried again if it was certainly not done. If contact is lost while the leader works on it, the client gets `ErrUncertain`, because trying again could undo a newer write.

---

## Leader election

Followers that hear nothing from the leader for one to two seconds elect a new one. The one with the newest log wins, so no confirmed write is lost. Without a majority of nodes, the shard takes no writes, but its nodes still serve reads.

A node that is stopped on purpose hands its shards to other nodes first (`HandOver`), which clients do not notice.

If a node cannot write to its disk, it pauses and retries every second. Meanwhile another node takes over.

---

## Data on disk

The index of a write in the Raft log is its sequence number in the storage engine. The Raft log is synced for each batch of writes. The engine is not (`ApplyUnsynced`): what a crash undoes there is applied again from the Raft log. `openLog` brings the two together at startup.

The log is compacted down to 32 MiB when it exceeds 64 MiB. A node that is further behind than that gets a full copy of the shard, which replaces its data in one step.

A node whose disk is new, wiped or damaged gets everything from the others before it serves reads or counts towards a majority. A **new cluster needs all of its nodes** to start, because until all have answered, one of them might hold data that the others lost.

Data from before Raft is taken over at the first start: the newest copy wins, and the other nodes get a full copy of it. All nodes have to be upgraded together.

---

## Errors

`interface/http` and `interface/grpc` map these to status codes with `errors.Is`.

| Sentinel | Meaning |
|---|---|
| `ErrNotFound` | The key does not exist |
| `ErrTooLarge` | Key and value together exceed 16 MiB |
| `ErrUnavailable` | No node could serve the request. A write was not done |
| `ErrUncertain` | Contact was lost during a write, so it may or may not have been saved |
| `ErrBusy` | Too many writes are waiting for a majority |
| `ErrRecovering` | This node's copy is not usable yet |
| `ErrUnknownShard` | A peer asked for a shard this node does not hold |
| `ErrNotLeader`, `ErrUnreachable` | Between nodes: the write was not done, and another node may do it |

---

## Testing

Run from the repository root:

```bash
# All coordinator tests
go test ./pkg/kvstore/coordinator -v -count=1

# With the race detector (recommended; every node runs several goroutines)
go test ./pkg/kvstore/coordinator -race -count=1

# Clusters of three nodes that fail in different ways
go test ./pkg/kvstore/coordinator -run TestCluster -v -count=1
```

`cluster_test.go` runs whole clusters in one process, with real storage in temp directories and a network that tests can cut. `routing_test.go` uses `mockNodeClient` in place of other nodes.
