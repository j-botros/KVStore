# KVStore

KVStore is a distributed, high-performance Key-Value store written in Go. It is built on top of a custom **Log-Structured Merge (LSM) Tree** storage engine designed for high write throughput and efficient reads. 

## Features

- **LSM-Tree Storage Engine:**
  - **Memtable:** Fast in-memory writes and reads using a probabilistic skip list.
  - **Write-Ahead Log (WAL):** Ensures durability; data is appended to the WAL before being applied to the memtable to prevent data loss on crashes.
  - **SSTables (Sorted String Tables):** Immutable on-disk files. Includes CRC32 checksums for data integrity and Bloom Filters for fast point-lookup queries.
  - **Background Operations:** Concurrent memtable flushing and automatic leveled compaction.
- **RESTful API:** Exposes endpoints to `GET`, `POST`, `PUT`, and `DELETE` key-value pairs. Any node accepts any request and passes it on if needed.
- **Sharding and Replication:** Keys are split into ranges. Each shard has its own storage engine on each of its nodes. They elect a leader with [Raft](pkg/kvstore/raft/README.md), written from scratch, and confirm a write once a majority of them has it. With three nodes, one can crash or lose its disk without losing confirmed writes, and another takes over as leader within about two seconds.
- **Observability:** Prometheus metrics (`/metrics`), health checks (`/healthz`, `/readyz`) and JSON logs.

Reads are served by any node and can be a moment out of date. See [`docs/ROADMAP.md`](docs/ROADMAP.md) for what is done and what is not planned.

## Architecture

The system is divided into four layers:

1. **Storage Engine (`pkg/kvstore/storageEngine`)**: The core of the database. It handles the lifecycle of data from the WAL to the Memtable, and eventually flushes data to leveled SSTables. It handles all compaction and background I/O operations safely using atomic variables and read-write mutexes.
2. **Raft (`pkg/kvstore/raft`)**: Elects leaders and keeps the logs of a shard's nodes identical.
3. **Coordinator (`pkg/kvstore/coordinator`)**: Routes each key to its shard, and runs a Raft group for each.
4. **Server (`cmd/kvstore`, `pkg/kvstore/interface`)**: The HTTP and gRPC servers, configuration and observability.

## Configuration

The server reads `config.yaml`:

- **Server:** ports, request timeouts, and `data_dir`, where each shard gets its own directory.
- **Storage Tuning:** `memtable_size_mb`, `sst_size_mb`, `level0_max_size_mb`, `level_size_multiplier`.
- **Cluster & Sharding:** Define gRPC node addresses, shard key ranges (e.g., `A` to `H`), and the nodes that hold each shard. `leader` is the node that should lead it when it can; `followers` are the others.

These environment variables override the file, so that all nodes can share one:

| Variable | Meaning |
|---|---|
| `CONFIG_PATH` | config file to read (default: `config.yaml` in the working directory) |
| `NODE_ID` | this node's ID, one of `cluster.nodes` |
| `DATA_DIR` | data directory |

## Getting Started

### Building

```bash
# Build the KVStore binary
go build -o kvstore ./cmd/kvstore
```

### Running

The repository's `config.yaml` describes a three-node cluster whose host names only resolve in Kubernetes. To try the server on its own, use a config with one node:

```bash
cat > /tmp/kvstore-local.yaml <<'EOF'
server:
  node_id: local
  http_port: 8080
  grpc_port: 9090
  data_dir: ./data
  timeouts: {get_timeout_s: 5, put_timeout_s: 10, delete_timeout_s: 10}
storage: {memtable_size_mb: 64, sst_size_mb: 64, level0_max_size_mb: 256, level_size_multiplier: 10}
cluster:
  nodes: [{id: local, grpc_addr: "localhost:9090"}]
  shards: [{id: shard-1, start_key: "", end_key: "", leader: local, followers: []}]
EOF
CONFIG_PATH=/tmp/kvstore-local.yaml ./kvstore
```

### Deploying

```bash
docker build -t kvstore .
# Set the image in the manifest first
kubectl apply -f deploy/kubernetes/kvstore.yaml
```

A new cluster needs all of its nodes to start. After that, each shard keeps working as long as a majority of its nodes does. Wait until `/readyz` answers 200 on all nodes before you stop or replace one, as Kubernetes does during a rolling update.

Upgrading from a version without Raft: stop all nodes, then start them with the new version. Old and new nodes do not work together.

### Usage Examples

```bash
# Set a value
curl -X POST -H "Content-Type: application/json" \
  -d '{"key": "my-key", "value": "my-value"}' \
  http://localhost:8080/kv

# Get a value
curl http://localhost:8080/kv/my-key

# Store and fetch any bytes unchanged
curl -X PUT --data-binary @photo.jpg http://localhost:8080/kv/photo
curl -H "Accept: application/octet-stream" http://localhost:8080/kv/photo -o photo-copy.jpg

# Delete a value
curl -X DELETE http://localhost:8080/kv/my-key
```

## Testing

The project includes an extensive test suite verifying concurrent access, correct merging of SSTables, tombstone pruning, memtable rotation, and atomic compaction.

Run all commands from the repository root. `-count=1` disables Go's test cache so tests always re-run.

```bash
# All unit tests
go test ./... -count=1

# All unit tests with the race detector (recommended; the engine is heavily concurrent)
go test ./... -race -count=1

# Verbose output (each test name and result)
go test ./... -v -count=1

# Integration tests (multi-node, end-to-end); gated behind a build tag
go test -tags integration ./test/integration/... -count=1 -v

# Unit + integration tests together
go test -tags integration ./... -count=1
```

To run a single test, use `-run` with a regex matching the test name:

```bash
go test ./pkg/kvstore/storageEngine -run TestScan_SortedOrder -v -count=1
```

Each component's README has the commands for its own tests:

- [`pkg/kvstore/storageEngine`](pkg/kvstore/storageEngine/README.md#testing)
- [`pkg/kvstore/raft`](pkg/kvstore/raft/README.md#testing)
- [`pkg/kvstore/coordinator`](pkg/kvstore/coordinator/README.md#testing)
- [`pkg/kvstore/interface/http`](pkg/kvstore/interface/http/README.md#testing)
- [`pkg/kvstore/interface/grpc`](pkg/kvstore/interface/grpc/README.md#testing)
- [`cmd/kvstore`](cmd/kvstore/README.md#testing)