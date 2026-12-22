# `interface/grpc` package

gRPC transport between KVStore nodes. `GRPCServer` serves the `KVStore` service defined in `kvstore.proto` (request forwarding, sequence numbers, and `Replay`, which sends a full copy of a shard). `NodeClientAdapter` is the client side and implements `coordinator.NodeClient`.

`raft_service.go` adds a second service for Raft messages. It is written by hand, because it needs no generated types.

`kvstore.pb.go` and `kvstore_grpc.pb.go` are generated from `kvstore.proto`; regenerate them with `protoc` rather than editing them by hand.

The shard ID, and the term of a full copy, travel as gRPC metadata and are not in `kvstore.proto`; `metadata.go` defines them. `ReplicateEntry` and `Heartbeat` are left over from before Raft and not implemented.

Before `NodeClientAdapter` sends a write, it makes sure that there is a connection. So it can tell a write that was certainly not done (`ErrUnreachable`) from one whose outcome is unknown (`ErrUncertain`).

---

## Testing

Run from the repository root:

```bash
# All gRPC tests
go test ./pkg/kvstore/interface/grpc -v -count=1

# With the race detector
go test ./pkg/kvstore/interface/grpc -race -count=1

# A single test
go test ./pkg/kvstore/interface/grpc -run TestName -v -count=1
```

Tests run the server in-process over `bufconn` (an in-memory listener), so no network ports are used.
