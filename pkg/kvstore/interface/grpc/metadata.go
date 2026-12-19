package grpc

import (
	"context"
	"errors"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Replication and recovery RPCs act on one shard. Its ID travels as gRPC
// metadata next to the request, because it is routing information rather than
// part of the replicated data.
const shardIDKey = "kv-shard-id"

// nodeIDKey carries the ID of the node that sent a replicated entry.
const nodeIDKey = "kv-node-id"

// termKey carries a log's term: the peer's own in a Replay request, the donor's in
// the headers of Replay and GetSeqNum replies. deltaKey is set in the headers of a
// Replay reply that holds only the missing entries.
const (
	termKey  = "kv-term"
	deltaKey = "kv-delta"
)

// hopsKey counts how many nodes have forwarded a request.
const hopsKey = "kv-hops"

// maxHops is the longest path a request takes in a correct cluster: to a follower
// of the key's shard, and on to its leader.
const maxHops = 2

var errTooManyHops = errors.New("request was forwarded too often; do all nodes have the same cluster config?")

// forwarded returns the context for passing a request on to another node. ctx is
// the one the request arrived with.
func forwarded(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, hopsKey, strconv.Itoa(hops(ctx)+1))
}

// hops returns how often a request was forwarded before it got here.
func hops(ctx context.Context) int {
	n, _ := strconv.Atoi(incoming(ctx, hopsKey)) // absent counts as 0
	return n
}

// checkHops refuses requests that go round in circles because nodes disagree on
// who leads a shard.
func checkHops(ctx context.Context) error {
	if hops(ctx) > maxHops {
		return status.Error(codes.Aborted, errTooManyHops.Error())
	}
	return nil
}

// first returns the first value of a key, or "" if there is none.
func first(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// withShardID adds the shard an RPC acts on to its outgoing metadata.
func withShardID(ctx context.Context, shardID string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, shardIDKey, shardID)
}

// incoming returns a metadata value sent by the caller, or "" if it is absent.
func incoming(ctx context.Context, key string) string {
	if v := metadata.ValueFromIncomingContext(ctx, key); len(v) > 0 {
		return v[0]
	}
	return ""
}
