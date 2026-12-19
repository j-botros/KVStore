package grpc

import (
	"context"

	"google.golang.org/grpc/metadata"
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
