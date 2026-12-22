package grpc

import (
	"context"

	"google.golang.org/grpc/metadata"
)

const (
	// shardIDKey names the shard an RPC acts on. It is routing information rather than
	// part of the request, so it travels as gRPC metadata.
	shardIDKey = "kv-shard-id"
	// termKey is set in the headers of a Replay reply.
	termKey = "kv-term"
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
