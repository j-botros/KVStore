package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	coordinator "kvstore/pkg/kvstore/coordinator"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

// NodeClientAdapter wraps the generated KVStoreClient and satisfies
// coordinator.NodeClient, keeping the grpc package out of the coordinator layer.
//
// Replication and recovery RPCs act on one shard, so an adapter used for them
// must be bound to a shard with ForShard. Forwarding RPCs need no shard: the
// receiver finds it from the key.
type NodeClientAdapter struct {
	conn    grpc.ClientConnInterface
	client  KVStoreClient
	selfID  string // ID of this node, sent along with replicated entries
	shardID string
}

var _ coordinator.NodeClient = (*NodeClientAdapter)(nil)

// NewNodeClientAdapter connects node selfID to the node at addr and returns an
// adapter ready for use.
func NewNodeClientAdapter(selfID, addr string) (*NodeClientAdapter, error) {
	conn, err := grpc.NewClient(addr, DialOptions()...)
	if err != nil {
		return nil, err
	}
	return &NodeClientAdapter{conn: conn, client: NewKVStoreClient(conn), selfID: selfID}, nil
}

// maxMessageBytes fits the largest entry on top of an almost full replay batch.
const maxMessageBytes = coordinator.MaxEntryBytes + 4<<20

const (
	pingInterval = 10 * time.Second // the shortest gRPC allows
	pingTimeout  = 3 * time.Second
)

// DialOptions returns the options for connections between nodes.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes)),
		// Reconnect soon after a peer restarts. gRPC would wait up to 2 minutes.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: 2 * time.Second,
		}),
		// Notice a peer that froze or vanished without closing the connection.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: pingInterval, Timeout: pingTimeout, PermitWithoutStream: true}),
	}
}

// ServerOptions returns the matching options for a node's gRPC server.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMessageBytes),
		// Allow the pings above. By default a server drops clients that ping more than
		// every 5 minutes.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: pingInterval / 2, PermitWithoutStream: true}),
	}
}

// ForShard returns an adapter for one shard that shares this one's connection.
func (a *NodeClientAdapter) ForShard(shardID string) *NodeClientAdapter {
	return &NodeClientAdapter{conn: a.conn, client: a.client, selfID: a.selfID, shardID: shardID}
}

func (a *NodeClientAdapter) ForwardGet(ctx context.Context, key string) ([]byte, bool, error) {
	resp, err := a.client.ForwardGet(forwarded(ctx), &ForwardGetRequest{Key: key})
	if err != nil {
		return nil, false, fromStatus(err)
	}
	return resp.Value, resp.Found, nil
}

func (a *NodeClientAdapter) ForwardPut(ctx context.Context, key string, value []byte) error {
	resp, err := a.client.ForwardPut(forwarded(ctx), &ForwardPutRequest{Key: key, Value: value})
	if err != nil {
		return fromStatus(err)
	}
	if !resp.Success {
		return errors.New("remote put reported failure")
	}
	return nil
}

func (a *NodeClientAdapter) ForwardDelete(ctx context.Context, key string) error {
	resp, err := a.client.ForwardDelete(forwarded(ctx), &ForwardDeleteRequest{Key: key})
	if err != nil {
		return fromStatus(err)
	}
	if !resp.Success {
		return errors.New("remote delete reported failure")
	}
	return nil
}

func (a *NodeClientAdapter) ReplicateEntry(ctx context.Context, entry coordinator.LogEntry) error {
	ctx = metadata.AppendToOutgoingContext(withShardID(ctx, a.shardID), nodeIDKey, a.selfID)
	resp, err := a.client.ReplicateEntry(ctx, &ReplicateEntryRequest{Entry: toWire(entry)})
	if err != nil {
		return err
	}
	if !resp.Success {
		return fmt.Errorf("follower replication failed: %s", resp.ErrorDetail)
	}
	return nil
}

func (a *NodeClientAdapter) Position(ctx context.Context) (coordinator.Position, error) {
	var header metadata.MD
	resp, err := a.client.GetSeqNum(withShardID(ctx, a.shardID), &GetSeqNumRequest{}, grpc.Header(&header))
	if err != nil {
		return coordinator.Position{}, err
	}
	return coordinator.Position{Term: first(header, termKey), SeqNum: resp.SeqNum}, nil
}

func (a *NodeClientAdapter) Replay(ctx context.Context, from coordinator.Position, onChunk func(coordinator.ReplayChunk) error) error {
	// Returning early must end the stream, or the donor would keep it open.
	ctx, cancel := context.WithCancel(withShardID(ctx, a.shardID))
	defer cancel()

	ctx = metadata.AppendToOutgoingContext(ctx, termKey, from.Term)
	stream, err := a.client.Replay(ctx, &ReplayRequest{RecoveringSeqNum: from.SeqNum})
	if err != nil {
		return err
	}
	header, err := stream.Header()
	if err != nil {
		return err
	}

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		chunk := coordinator.ReplayChunk{
			Donor:  coordinator.Position{Term: first(header, termKey), SeqNum: msg.SenderSeqNum},
			Delta:  first(header, deltaKey) != "",
			IsLast: msg.IsLast,
		}
		for _, e := range msg.Entries {
			chunk.Entries = append(chunk.Entries, fromWire(e))
		}
		if err := onChunk(chunk); err != nil {
			return err
		}
		if chunk.IsLast {
			return nil
		}
	}
}

func toWire(e coordinator.LogEntry) *LogEntry {
	return &LogEntry{Term: e.Term, SeqNum: e.SeqNum, Operation: e.Operation, Key: e.Key, Value: e.Value}
}

func fromWire(e *LogEntry) coordinator.LogEntry {
	return coordinator.LogEntry{Term: e.Term, SeqNum: e.SeqNum, Operation: e.Operation, Key: e.Key, Value: e.Value}
}
