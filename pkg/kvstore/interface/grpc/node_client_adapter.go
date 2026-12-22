package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	coordinator "kvstore/pkg/kvstore/coordinator"
	storageengine "kvstore/pkg/kvstore/storageEngine"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// NodeClientAdapter wraps the generated KVStoreClient and satisfies
// coordinator.NodeClient, keeping the grpc package out of the coordinator layer.
//
// Raft messages and snapshots belong to one shard, so an adapter used for them
// must be bound to a shard with ForShard. Forwarding RPCs need no shard: the
// receiver finds it from the key.
type NodeClientAdapter struct {
	conn    *grpc.ClientConn
	client  KVStoreClient
	shardID string
}

var _ coordinator.NodeClient = (*NodeClientAdapter)(nil)

// NewNodeClientAdapter returns an adapter for the node at addr. It connects in the
// background.
func NewNodeClientAdapter(addr string) (*NodeClientAdapter, error) {
	conn, err := grpc.NewClient(addr, DialOptions()...)
	if err != nil {
		return nil, err
	}
	return &NodeClientAdapter{conn: conn, client: NewKVStoreClient(conn)}, nil
}

// maxMessageBytes fits the largest entry on top of an almost full replay batch.
const maxMessageBytes = coordinator.MaxEntryBytes + 4<<20

const (
	pingInterval = 10 * time.Second // the shortest gRPC allows
	pingTimeout  = 3 * time.Second

	connectTimeout = time.Second // for a write to wait for a connection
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
	return &NodeClientAdapter{conn: a.conn, client: a.client, shardID: shardID}
}

func (a *NodeClientAdapter) ForwardGet(ctx context.Context, key string) ([]byte, bool, error) {
	resp, err := a.client.ForwardGet(ctx, &ForwardGetRequest{Key: key})
	if err != nil {
		return nil, false, fromStatus(err)
	}
	return resp.Value, resp.Found, nil
}

func (a *NodeClientAdapter) ForwardPut(ctx context.Context, key string, value []byte) error {
	return a.write(ctx, func() error {
		_, err := a.client.ForwardPut(ctx, &ForwardPutRequest{Key: key, Value: value})
		return err
	})
}

func (a *NodeClientAdapter) ForwardDelete(ctx context.Context, key string) error {
	return a.write(ctx, func() error {
		_, err := a.client.ForwardDelete(ctx, &ForwardDeleteRequest{Key: key})
		return err
	})
}

// write makes a call that must not be repeated if it may have had an effect. So it
// first makes sure that there is a connection: without one, nothing was sent.
func (a *NodeClientAdapter) write(ctx context.Context, call func() error) error {
	if err := a.connect(ctx); err != nil {
		return err
	}
	err := call()
	if status.Code(err) == codes.Unavailable { // the connection broke
		return fmt.Errorf("%w: %w", coordinator.ErrUncertain, err)
	}
	if err != nil {
		return fromStatus(err)
	}
	return nil
}

// connect waits for a connection, but not if the last attempt to make one failed.
func (a *NodeClientAdapter) connect(ctx context.Context) error {
	wait, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	for {
		state := a.conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return coordinator.ErrUnreachable
		case connectivity.Idle:
			a.conn.Connect()
		}
		if !a.conn.WaitForStateChange(wait, state) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return coordinator.ErrUnreachable
		}
	}
}

// FetchSnapshot receives a full copy of the shard this adapter is bound to.
func (a *NodeClientAdapter) FetchSnapshot(ctx context.Context, onChunk func(coordinator.SnapshotChunk) error) error {
	// Returning early must end the stream, or the donor would keep it open.
	ctx, cancel := context.WithCancel(withShardID(ctx, a.shardID))
	defer cancel()
	stream, err := a.client.Replay(ctx, &ReplayRequest{})
	if err != nil {
		return fromStatus(err)
	}
	var term uint64
	for n := 0; ; n++ {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return fromStatus(err)
		}
		if n == 0 {
			header, err := stream.Header()
			if err != nil {
				return fromStatus(err)
			}
			if term, err = strconv.ParseUint(first(header, termKey), 10, 64); err != nil {
				return fmt.Errorf("the copy does not name its term: %w", err)
			}
		}
		chunk := coordinator.SnapshotChunk{Index: msg.SenderSeqNum, Term: term, IsLast: msg.IsLast}
		for _, e := range msg.Entries {
			chunk.Entries = append(chunk.Entries, storageengine.Entry{Seq: e.SeqNum, Key: e.Key, Value: e.Value})
		}
		if err := onChunk(chunk); err != nil {
			return err
		}
	}
}
