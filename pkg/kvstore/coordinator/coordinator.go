package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// Coordinator serves client requests on a node. Keys in a shard this node
// replicates are handled by that Shard; all other keys go through the ShardRouter.
type Coordinator struct {
	shards []*Shard
	router *ShardRouter
}

// NewCoordinator builds a coordinator over the shards this node replicates.
// router covers the shards it does not.
func NewCoordinator(router *ShardRouter, shards ...*Shard) *Coordinator {
	return &Coordinator{router: router, shards: shards}
}

// NodeClient talks to another node. The transport layer implements it, so this
// package does not depend on it.
type NodeClient interface {
	// The Forward methods have the node serve a request itself. It does not pass the
	// request on. ForwardPut and ForwardDelete return ErrNotLeader or ErrUnreachable if
	// the write was certainly not done, and ErrUncertain if that is not known.
	ForwardGet(ctx context.Context, key string) (value []byte, found bool, err error)
	ForwardPut(ctx context.Context, key string, value []byte) error
	ForwardDelete(ctx context.Context, key string) error

	// These act on the shard the client is bound to.
	SendRaft(ctx context.Context, ms []raft.Message) error
	FetchSnapshot(ctx context.Context, onChunk func(SnapshotChunk) error) error
}

// shardFor returns the local shard that owns key, or nil if it is remote.
func (c *Coordinator) shardFor(key string) *Shard {
	for _, s := range c.shards {
		if s.ownsKey(key) {
			return s
		}
	}
	return nil
}

// Shard returns the local shard with the given ID.
func (c *Coordinator) Shard(id string) (*Shard, error) {
	for _, s := range c.shards {
		if s.id == id {
			return s, nil
		}
	}
	return nil, fmt.Errorf("%w: %q", ErrUnknownShard, id)
}

// ReceiveRaft takes Raft messages for one of this node's shards.
func (c *Coordinator) ReceiveRaft(ctx context.Context, shardID string, ms []raft.Message) error {
	s, err := c.Shard(shardID)
	if err != nil {
		return err
	}
	return s.ReceiveRaft(ctx, ms)
}

/* ====================================================================================
	READS
==================================================================================== */

// Get reads a value by key, from this node's copy if it has a recent one, and
// otherwise from another node of the key's shard.
func (c *Coordinator) Get(ctx context.Context, key string) ([]byte, error) {
	if s := c.shardFor(key); s != nil {
		value, err := s.Get(key)
		if errors.Is(err, ErrRecovering) && len(s.peers) > 0 {
			return readRemote(ctx, s.readers(), key)
		}
		return value, err
	}

	nodes, err := c.router.RouteRead(key)
	if err != nil {
		return nil, err
	}
	return readRemote(ctx, nodes, key)
}

// GetHere reads a key for another node, from this node's copy only.
func (c *Coordinator) GetHere(key string) ([]byte, error) {
	if s := c.shardFor(key); s != nil {
		return s.Get(key)
	}
	return nil, fmt.Errorf("%w of key %q", ErrUnknownShard, key)
}

// readRemote reads a key from the first node that answers. Each attempt gets an
// equal share of the time left, so a node that hangs does not use up all of it.
func readRemote(ctx context.Context, nodes []NodeClient, key string) ([]byte, error) {
	var firstErr error
	for i, node := range nodes {
		value, found, err := readFromNode(ctx, node, key, len(nodes)-i)
		if err == nil && !found {
			return nil, ErrNotFound
		} else if err == nil {
			return value, nil
		}
		if firstErr == nil {
			firstErr = err
		}
		if ctx.Err() != nil {
			break // the client gave up or its time is over
		}
	}
	return nil, firstErr
}

func readFromNode(ctx context.Context, node NodeClient, key string, attemptsLeft int) ([]byte, bool, error) {
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(attemptsLeft))
		defer cancel()
	}
	return node.ForwardGet(ctx, key)
}

/* ====================================================================================
	WRITES
==================================================================================== */

// Put writes a key-value pair. It returns once a majority of the shard's nodes has it.
func (c *Coordinator) Put(ctx context.Context, key string, value []byte) error {
	if len(key)+len(value) > MaxEntryBytes {
		return ErrTooLarge
	}
	return c.write(ctx, write{opPut, key, value})
}

// Delete removes a key. It returns ErrNotFound if the key does not exist.
func (c *Coordinator) Delete(ctx context.Context, key string) error {
	return c.write(ctx, write{op: opDelete, key: key})
}

func (c *Coordinator) write(ctx context.Context, w write) error {
	if s := c.shardFor(w.key); s != nil {
		return s.write(ctx, w)
	}
	return retryWrite(ctx, func() (error, <-chan struct{}) {
		return c.router.write(ctx, w), nil
	})
}

// PutHere and DeleteHere carry out a write for another node. They return
// ErrNotLeader if this node does not lead the key's shard.
func (c *Coordinator) PutHere(ctx context.Context, key string, value []byte) error {
	if len(key)+len(value) > MaxEntryBytes {
		return ErrTooLarge
	}
	return c.writeHere(ctx, write{opPut, key, value})
}

func (c *Coordinator) DeleteHere(ctx context.Context, key string) error {
	return c.writeHere(ctx, write{op: opDelete, key: key})
}

func (c *Coordinator) writeHere(ctx context.Context, w write) error {
	if s := c.shardFor(w.key); s != nil {
		return s.writeHere(ctx, w)
	}
	return fmt.Errorf("%w of key %q", ErrUnknownShard, w.key)
}

/* ====================================================================================
	LIFECYCLE AND STATUS
==================================================================================== */

// Start joins the groups of all local shards. This node's gRPC server must already be
// running.
func (c *Coordinator) Start() {
	for _, s := range c.shards {
		s.Start()
	}
}

// HandOver makes other nodes lead the shards that this one leads. Call it before Close.
func (c *Coordinator) HandOver(ctx context.Context) error {
	errs := make([]error, len(c.shards))
	var wg sync.WaitGroup
	for i, s := range c.shards {
		wg.Go(func() { errs[i] = s.HandOver(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// WaitReady waits until every local shard serves requests, or until ctx ends.
func (c *Coordinator) WaitReady(ctx context.Context) error {
	for _, s := range c.shards {
		for !s.Ready() {
			select {
			case <-time.After(10 * time.Millisecond):
			case <-ctx.Done():
				return fmt.Errorf("shard %s is still recovering: %w", s.id, ctx.Err())
			}
		}
	}
	return nil
}

// Close stops all background work of the local shards and closes their engines.
func (c *Coordinator) Close() {
	for _, s := range c.shards {
		s.Close()
	}
}

// Status describes every shard on this node.
func (c *Coordinator) Status() []ShardStatus {
	var out []ShardStatus
	for _, s := range c.shards {
		out = append(out, s.Status())
	}
	return out
}

// Stats returns the storage metrics of every local shard added together.
func (c *Coordinator) Stats() storageengine.StorageEngineStats {
	var total storageengine.StorageEngineStats
	for _, s := range c.shards {
		st := s.engine.Stats()
		total.MemtableSizeBytes += st.MemtableSizeBytes
		total.WalSizeBytes += st.WalSizeBytes
		total.SstableDiskUsageBytes += st.SstableDiskUsageBytes
		total.DiskUsageBytes += st.DiskUsageBytes
		total.KeysTotal += st.KeysTotal
		total.DataBytes += st.DataBytes
		total.CompactionRunsTotal += st.CompactionRunsTotal
		total.FlushRunsTotal += st.FlushRunsTotal
	}
	return total
}
