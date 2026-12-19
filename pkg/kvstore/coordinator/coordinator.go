package coordinator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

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

// Get reads a value by key, locally when this node replicates the key's shard
// (leader or follower) and otherwise from a node of the owning shard.
func (c *Coordinator) Get(ctx context.Context, key string) ([]byte, error) {
	if s := c.shardFor(key); s != nil {
		value, err := s.Get(key)
		if errors.Is(err, ErrRecovering) && s.leaderClient != nil {
			return readRemote(ctx, []NodeClient{s.leaderClient}, key)
		}
		return value, err
	}

	nodes, err := c.router.RouteRead(key)
	if err != nil {
		return nil, err
	}
	return readRemote(ctx, nodes, key)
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

// Put writes a key-value pair through the leader of the key's shard.
func (c *Coordinator) Put(ctx context.Context, key string, value []byte) error {
	if len(key)+len(value) > MaxEntryBytes {
		return ErrTooLarge
	}
	if s := c.shardFor(key); s != nil {
		return s.Put(ctx, key, value)
	}
	leader, err := c.router.RouteWrite(key)
	if err != nil {
		return err
	}
	return leader.ForwardPut(ctx, key, value)
}

// Delete removes a key through the leader of the key's shard.
func (c *Coordinator) Delete(ctx context.Context, key string) error {
	if s := c.shardFor(key); s != nil {
		return s.Delete(ctx, key)
	}
	leader, err := c.router.RouteWrite(key)
	if err != nil {
		return err
	}
	return leader.ForwardDelete(ctx, key)
}

// Start recovers every local shard in the background and keeps followers up to
// date. This node's gRPC server must already be running.
func (c *Coordinator) Start() {
	for _, s := range c.shards {
		s.Start()
	}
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

// RecoverIfNeeded recovers every local shard from its peers, in parallel. One
// shard failing does not stop the others; all failures are returned together.
func (c *Coordinator) RecoverIfNeeded(ctx context.Context) error {
	errs := make([]error, len(c.shards))
	var wg sync.WaitGroup
	for i, s := range c.shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.RecoverIfNeeded(ctx); err != nil {
				errs[i] = fmt.Errorf("shard %s: %w", s.id, err)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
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

// NodeClient abstracts communication with a remote KVStore node.
// The concrete implementation lives in interface/grpc to avoid an import cycle.
type NodeClient interface {
	ForwardGet(ctx context.Context, key string) ([]byte, bool, error)
	ForwardPut(ctx context.Context, key string, value []byte) error
	ForwardDelete(ctx context.Context, key string) error
	ReplicateEntry(ctx context.Context, entry LogEntry) error

	// Position returns how far the peer's copy of the shard has got.
	Position(ctx context.Context) (Position, error)
	// Replay asks the peer for what is missing from a copy at position from.
	Replay(ctx context.Context, from Position, onChunk func(ReplayChunk) error) error
}
