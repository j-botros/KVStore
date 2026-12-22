package coordinator

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
)

// ShardNodeConfig describes a single remote shard and the NodeClients for its nodes.
// Used to build a ShardRouter in main and passed into NewCoordinator.
type ShardNodeConfig struct {
	MinKey    string
	MaxKey    string
	Leader    NodeClient   // the preferred leader; writes are tried here first
	Followers []NodeClient // the shard's other nodes
}

// shardInfo is the internal runtime state for one remote shard.
type shardInfo struct {
	minKey   string
	maxKey   string
	allNodes []NodeClient // leader first, then followers
	readIdx  atomic.Uint64
	leader   atomic.Int64 // index of the node that took the last write
}

func (s *shardInfo) ownsKey(key string) bool {
	return inRange(key, s.minKey, s.maxKey)
}

// ShardRouter routes requests to the correct remote shard.
//
//   - Reads  (RouteRead)  round-robin across all nodes of the owning shard
//     for pseudo-fair load distribution.
//   - Writes go to the node that took the last one, which is probably the leader.
//     If it is not, the shard's other nodes are tried.
type ShardRouter struct {
	shards []*shardInfo
}

// NewShardRouter builds a ShardRouter from the given per-shard configurations.
// Only include shards this node does not replicate; the coordinator serves the
// others from its own copy and never asks the router for them.
func NewShardRouter(configs []ShardNodeConfig) *ShardRouter {
	shards := make([]*shardInfo, 0, len(configs))
	for _, c := range configs {
		allNodes := make([]NodeClient, 0, 1+len(c.Followers))
		if c.Leader != nil {
			allNodes = append(allNodes, c.Leader)
		}
		allNodes = append(allNodes, c.Followers...)
		shards = append(shards, &shardInfo{
			minKey:   c.MinKey,
			maxKey:   c.MaxKey,
			allNodes: allNodes,
		})
	}
	return &ShardRouter{shards: shards}
}

// RouteRead returns the nodes of the owning shard in the order to try them. Atomic
// round-robin picks the first, distributing reads pseudo-fairly across the leader
// and all followers. The result is never empty without an error.
func (r *ShardRouter) RouteRead(key string) ([]NodeClient, error) {
	s := r.findShard(key)
	if s == nil {
		return nil, fmt.Errorf("no remote shard found for key %q", key)
	}
	if len(s.allNodes) == 0 {
		return nil, fmt.Errorf("shard for key %q has no available nodes", key)
	}
	first := int((s.readIdx.Add(1) - 1) % uint64(len(s.allNodes)))
	return slices.Concat(s.allNodes[first:], s.allNodes[:first]), nil
}

// write has the leader of the owning shard carry out a write. It returns ErrNotLeader
// or ErrUnreachable if none of the nodes did.
func (r *ShardRouter) write(ctx context.Context, w write) error {
	s := r.findShard(w.key)
	if s == nil {
		return fmt.Errorf("no remote shard found for key %q", w.key)
	}
	err := fmt.Errorf("shard for key %q has no nodes: %w", w.key, ErrUnavailable)
	first := s.leader.Load()
	for i := range s.allNodes {
		n := (int(first) + i) % len(s.allNodes)
		if err = w.forward(ctx, s.allNodes[n]); !notDone(err) {
			s.leader.Store(int64(n))
			break
		}
	}
	return err
}

func (r *ShardRouter) findShard(key string) *shardInfo {
	for _, s := range r.shards {
		if s.ownsKey(key) {
			return s
		}
	}
	return nil
}
