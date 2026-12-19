package coordinator

import (
	"fmt"
	"slices"
	"sync/atomic"
)

// ShardNodeConfig describes a single remote shard and the NodeClients for its nodes.
// Used to build a ShardRouter in main and passed into NewCoordinator.
type ShardNodeConfig struct {
	MinKey    string
	MaxKey    string
	Leader    NodeClient   // always routes writes here
	Followers []NodeClient // included in read round-robin pool alongside leader
}

// shardInfo is the internal runtime state for one remote shard.
type shardInfo struct {
	minKey   string
	maxKey   string
	leader   NodeClient
	allNodes []NodeClient // leader first, then followers
	readIdx  atomic.Uint64
}

func (s *shardInfo) ownsKey(key string) bool {
	return inRange(key, s.minKey, s.maxKey)
}

// ShardRouter routes requests to the correct remote shard.
//
//   - Reads  (RouteRead)  round-robin across all nodes of the owning shard
//     for pseudo-fair load distribution.
//   - Writes (RouteWrite) always return the shard's leader.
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
			leader:   c.Leader,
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

// RouteWrite returns the leader of the owning shard.
// All writes must go to the leader to preserve consistency.
func (r *ShardRouter) RouteWrite(key string) (NodeClient, error) {
	s := r.findShard(key)
	if s == nil {
		return nil, fmt.Errorf("no remote shard found for key %q", key)
	}
	if s.leader == nil {
		return nil, fmt.Errorf("shard for key %q has no leader configured", key)
	}
	return s.leader, nil
}

func (r *ShardRouter) findShard(key string) *shardInfo {
	for _, s := range r.shards {
		if s.ownsKey(key) {
			return s
		}
	}
	return nil
}
