package main

import (
	"fmt"
	"regexp"
	"slices"

	"gopkg.in/yaml.v3"
)

// loadConfig parses config.yaml contents and validates them.
func loadConfig(data []byte) (config, error) {
	var cfg config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return config{}, fmt.Errorf("Failed to parse config.yaml: %w", err)
	}

	if cfg.Storage.L0SizeMb == 0 {
		return config{}, fmt.Errorf("Invalid configuration: level0_max_size_mb must be greater than 0")
	}
	if cfg.Storage.LvlGrowthFactor <= 1 {
		return config{}, fmt.Errorf("Invalid configuration: level_size_multiplier must be greater than 1")
	}
	if err := validateCluster(cfg.Cluster); err != nil {
		return config{}, fmt.Errorf("Invalid configuration: %w", err)
	}
	if cfg.Server.DataDir == "" {
		cfg.Server.DataDir = "data"
	}
	return cfg, nil
}

// Shard IDs name directories on disk, so they are limited to safe characters.
var validShardID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

// validateCluster checks that the shards have usable IDs, refer to known nodes,
// and split the key space with no gaps or overlaps.
func validateCluster(c clusterConfig) error {
	nodes := map[string]bool{}
	for _, n := range c.Nodes {
		if n.Id == "" || n.GrpcAddr == "" {
			return fmt.Errorf("every cluster node needs an id and a grpc_addr")
		}
		if nodes[n.Id] {
			return fmt.Errorf("node %q is listed twice", n.Id)
		}
		nodes[n.Id] = true
	}

	seen := map[string]bool{}
	for _, s := range c.Shards {
		if !validShardID.MatchString(s.Id) {
			return fmt.Errorf("shard id %q must contain only letters, digits, '-' and '_'", s.Id)
		}
		if seen[s.Id] {
			return fmt.Errorf("shard %q is listed twice", s.Id)
		}
		seen[s.Id] = true

		members := map[string]bool{}
		for _, id := range append([]string{s.Leader}, s.Followers...) {
			if !nodes[id] {
				return fmt.Errorf("shard %q refers to unknown node %q", s.Id, id)
			}
			if members[id] {
				return fmt.Errorf("shard %q lists node %q twice", s.Id, id)
			}
			members[id] = true
		}
	}

	if len(c.Shards) == 0 {
		return nil
	}
	sorted := slices.SortedFunc(slices.Values(c.Shards), func(a, b shardConfig) int {
		switch {
		case a.StartKey < b.StartKey:
			return -1
		case a.StartKey > b.StartKey:
			return 1
		}
		return 0
	})
	if first := sorted[0]; first.StartKey != "" {
		return fmt.Errorf("no shard covers keys below %q", first.StartKey)
	}
	for i, s := range sorted[:len(sorted)-1] {
		if next := sorted[i+1]; s.EndKey != next.StartKey {
			return fmt.Errorf("shard %q ends at %q but shard %q starts at %q", s.Id, s.EndKey, next.Id, next.StartKey)
		}
	}
	if last := sorted[len(sorted)-1]; last.EndKey != "" {
		return fmt.Errorf("no shard covers keys from %q on", last.EndKey)
	}
	return nil
}

// localShard is a shard this node replicates, with its role in it.
type localShard struct {
	shardConfig
	isLeader bool
}

// topology is this node's view of the cluster, resolved from the shard config.
// It holds node IDs only; main.go resolves them to gRPC addresses and dials them.
type topology struct {
	local  []localShard  // shards this node leads or follows
	remote []shardConfig // shards handed to the ShardRouter
}

// resolveTopology splits the shards into those nodeID replicates and the rest.
func resolveTopology(cfg config, nodeID string) topology {
	var t topology
	for _, s := range cfg.Cluster.Shards {
		switch {
		case s.Leader == nodeID:
			t.local = append(t.local, localShard{shardConfig: s, isLeader: true})
		case slices.Contains(s.Followers, nodeID):
			t.local = append(t.local, localShard{shardConfig: s})
		default:
			t.remote = append(t.remote, s)
		}
	}
	return t
}

// applyEnv overrides the settings that differ between nodes, so that all nodes of
// a cluster can share one config file.
func applyEnv(cfg config, getenv func(string) string) config {
	if id := getenv("NODE_ID"); id != "" {
		cfg.Server.NodeId = id
	}
	if dir := getenv("DATA_DIR"); dir != "" {
		cfg.Server.DataDir = dir
	}
	return cfg
}
