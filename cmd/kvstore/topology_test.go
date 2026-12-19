package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

/* ====================================================================================
	loadConfig (B-1)
==================================================================================== */

// repoConfig reads the config.yaml at the repository root.
func repoConfig(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "config.yaml"))
	if err != nil {
		t.Fatalf("read repo config.yaml: %v", err)
	}
	return data
}

const validStorageYAML = `
storage:
  memtable_size_mb: 64
  sst_size_mb: 64
  level0_max_size_mb: 256
  level_size_multiplier: 10
`

func TestLoadConfig_RepoConfig(t *testing.T) {
	cfg, err := loadConfig(repoConfig(t))
	if err != nil {
		t.Fatalf("BUG B-1 (config struct fields are unexported, so yaml.v3 populates nothing): "+
			"got error %q, want repo config.yaml to load", err)
	}

	checks := []struct {
		name      string
		got, want any
	}{
		{"server.node_id", cfg.Server.NodeId, "kvstore-0"},
		{"server.http_port", cfg.Server.HttpPort, 8080},
		{"server.grpc_port", cfg.Server.GrpcPort, 9090},
		{"server.Timeouts.put_timeout_s", cfg.Server.Timeouts.PutTimeoutS, 10},
		{"storage.level0_max_size_mb", cfg.Storage.L0SizeMb, uint64(256)},
		{"storage.level_size_multiplier", cfg.Storage.LvlGrowthFactor, 10},
		{"len(cluster.nodes)", len(cfg.Cluster.Nodes), 3},
		{"len(cluster.shards)", len(cfg.Cluster.Shards), 3},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("BUG B-1 (config struct fields are unexported, so yaml.v3 populates nothing): "+
				"%s: got %v, want %v", c.name, c.got, c.want)
		}
	}
}

func TestLoadConfig_InvalidYAML(t *testing.T) {
	_, err := loadConfig([]byte("server: [unterminated"))
	if err == nil {
		t.Fatal("got nil error for malformed YAML, want parse error")
	}
	if !strings.Contains(err.Error(), "parse") {
		t.Errorf("got error %q, want it to mention parsing", err)
	}
}

func TestLoadConfig_RejectsZeroLevel0Size(t *testing.T) {
	yaml := `
storage:
  memtable_size_mb: 64
  sst_size_mb: 64
  level0_max_size_mb: 0
  level_size_multiplier: 10
`
	_, err := loadConfig([]byte(yaml))
	if err == nil || !strings.Contains(err.Error(), "level0_max_size_mb") {
		t.Fatalf("got error %v, want level0_max_size_mb validation error", err)
	}
}

func TestLoadConfig_RejectsGrowthFactorOne(t *testing.T) {
	yaml := `
storage:
  memtable_size_mb: 64
  sst_size_mb: 64
  level0_max_size_mb: 256
  level_size_multiplier: 1
`
	_, err := loadConfig([]byte(yaml))
	if err == nil {
		t.Fatal("got nil error, want level_size_multiplier validation error")
	}
	if !strings.Contains(err.Error(), "level_size_multiplier") {
		t.Fatalf("BUG B-1 (config struct fields are unexported, so yaml.v3 populates nothing): "+
			"got error %q, want the level_size_multiplier validation error (level0_max_size_mb=256 was set)", err)
	}
}

func TestLoadConfig_ValidStorageOnly(t *testing.T) {
	_, err := loadConfig([]byte(validStorageYAML))
	if err != nil {
		t.Fatalf("BUG B-1 (config struct fields are unexported, so yaml.v3 populates nothing): "+
			"got error %q, want nil for valid storage settings", err)
	}
}

/* ====================================================================================
	resolveTopology (B-6)

	Configs are built directly as Go structs (not YAML) so these tests are
	independent of B-1.
==================================================================================== */

// repoClusterConfig mirrors the repo config.yaml: every node is in every shard.
func repoClusterConfig() config {
	return config{
		Cluster: clusterConfig{
			Nodes: []nodeConfig{
				{Id: "kvstore-0", GrpcAddr: "kvstore-0:9090"},
				{Id: "kvstore-1", GrpcAddr: "kvstore-1:9090"},
				{Id: "kvstore-2", GrpcAddr: "kvstore-2:9090"},
			},
			Shards: []shardConfig{
				{Id: "shard-1", StartKey: "", EndKey: "I", Leader: "kvstore-0", Followers: []string{"kvstore-1", "kvstore-2"}},
				{Id: "shard-2", StartKey: "I", EndKey: "Q", Leader: "kvstore-1", Followers: []string{"kvstore-0", "kvstore-2"}},
				{Id: "shard-3", StartKey: "Q", EndKey: "", Leader: "kvstore-2", Followers: []string{"kvstore-0", "kvstore-1"}},
			},
		},
	}
}

// disjointClusterConfig has each node in exactly one shard.
func disjointClusterConfig() config {
	return config{
		Cluster: clusterConfig{
			Shards: []shardConfig{
				{Id: "s1", StartKey: "", EndKey: "M", Leader: "a", Followers: []string{"b"}},
				{Id: "s2", StartKey: "M", EndKey: "", Leader: "c", Followers: []string{"d"}},
			},
		},
	}
}

func shardIDs[T any](shards []T, id func(T) string) []string {
	var ids []string
	for _, s := range shards {
		ids = append(ids, id(s))
	}
	return ids
}

func TestResolveTopology_DisjointShards(t *testing.T) {
	cfg := disjointClusterConfig()
	tests := []struct {
		node          string
		local, remote string
		isLeader      bool
	}{
		{"a", "s1", "s2", true},
		{"b", "s1", "s2", false},
		{"c", "s2", "s1", true},
		{"d", "s2", "s1", false},
	}
	for _, tc := range tests {
		t.Run(tc.node, func(t *testing.T) {
			topo := resolveTopology(cfg, tc.node)
			if len(topo.local) != 1 || topo.local[0].Id != tc.local || topo.local[0].isLeader != tc.isLeader {
				t.Errorf("local = %+v, want only %s with isLeader=%v", topo.local, tc.local, tc.isLeader)
			}
			if len(topo.remote) != 1 || topo.remote[0].Id != tc.remote {
				t.Errorf("remote = %+v, want only %s", topo.remote, tc.remote)
			}
		})
	}
}

// Every node of the repo layout replicates every shard, and leads exactly the
// shard the config says it leads.
func TestResolveTopology_RepoLayout(t *testing.T) {
	cfg := repoClusterConfig()
	for _, node := range cfg.Cluster.Nodes {
		t.Run(node.Id, func(t *testing.T) {
			topo := resolveTopology(cfg, node.Id)
			got := shardIDs(topo.local, func(s localShard) string { return s.Id })
			if want := []string{"shard-1", "shard-2", "shard-3"}; !slices.Equal(got, want) {
				t.Errorf("BUG B-6 (node does not hold every shard it belongs to): local = %v, want %v", got, want)
			}
			if len(topo.remote) != 0 {
				t.Errorf("remote = %+v, want none", topo.remote)
			}
			for _, s := range topo.local {
				if want := s.Leader == node.Id; s.isLeader != want {
					t.Errorf("BUG B-6 (wrong role): %s isLeader = %v, want %v", s.Id, s.isLeader, want)
				}
			}
		})
	}
}

// A node outside every shard still routes to all of them.
func TestResolveTopology_NodeWithoutShards(t *testing.T) {
	topo := resolveTopology(disjointClusterConfig(), "router-only")
	if len(topo.local) != 0 || len(topo.remote) != 2 {
		t.Errorf("local = %+v, remote = %+v; want none and both shards", topo.local, topo.remote)
	}
}

/* ====================================================================================
	validateCluster
==================================================================================== */

func TestValidateCluster(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*clusterConfig)
		wantErr string // "" = valid
	}{
		{"repo layout", func(*clusterConfig) {}, ""},
		{"shards in any order", func(c *clusterConfig) { slices.Reverse(c.Shards) }, ""},
		{"unknown leader", func(c *clusterConfig) { c.Shards[0].Leader = "x" }, "unknown node"},
		{"unknown follower", func(c *clusterConfig) { c.Shards[0].Followers[0] = "x" }, "unknown node"},
		{"leader also follows", func(c *clusterConfig) { c.Shards[0].Followers[0] = "kvstore-0" }, "twice"},
		{"duplicate shard", func(c *clusterConfig) { c.Shards[1].Id = "shard-1" }, "listed twice"},
		{"duplicate node", func(c *clusterConfig) { c.Nodes[1].Id = "kvstore-0" }, "listed twice"},
		{"node without address", func(c *clusterConfig) { c.Nodes[0].GrpcAddr = "" }, "grpc_addr"},
		{"empty shard id", func(c *clusterConfig) { c.Shards[0].Id = "" }, "shard id"},
		{"shard id escapes the data dir", func(c *clusterConfig) { c.Shards[0].Id = "../x" }, "shard id"},
		{"gap", func(c *clusterConfig) { c.Shards[0].EndKey = "H" }, "starts at"},
		{"overlap", func(c *clusterConfig) { c.Shards[0].EndKey = "J" }, "starts at"},
		{"nothing below", func(c *clusterConfig) { c.Shards[0].StartKey = "A" }, "below"},
		{"nothing above", func(c *clusterConfig) { c.Shards[2].EndKey = "Z" }, "from"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := repoClusterConfig().Cluster
			tc.mutate(&c)
			err := validateCluster(c)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestBuildCoordinator_RejectsUnknownNodeID(t *testing.T) {
	cfg := repoClusterConfig()
	cfg.Server = serverConfig{NodeId: "kvstore-9", DataDir: t.TempDir()}
	if _, err := buildCoordinator(cfg); err == nil || !strings.Contains(err.Error(), "kvstore-9") {
		t.Fatalf("err = %v, want it to name the unknown node", err)
	}
}
