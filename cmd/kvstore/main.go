package main

import (
	"cmp"
	"context"
	"fmt"
	"kvstore/pkg/kvstore"
	coordinator "kvstore/pkg/kvstore/coordinator"
	grpcInterface "kvstore/pkg/kvstore/interface/grpc"
	ctrl "kvstore/pkg/kvstore/interface/http"
	storageengine "kvstore/pkg/kvstore/storageEngine"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"
)

const (
	// maxStartupWait is how long a node holds back its HTTP server until its shards are
	// ready.
	maxStartupWait = 12 * time.Second
	// maxHandOver is how long a node that stops tries to have others lead its shards.
	maxHandOver = 2 * time.Second
)

func main() {
	// Log one JSON object per line to standard output
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	// Read the config file
	configPath := cmp.Or(os.Getenv("CONFIG_PATH"), "config.yaml")
	configFile, err := os.ReadFile(configPath)
	if err != nil {
		fatal("Failed to read "+configPath, err)
	}

	config, err := loadConfig(configFile)
	if err != nil {
		fatal("Startup failed", err)
	}
	config = applyEnv(config, os.Getenv)
	slog.SetDefault(slog.With("node", config.Server.NodeId))

	coord, err := buildCoordinator(config)
	if err != nil {
		fatal("Startup failed", err)
	}

	// Build HTTP handler timeouts from config, falling back to safe defaults if
	// the fields were omitted from config.yaml (zero value means not set).
	const defaultGetTimeout = 5 * time.Second
	const defaultPutTimeout = 10 * time.Second
	const defaultDeleteTimeout = 10 * time.Second

	getTimeout := time.Duration(config.Server.Timeouts.GetTimeoutS) * time.Second
	if getTimeout <= 0 {
		getTimeout = defaultGetTimeout
	}
	putTimeout := time.Duration(config.Server.Timeouts.PutTimeoutS) * time.Second
	if putTimeout <= 0 {
		putTimeout = defaultPutTimeout
	}
	deleteTimeout := time.Duration(config.Server.Timeouts.DeleteTimeoutS) * time.Second
	if deleteTimeout <= 0 {
		deleteTimeout = defaultDeleteTimeout
	}

	storeCtrl := ctrl.NewStoreController(coord, ctrl.StoreTimeouts{
		Get:    getTimeout,
		Put:    putTimeout,
		Delete: deleteTimeout,
	})
	monCtrl := ctrl.NewMonitoringController(coord)
	grpcSrv := grpcInterface.NewGRPCServer(config.Server.NodeId, coord)

	kvstore := kvstore.NewKVStore(storeCtrl, monCtrl, grpcSrv, config.Server.NodeId)

	// The nodes of a shard need each other's gRPC servers to elect a leader, so shards
	// start once this node's is up. Clients are let in when all shards are ready, or
	// after a while in any case: those that are ready can then be used already.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	joinShards := func() {
		coord.Start()
		ctx, cancel := context.WithTimeout(ctx, maxStartupWait)
		defer cancel()
		if err := coord.WaitReady(ctx); err != nil {
			slog.Warn("serving clients before all shards are ready", "error", err)
		}
	}
	handOver := func() {
		ctx, cancel := context.WithTimeout(context.Background(), maxHandOver)
		defer cancel()
		if err := coord.HandOver(ctx); err != nil {
			slog.Warn("stopping while still leading a shard", "error", err)
		}
	}
	err = kvstore.Start(ctx, config.Server.HttpPort, config.Server.GrpcPort, joinShards, handOver)
	if err != nil {
		fatal("Server failed", err)
	}
	coord.Close() // waits for running flushes and compactions
	slog.Info("stopped")
}

func fatal(msg string, err error) {
	slog.Error(msg, "error", err)
	os.Exit(1)
}

// buildCoordinator opens one storage engine per shard this node replicates and
// connects the node to its peers.
func buildCoordinator(cfg config) (*coordinator.Coordinator, error) {
	self := cfg.Server.NodeId
	topo := resolveTopology(cfg, self)
	if len(topo.local) == 0 && len(topo.remote) == 0 {
		return nil, fmt.Errorf("Invalid configuration: no shards are defined")
	}
	if !slices.ContainsFunc(cfg.Cluster.Nodes, func(n nodeConfig) bool { return n.Id == self }) {
		return nil, fmt.Errorf("Invalid configuration: node_id %q is not in cluster.nodes", self)
	}

	// One connection per peer, shared by every shard.
	peers := make(map[string]*grpcInterface.NodeClientAdapter, len(cfg.Cluster.Nodes))
	for _, node := range cfg.Cluster.Nodes {
		if node.Id == self {
			continue
		}
		peer, err := grpcInterface.NewNodeClientAdapter(node.GrpcAddr)
		if err != nil {
			return nil, fmt.Errorf("Failed to connect to node %s at %s: %w", node.Id, node.GrpcAddr, err)
		}
		peers[node.Id] = peer
	}

	var shards []*coordinator.Shard
	for _, s := range topo.local {
		engine, err := storageengine.OpenStorageEngine(
			filepath.Join(cfg.Server.DataDir, s.Id),
			cfg.Storage.MemtableSizeMb*1024*1024,
			cfg.Storage.SstSizeMb*1024*1024,
			cfg.Storage.L0SizeMb*1024*1024,
			cfg.Storage.LvlGrowthFactor,
		)
		if err != nil {
			return nil, fmt.Errorf("Failed to open storage engine for shard %s: %w", s.Id, err)
		}

		peerClients := map[string]coordinator.NodeClient{}
		for _, id := range append([]string{s.Leader}, s.Followers...) {
			if id != self {
				peerClients[id] = peers[id].ForShard(s.Id)
			}
		}
		shard, err := coordinator.NewShard(coordinator.ShardConfig{
			ID:        s.Id,
			MinKey:    s.StartKey,
			MaxKey:    s.EndKey,
			NodeID:    self,
			Peers:     peerClients,
			Preferred: s.Leader,
			Engine:    engine,
			RaftDir:   filepath.Join(cfg.Server.DataDir, s.Id, "raft"),
		})
		if err != nil {
			return nil, fmt.Errorf("Failed to open the Raft log: %w", err)
		}
		shards = append(shards, shard)
		slog.Info("opened shard", "shard", s.Id, "start_key", s.StartKey, "end_key", s.EndKey, "preferred_leader", s.Leader)
	}

	var remote []coordinator.ShardNodeConfig
	for _, s := range topo.remote {
		rc := coordinator.ShardNodeConfig{MinKey: s.StartKey, MaxKey: s.EndKey, Leader: peers[s.Leader]}
		for _, id := range s.Followers {
			rc.Followers = append(rc.Followers, peers[id])
		}
		remote = append(remote, rc)
	}

	return coordinator.NewCoordinator(coordinator.NewShardRouter(remote), shards...), nil
}

/* ====================================================================================
	CONFIG STRUCTS
==================================================================================== */

// Fields are exported so yaml.v3 can populate them; the decoder skips
// unexported fields, which would leave the whole config at its zero value.

type config struct {
	Server  serverConfig  `yaml:"server"`
	Storage storageConfig `yaml:"storage"`
	Cluster clusterConfig `yaml:"cluster"`
}

type serverConfig struct {
	NodeId   string         `yaml:"node_id"`
	HttpPort int            `yaml:"http_port"`
	GrpcPort int            `yaml:"grpc_port"`
	DataDir  string         `yaml:"data_dir"`
	Timeouts timeoutsConfig `yaml:"timeouts"`
}

type timeoutsConfig struct {
	GetTimeoutS    int `yaml:"get_timeout_s"`
	PutTimeoutS    int `yaml:"put_timeout_s"`
	DeleteTimeoutS int `yaml:"delete_timeout_s"`
}

type storageConfig struct {
	MemtableSizeMb  uint64 `yaml:"memtable_size_mb"`
	SstSizeMb       uint64 `yaml:"sst_size_mb"`
	L0SizeMb        uint64 `yaml:"level0_max_size_mb"`
	LvlGrowthFactor int    `yaml:"level_size_multiplier"`
}

type clusterConfig struct {
	Nodes  []nodeConfig  `yaml:"nodes"`
	Shards []shardConfig `yaml:"shards"`
}

type nodeConfig struct {
	Id       string `yaml:"id"`
	GrpcAddr string `yaml:"grpc_addr"`
}

type shardConfig struct {
	Id        string   `yaml:"id"`
	StartKey  string   `yaml:"start_key"`
	EndKey    string   `yaml:"end_key"`
	Leader    string   `yaml:"leader"`
	Followers []string `yaml:"followers"`
}
