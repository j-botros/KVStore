package controller

import (
	"net/http"

	coordinator "kvstore/pkg/kvstore/coordinator"
	storageengine "kvstore/pkg/kvstore/storageEngine"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// StatsSource reports storage metrics: one engine, or a node's shards combined.
type StatsSource interface {
	Stats() storageengine.StorageEngineStats
}

// ReplicationSource reports the replication state of a node's shards. A
// StatsSource that implements it gets replication metrics as well.
type ReplicationSource interface {
	Status() []coordinator.ShardStatus
}

// replicationCollector reads the replication state on every scrape.
type replicationCollector struct{ source ReplicationSource }

var (
	shardReadyDesc = prometheus.NewDesc("kv_shard_ready",
		"1 if this node serves reads of the shard, 0 until it has caught up.", []string{"shard"}, nil)
	shardLeaderDesc = prometheus.NewDesc("kv_shard_leader",
		"1 if this node leads the shard. Summed over all nodes, 0 means that the shard has no leader.", []string{"shard"}, nil)
	shardTermDesc = prometheus.NewDesc("kv_shard_term",
		"The shard's Raft term, which rises with every election.", []string{"shard"}, nil)
	leaderChangesDesc = prometheus.NewDesc("kv_shard_leader_changes_total",
		"How often this node saw the shard get a leader.", []string{"shard"}, nil)
	replicationLagDesc = prometheus.NewDesc("kv_replication_lag_entries",
		"Confirmed writes that this node's copy of the shard lacks, as far as it knows.", []string{"shard"}, nil)
	replicationPendingDesc = prometheus.NewDesc("kv_replication_pending_entries",
		"On the shard's leader: log entries that the follower has not confirmed.", []string{"shard", "follower"}, nil)
)

func (c replicationCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- shardReadyDesc
	ch <- shardLeaderDesc
	ch <- shardTermDesc
	ch <- leaderChangesDesc
	ch <- replicationLagDesc
	ch <- replicationPendingDesc
}

func (c replicationCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	is := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	for _, s := range c.source.Status() {
		gauge(shardReadyDesc, is(s.Ready), s.ShardID)
		gauge(shardLeaderDesc, is(s.IsLeader), s.ShardID)
		gauge(shardTermDesc, float64(s.Term), s.ShardID)
		ch <- prometheus.MustNewConstMetric(leaderChangesDesc, prometheus.CounterValue, float64(s.LeaderChanges), s.ShardID)
		gauge(replicationLagDesc, float64(s.Lag), s.ShardID)
		for follower, n := range s.Pending {
			gauge(replicationPendingDesc, float64(n), s.ShardID, follower)
		}
	}
}

type MonitoringController struct {
	source StatsSource

	// Gauges — refreshed on each scrape
	keysTotal         prometheus.Gauge
	walSizeBytes      prometheus.Gauge
	sstableDiskUsage  prometheus.Gauge
	memtableSizeBytes prometheus.Gauge
	diskUsageBytes    prometheus.Gauge
	dataBytes         prometheus.Gauge
}

var (
	// --- Counters (package-level, shared with StoreController) ---
	GetRequestsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kv_get_requests_total",
		Help: "Total number of GET requests processed.",
	})
	PutRequestsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kv_put_requests_total",
		Help: "Total number of PUT requests processed.",
	})
	DeleteRequestsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kv_delete_requests_total",
		Help: "Total number of DELETE requests processed.",
	})

	// --- Histograms ---
	KeySizeBytes = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kv_key_size_bytes",
		Help:    "Size of the keys in successful PUT requests.",
		Buckets: prometheus.ExponentialBuckets(8, 4, 6), // 8 B to 8 KiB
	})
	ValueSizeBytes = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kv_value_size_bytes",
		Help:    "Size of the values in successful PUT requests.",
		Buckets: prometheus.ExponentialBuckets(16, 4, 11), // 16 B to 16 MiB
	})
	GetLatencyMs = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kv_get_latency_ms",
		Help:    "Latency of GET requests in milliseconds.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250},
	})
	PutLatencyMs = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kv_put_latency_ms",
		Help:    "Latency of PUT requests in milliseconds.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250},
	})
	DeleteLatencyMs = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "kv_delete_latency_ms",
		Help:    "Latency of DELETE requests in milliseconds.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250},
	})
)

func NewMonitoringController(source StatsSource) *MonitoringController {
	mc := &MonitoringController{
		source: source,
		keysTotal: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_keys_total",
			Help: "Current estimated number of live keys in the store.",
		}),
		walSizeBytes: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_wal_size_bytes",
			Help: "Total size in bytes of all WAL files on disk.",
		}),
		sstableDiskUsage: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_sstable_disk_usage_bytes",
			Help: "Total disk usage in bytes of all SSTable files.",
		}),
		memtableSizeBytes: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_memtable_size_bytes",
			Help: "Current size in bytes of the active memtable (including immutables).",
		}),
		diskUsageBytes: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_disk_usage_bytes",
			Help: "Total size in bytes of all files in the data directories.",
		}),
		dataBytes: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "kv_data_bytes",
			Help: "Total size in bytes of all live keys and values.",
		}),
	}
	if rs, ok := source.(ReplicationSource); ok {
		prometheus.MustRegister(replicationCollector{rs})
	}

	// Register storage-layer counters using CounterFunc to dynamically read from the source
	promauto.NewCounterFunc(
		prometheus.CounterOpts{
			Name: "kv_compaction_runs_total",
			Help: "Total number of compaction runs completed.",
		},
		func() float64 {
			return float64(source.Stats().CompactionRunsTotal)
		},
	)

	promauto.NewCounterFunc(
		prometheus.CounterOpts{
			Name: "kv_flush_runs_total",
			Help: "Total number of memtable flush runs completed.",
		},
		func() float64 {
			return float64(source.Stats().FlushRunsTotal)
		},
	)

	return mc
}

// RegisterRoutes mounts the /metrics endpoint and the health checks.
func (mc *MonitoringController) RegisterRoutes(mux *http.ServeMux) {
	// Healthy: the process responds. Restarting it would not speed up a recovery.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	// Ready: every shard on this node serves requests.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if rs, ok := mc.source.(ReplicationSource); ok {
			for _, s := range rs.Status() {
				if !s.Ready {
					http.Error(w, "shard "+s.ShardID+" is recovering", http.StatusServiceUnavailable)
					return
				}
			}
		}
		w.Write([]byte("ok\n"))
	})

	// Wrap the default handler with a before-scrape refresh of all Gauge metrics.
	mux.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mc.refreshGauges()
		promhttp.Handler().ServeHTTP(w, r)
	}))
}

// refreshGauges reads a Stats() snapshot from the source and updates all Gauge metrics.
func (mc *MonitoringController) refreshGauges() {
	stats := mc.source.Stats()
	mc.keysTotal.Set(float64(stats.KeysTotal))
	mc.walSizeBytes.Set(float64(stats.WalSizeBytes))
	mc.sstableDiskUsage.Set(float64(stats.SstableDiskUsageBytes))
	mc.memtableSizeBytes.Set(float64(stats.MemtableSizeBytes))
	mc.diskUsageBytes.Set(float64(stats.DiskUsageBytes))
	mc.dataBytes.Set(float64(stats.DataBytes))
}
