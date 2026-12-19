package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// ShardConfig describes this node's copy of one shard.
type ShardConfig struct {
	ID       string
	MinKey   string // inclusive; "" means no lower bound
	MaxKey   string // exclusive; "" means no upper bound
	IsLeader bool

	LeaderID string // node ID of the shard's leader; "" accepts replication from any node

	Engine       *storageengine.StorageEngine // holds only this shard's data
	LeaderClient NodeClient                   // the shard's leader; set only on followers
	Followers    []NodeClient                 // the shard's followers; set only on the leader
	FollowerIDs  []string                     // their node IDs, for metrics and logs
}

// Shard is this node's copy of one shard: its data, its role and its peers.
// A node in several shards has one Shard for each, and they share no state.
type Shard struct {
	id       string
	minKey   string
	maxKey   string
	isLeader bool
	leaderID string

	engine       *storageengine.StorageEngine
	leaderClient NodeClient
	followers    []NodeClient
	replicators  []*replicator // one per follower
	log          *slog.Logger

	writeMu    sync.Mutex                    // keeps the engine and the replication queues in the same order
	recovering bool                          // local data is being replaced; guarded by writeMu
	snapshot   *storageengine.SnapshotWriter // a copy being received; guarded by writeMu

	leaderSeq   atomic.Uint64  // newest sequence number seen from the leader, for metrics
	waiting     atomic.Bool    // client requests are refused until the data is usable
	recoverMu   sync.Mutex     // held during a recovery, so only one runs at a time
	lastChecked Position       // at the previous recovery check; guarded by recoverMu
	catchingUp  atomic.Bool    // a recovery started by catchUpLater is running
	checkDelay  time.Duration  // see followerCheckDelay
	bg          sync.WaitGroup // background goroutines that use the engine

	ctx   context.Context // ends when the shard closes
	close context.CancelFunc
}

// NewShard builds this node's copy of a shard.
func NewShard(cfg ShardConfig) *Shard {
	s := &Shard{
		id:           cfg.ID,
		minKey:       cfg.MinKey,
		maxKey:       cfg.MaxKey,
		isLeader:     cfg.IsLeader,
		leaderID:     cfg.LeaderID,
		engine:       cfg.Engine,
		leaderClient: cfg.LeaderClient,
		checkDelay:   followerCheckDelay,
		log:          slog.With("shard", cfg.ID),
		followers:    cfg.Followers,
	}
	s.ctx, s.close = context.WithCancel(context.Background())
	for i, f := range cfg.Followers {
		id := fmt.Sprint(i)
		if i < len(cfg.FollowerIDs) {
			id = cfg.FollowerIDs[i]
		}
		s.replicators = append(s.replicators, newReplicator(s.ctx, s.id, id, f))
	}
	return s
}

// Close stops replication and recovery and closes the engine. Entries still queued
// for followers are not sent. The shard must not be used afterwards.
func (s *Shard) Close() {
	s.writeMu.Lock() // so catchUpLater cannot start anything after this
	s.close()
	s.writeMu.Unlock()
	s.bg.Wait()
	s.engine.Close()
}

// ownsKey reports whether key falls in this shard's range [minKey, maxKey).
func (s *Shard) ownsKey(key string) bool {
	return inRange(key, s.minKey, s.maxKey)
}

// inRange reports whether key is in [minKey, maxKey). An empty bound is open.
func inRange(key, minKey, maxKey string) bool {
	return key >= minKey && (maxKey == "" || key < maxKey)
}

// Get reads a key from this node's copy, whether it leads the shard or follows it.
func (s *Shard) Get(key string) ([]byte, error) {
	if s.waiting.Load() {
		return nil, ErrRecovering
	}
	value, err := s.engine.Get(key)
	if errors.Is(err, storageengine.ErrKeyNotFound) {
		return nil, ErrNotFound
	}
	return value, err
}

// Put writes a key. The leader applies it locally and replicates it
// asynchronously; a follower proxies it to the leader.
func (s *Shard) Put(ctx context.Context, key string, value []byte) error {
	if !s.isLeader {
		if s.leaderClient == nil {
			return ErrReadOnly
		}
		return s.leaderClient.ForwardPut(ctx, key, value)
	}
	if s.waiting.Load() {
		return ErrRecovering
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.engine.Put(key, value); err != nil {
		return err
	}
	s.replicate(LogEntry{
		Term:      s.engine.Term(),
		SeqNum:    s.engine.LastSeq(),
		Operation: "PUT",
		Key:       key,
		Value:     value,
	})
	return nil
}

// Delete removes a key, following the same path as Put.
func (s *Shard) Delete(ctx context.Context, key string) error {
	if !s.isLeader {
		if s.leaderClient == nil {
			return ErrReadOnly
		}
		return s.leaderClient.ForwardDelete(ctx, key)
	}
	if s.waiting.Load() {
		return ErrRecovering
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	err := s.engine.Delete(key)
	if errors.Is(err, storageengine.ErrKeyNotFound) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	s.replicate(LogEntry{
		Term:      s.engine.Term(),
		SeqNum:    s.engine.LastSeq(),
		Operation: "DELETE",
		Key:       key,
	})
	return nil
}

// ReplicateEntry applies an inbound replication entry from the leader directly
// to the storage engine, under the leader's sequence number. It bypasses the
// isLeader guard — this path is only reachable via the gRPC ReplicateEntry RPC,
// not from client-facing requests.
//
// An entry this shard already has is skipped and reported as applied, because the
// leader sends an entry again when it did not see the reply. An entry that does
// not directly follow the last one, or has another term, is refused, and the shard starts catching up
// with its leader in the background. The leader keeps retrying meanwhile.
func (s *Shard) ReplicateEntry(entry LogEntry) error {
	en, err := entry.toEngine()
	if err != nil {
		return err
	}
	if s.isLeader {
		return fmt.Errorf("%w: this node does", ErrNotLeader)
	}
	if !s.ownsKey(entry.Key) {
		return fmt.Errorf("%w: %q", ErrWrongShard, entry.Key)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.leaderSeq.Store(max(s.leaderSeq.Load(), entry.SeqNum))
	if s.recovering {
		return ErrRecovering
	}
	if term := s.engine.Term(); entry.Term != term {
		s.catchUpLater()
		return fmt.Errorf("%w: got term %q, have %q", ErrOutOfSync, entry.Term, term)
	}
	last := s.engine.LastSeq()
	if entry.SeqNum <= last {
		return nil
	}
	if entry.SeqNum > last+1 {
		s.catchUpLater()
		return fmt.Errorf("%w: got seq %d after %d", ErrOutOfSync, entry.SeqNum, last)
	}
	return s.engine.Apply([]storageengine.Entry{en})
}

// CheckLeader returns ErrNotLeader unless nodeID leads this shard.
func (s *Shard) CheckLeader(nodeID string) error {
	if s.leaderID != "" && nodeID != s.leaderID {
		return fmt.Errorf("%w: %q sent it, %q leads", ErrNotLeader, nodeID, s.leaderID)
	}
	return nil
}

// GetSeqNum returns the sequence number of the newest write in this shard's
// engine. It survives restarts.
func (s *Shard) GetSeqNum() uint64 {
	return s.engine.LastSeq()
}

// replicate queues an entry for every follower. It does not wait for them.
// Callers hold writeMu.
func (s *Shard) replicate(entry LogEntry) {
	for _, r := range s.replicators {
		r.enqueue(entry)
	}
}
