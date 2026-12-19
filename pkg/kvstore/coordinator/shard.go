package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// ShardConfig describes this node's copy of one shard.
type ShardConfig struct {
	ID       string
	MinKey   string // inclusive; "" means no lower bound
	MaxKey   string // exclusive; "" means no upper bound
	IsLeader bool

	Engine       *storageengine.StorageEngine // holds only this shard's data
	LeaderClient NodeClient                   // the shard's leader; set only on followers
	Followers    []NodeClient                 // the shard's followers; set only on the leader
}

// Shard is this node's copy of one shard: its data, its role and its peers.
// A node in several shards has one Shard for each, and they share no state.
type Shard struct {
	id       string
	minKey   string
	maxKey   string
	isLeader bool

	engine       *storageengine.StorageEngine
	leaderClient NodeClient
	followers    []NodeClient
	replicators  []*replicator // one per follower

	writeMu sync.Mutex    // keeps the engine, seqNum and the replication queues in the same order
	seqNum  atomic.Uint64 // monotonically increasing log index for replication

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
		engine:       cfg.Engine,
		leaderClient: cfg.LeaderClient,
		followers:    cfg.Followers,
	}
	s.ctx, s.close = context.WithCancel(context.Background())
	for _, f := range cfg.Followers {
		s.replicators = append(s.replicators, newReplicator(s.ctx, s.id, f))
	}
	return s
}

// Close stops replication. Entries still queued are not sent.
func (s *Shard) Close() { s.close() }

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

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.engine.Put(key, value); err != nil {
		return err
	}
	s.replicate(LogEntry{
		SeqNum:    s.seqNum.Add(1),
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
		SeqNum:    s.seqNum.Add(1),
		Operation: "DELETE",
		Key:       key,
	})
	return nil
}

// ReplicateEntry applies an inbound replication entry from the leader directly
// to the storage engine. It bypasses the isLeader guard — this path is only
// reachable via the gRPC ReplicateEntry RPC, not from client-facing requests.
func (s *Shard) ReplicateEntry(entry LogEntry) error {
	switch entry.Operation {
	case "PUT":
		return s.engine.Put(entry.Key, entry.Value)
	case "DELETE":
		err := s.engine.Delete(entry.Key)
		if errors.Is(err, storageengine.ErrKeyNotFound) {
			return nil // idempotent: already absent is fine
		}
		return err
	default:
		return fmt.Errorf("unknown replication operation %q", entry.Operation)
	}
}

// Return sequence number.
// Used for searching for the latest seqNum in a node.
func (s *Shard) GetSeqNum() uint64 {
	return s.seqNum.Load()
}

// Scan iterates every live key-value pair in this shard's storage engine.
// The yield callback is called once per entry; returning a non-nil error
// from yield aborts the scan and Scan returns that error.
func (s *Shard) Scan(yield func(key string, value []byte) error) error {
	return s.engine.Scan(yield)
}

// Applies a single batch of entries from a recovery snapshot.
func (s *Shard) ApplySnapshot(donorSeqNum uint64, entries []LogEntry, isFinal bool) error {
	for _, e := range entries {
		if err := s.engine.Put(e.Key, e.Value); err != nil {
			return err
		}
	}
	if isFinal {
		s.seqNum.Store(donorSeqNum)
	}
	return nil
}

// RecoverIfNeeded checks if this node needs to synchronize state with shard peers:
//   - If this node is a leader with no local data on disk (clean start / disk wipe),
//     it queries all followers to find the one with the highest sequence number and
//     recovers the full snapshot from that follower (peer-assisted leader recovery).
//   - If this node is a follower, it checks with the shard leader and applies a snapshot
//     if it has no local data or its sequence number is behind.
func (s *Shard) RecoverIfNeeded(ctx context.Context) error {
	stats := s.engine.Stats()
	hasLocalData := stats.SstableDiskUsageBytes > 0 || stats.WalSizeBytes > 0 || stats.MemtableSizeBytes > 0 || stats.KeysTotal > 0

	// Leader Recovery: Peer-assisted recovery from most up-to-date follower

	if s.isLeader {
		// If the leader already has local data, it recovered from its own WAL/SSTables.
		if hasLocalData || len(s.followers) == 0 {
			return nil
		}

		var bestPeer NodeClient
		var maxSeq uint64

		// Poll all followers to find the one with the highest sequence number
		for _, follower := range s.followers {
			seq, err := follower.GetSeqNum(ctx)
			if err != nil {
				log.Printf("RecoverIfNeeded: failed to get seqnum from follower: %v", err)
				continue
			}
			if seq > maxSeq {
				maxSeq = seq
				bestPeer = follower
			}
		}

		if bestPeer != nil && maxSeq > 0 {
			log.Printf("RecoverIfNeeded: leader disk is empty; recovering from follower with highest seq=%d...", maxSeq)
			if err := bestPeer.ReplaySnapshot(ctx, 0, s.ApplySnapshot); err != nil {
				return fmt.Errorf("RecoverIfNeeded: leader recovery from follower failed: %w", err)
			}
			log.Printf("RecoverIfNeeded: leader successfully recovered state up to seq=%d.", s.GetSeqNum())
		}

		return nil
	}

	// -------------------------------------------------------------------------
	// 2. Follower Recovery: Recover from shard leader
	// -------------------------------------------------------------------------
	if s.leaderClient == nil {
		return nil
	}

	leaderSeq, err := s.leaderClient.GetSeqNum(ctx)
	if err != nil {
		return fmt.Errorf("RecoverIfNeeded: query leader seqnum: %w", err)
	}

	mySeq := s.GetSeqNum()

	// If the leader has data (leaderSeq > 0) and this node has no data on disk
	// (or is behind), apply the recovery snapshot.
	if leaderSeq > 0 && (!hasLocalData || mySeq < leaderSeq) {
		log.Printf("RecoverIfNeeded: follower node is behind leader (local seq=%d hasLocalData=%v, leader seq=%d). Initiating snapshot recovery...",
			mySeq, hasLocalData, leaderSeq)

		err := s.leaderClient.ReplaySnapshot(ctx, mySeq, s.ApplySnapshot)
		if err != nil {
			return fmt.Errorf("RecoverIfNeeded: apply snapshot: %w", err)
		}
		log.Printf("RecoverIfNeeded: snapshot recovery completed successfully. Node synced at seq=%d.", s.GetSeqNum())
	}

	return nil
}

// replicate queues an entry for every follower. It does not wait for them.
// Callers hold writeMu.
func (s *Shard) replicate(entry LogEntry) {
	for _, r := range s.replicators {
		r.enqueue(entry)
	}
}
