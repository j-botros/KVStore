package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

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

	writeMu  sync.Mutex                    // keeps the engine and the replication queues in the same order
	snapshot *storageengine.SnapshotWriter // a copy being received; guarded by writeMu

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
// leader sends an entry again when it did not see the reply.
func (s *Shard) ReplicateEntry(entry LogEntry) error {
	en := storageengine.Entry{Seq: entry.SeqNum, Key: entry.Key, Value: entry.Value}
	switch entry.Operation {
	case "PUT":
	case "DELETE":
		en.Value, en.Tombstone = nil, true
	default:
		return fmt.Errorf("unknown replication operation %q", entry.Operation)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if entry.SeqNum <= s.engine.LastSeq() {
		return nil
	}
	return s.engine.Apply([]storageengine.Entry{en})
}

// GetSeqNum returns the sequence number of the newest write in this shard's
// engine. It survives restarts.
func (s *Shard) GetSeqNum() uint64 {
	return s.engine.LastSeq()
}

// Scan iterates every live key-value pair in this shard's storage engine.
// The yield callback is called once per entry; returning a non-nil error
// from yield aborts the scan and Scan returns that error.
func (s *Shard) Scan(yield func(key string, value []byte) error) error {
	return s.engine.Scan(yield)
}

// ApplySnapshot receives one batch of a full copy of a peer's data. Batches are
// kept aside until the final one, which replaces all local data in one step and
// adopts the donor's sequence number. Until then, and after an error, the shard
// still has its old data.
func (s *Shard) ApplySnapshot(donorSeqNum uint64, entries []LogEntry, isFinal bool) (err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	defer func() {
		if err != nil {
			s.discardSnapshotLocked()
		}
	}()

	if s.snapshot == nil {
		if s.snapshot, err = s.engine.NewSnapshot(); err != nil {
			return err
		}
	}
	batch := make([]storageengine.Entry, len(entries))
	for i, e := range entries {
		batch[i] = storageengine.Entry{Seq: e.SeqNum, Key: e.Key, Value: e.Value}
	}
	if err := s.snapshot.Add(batch); err != nil {
		return err
	}
	if !isFinal {
		return nil
	}
	if err := s.snapshot.Commit(donorSeqNum); err != nil {
		return err
	}
	s.snapshot = nil
	return nil
}

func (s *Shard) discardSnapshotLocked() {
	if s.snapshot != nil {
		s.snapshot.Abort()
		s.snapshot = nil
	}
}

// copyFrom replaces this shard's data with a full copy of a peer's.
func (s *Shard) copyFrom(ctx context.Context, peer NodeClient) error {
	err := peer.ReplaySnapshot(ctx, s.GetSeqNum(), s.ApplySnapshot)

	// A stream that ended early leaves an unfinished snapshot behind.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err == nil && s.snapshot != nil {
		err = errors.New("the snapshot ended before its final batch")
	}
	s.discardSnapshotLocked()
	return err
}

// RecoverIfNeeded checks if this node needs to synchronize state with shard peers:
//   - If this node is a leader with no local data on disk (clean start / disk wipe),
//     it queries all followers to find the one with the highest sequence number and
//     recovers the full snapshot from that follower (peer-assisted leader recovery).
//   - If this node is a follower, it checks with the shard leader and applies a snapshot
//     if its sequence number is behind or its storage engine lost data to corruption.
func (s *Shard) RecoverIfNeeded(ctx context.Context) error {
	mySeq := s.GetSeqNum()

	// Leader Recovery: Peer-assisted recovery from most up-to-date follower

	if s.isLeader {
		// If the leader already has local data, it recovered from its own WAL/SSTables.
		if mySeq > 0 || len(s.followers) == 0 {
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
			if err := s.copyFrom(ctx, bestPeer); err != nil {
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

	// If the leader has data (leaderSeq > 0) and this node is behind or lost
	// entries, apply the recovery snapshot.
	damaged := s.engine.Damaged()
	if leaderSeq > 0 && (mySeq < leaderSeq || damaged) {
		log.Printf("RecoverIfNeeded: follower node is behind leader (local seq=%d damaged=%v, leader seq=%d). Initiating snapshot recovery...",
			mySeq, damaged, leaderSeq)

		if err := s.copyFrom(ctx, s.leaderClient); err != nil {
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
