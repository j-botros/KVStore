package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log"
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

	writeMu    sync.Mutex                    // keeps the engine and the replication queues in the same order
	recovering bool                          // local data is being replaced; guarded by writeMu
	snapshot   *storageengine.SnapshotWriter // a copy being received; guarded by writeMu

	recoverMu  sync.Mutex  // held during a recovery, so only one runs at a time
	catchingUp atomic.Bool // a background recovery is running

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
// leader sends an entry again when it did not see the reply. An entry that does
// not directly follow the last one is refused, and the shard starts catching up
// with its leader in the background. The leader keeps retrying meanwhile.
func (s *Shard) ReplicateEntry(entry LogEntry) error {
	en := storageengine.Entry{Seq: entry.SeqNum, Key: entry.Key, Value: entry.Value}
	switch entry.Operation {
	case "PUT":
	case "DELETE":
		en.Value, en.Tombstone = nil, true
	default:
		return fmt.Errorf("unknown replication operation %q", entry.Operation)
	}

	if s.isLeader {
		return fmt.Errorf("%w: this node does", ErrNotLeader)
	}
	if !s.ownsKey(entry.Key) {
		return fmt.Errorf("%w: %q", ErrWrongShard, entry.Key)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.recovering {
		return ErrRecovering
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

// catchUpTimeout bounds one background recovery, in case the leader hangs.
const catchUpTimeout = 10 * time.Minute

// catchUpLater recovers from the leader in the background, unless that is already
// happening.
func (s *Shard) catchUpLater() {
	if !s.catchingUp.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer s.catchingUp.Store(false)
		ctx, cancel := context.WithTimeout(s.ctx, catchUpTimeout)
		defer cancel()
		if err := s.RecoverIfNeeded(ctx); err != nil {
			log.Printf("shard %s: catching up with the leader failed: %v", s.id, err)
		}
	}()
}

// GetSeqNum returns the sequence number of the newest write in this shard's
// engine. It survives restarts.
func (s *Shard) GetSeqNum() uint64 {
	return s.engine.LastSeq()
}

// A replay batch is sent once it reaches either limit. The size limit keeps
// batches well below the largest message gRPC accepts.
const (
	maxBatchEntries = 500
	maxBatchBytes   = 1 << 20
)

// Replay sends a full copy of this shard's data in batches, as it was when the
// call started. Writes continue meanwhile and are not part of the copy. The final
// batch may be empty. Only it carries the copy's sequence number.
func (s *Shard) Replay(send func(seqNum uint64, entries []LogEntry, isLast bool) error) error {
	view, err := s.engine.NewView()
	if err != nil {
		return err
	}
	defer view.Close()

	var batch []LogEntry
	size := 0
	err = view.Live(func(en storageengine.Entry) error {
		e := LogEntry{SeqNum: en.Seq, Operation: "PUT", Key: en.Key, Value: en.Value}
		batch = append(batch, e)
		size += entryBytes(e)
		if len(batch) == maxBatchEntries || size >= maxBatchBytes {
			if err := send(0, batch, false); err != nil {
				return err
			}
			batch, size = nil, 0
		}
		return nil
	})
	if err != nil {
		return err
	}
	return send(view.LastSeq(), batch, true)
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
	// Entries applied from here on could be newer than the copy and get lost when
	// it replaces them, so refuse them until it is in place.
	s.writeMu.Lock()
	s.recovering = true
	s.writeMu.Unlock()

	err := peer.ReplaySnapshot(ctx, s.GetSeqNum(), s.ApplySnapshot)

	// A stream that ended early leaves an unfinished snapshot behind.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err == nil && s.snapshot != nil {
		err = errors.New("the snapshot ended before its final batch")
	}
	s.discardSnapshotLocked()
	s.recovering = false
	return err
}

// RecoverIfNeeded checks if this node needs to synchronize state with shard peers:
//   - If this node is a leader with no local data on disk (clean start / disk wipe),
//     it queries all followers to find the one with the highest sequence number and
//     recovers the full snapshot from that follower (peer-assisted leader recovery).
//   - If this node is a follower, it checks with the shard leader and applies a snapshot
//     if its sequence number is behind or its storage engine lost data to corruption.
func (s *Shard) RecoverIfNeeded(ctx context.Context) error {
	s.recoverMu.Lock()
	defer s.recoverMu.Unlock()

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
