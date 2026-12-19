package coordinator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"time"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// Position says how far a copy of a shard's log has got.
//
// Term names the history the log belongs to. Copies with the same term hold the
// same write at every sequence number both have reached, so the one that is
// behind only needs the missing writes. Different terms cannot be compared.
type Position struct {
	Term   string
	SeqNum uint64
}

// ReplayChunk is one batch of a recovery stream.
type ReplayChunk struct {
	Donor   Position   // where the receiver ends up; set in every chunk
	Delta   bool       // the stream adds to the receiver's data instead of replacing it
	Entries []LogEntry // in key order, or in sequence order for a delta
	IsLast  bool
}

const (
	// A replay batch is sent once it reaches either limit. The size limit keeps
	// batches well below the largest message gRPC accepts.
	maxBatchEntries = 500
	maxBatchBytes   = 1 << 20

	// maxDeltaBytes bounds the memory used to sort missing entries. If they are
	// larger, a full copy is sent, which needs no sorting.
	maxDeltaBytes = 32 << 20

	// catchUpTimeout bounds one background recovery, in case the leader hangs.
	catchUpTimeout = 10 * time.Minute
)

/* ====================================================================================
	DONOR
==================================================================================== */

// Position returns how far this shard's log has got. It survives restarts.
func (s *Shard) Position() Position {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return Position{Term: s.engine.Term(), SeqNum: s.engine.LastSeq()}
}

// Replay brings a peer at position from up to date. It sends the writes the peer
// is missing if they are known and few enough, and otherwise a full copy, as of
// when the call started. Writes continue meanwhile. The final chunk may be empty.
func (s *Shard) Replay(from Position, send func(ReplayChunk) error) error {
	view, err := s.engine.NewView()
	if err != nil {
		return err
	}
	defer func() { view.Close() }()

	if from.Term != "" && from.Term == view.Term() && from.SeqNum <= view.LastSeq() {
		entries, ok, err := view.Since(from.SeqNum, maxDeltaBytes)
		if err != nil {
			return err
		}
		if ok {
			b := newBatcher(view, true, send)
			for _, en := range entries {
				if err := b.add(en); err != nil {
					return err
				}
			}
			return b.finish()
		}
		// A view can be read only once, so take another for the full copy.
		view.Close()
		if view, err = s.engine.NewView(); err != nil {
			view = &storageengine.View{}
			return err
		}
	}

	b := newBatcher(view, false, send)
	if err := view.Live(b.add); err != nil {
		return err
	}
	return b.finish()
}

// batcher groups entries into chunks of bounded size.
type batcher struct {
	chunk ReplayChunk
	size  int
	send  func(ReplayChunk) error
}

func newBatcher(v *storageengine.View, delta bool, send func(ReplayChunk) error) *batcher {
	return &batcher{
		chunk: ReplayChunk{Donor: Position{Term: v.Term(), SeqNum: v.LastSeq()}, Delta: delta},
		send:  send,
	}
}

func (b *batcher) add(en storageengine.Entry) error {
	e := LogEntry{Term: b.chunk.Donor.Term, SeqNum: en.Seq, Operation: "PUT", Key: en.Key, Value: en.Value}
	if en.Tombstone {
		e.Operation = "DELETE"
	}
	b.chunk.Entries = append(b.chunk.Entries, e)
	b.size += entryBytes(e)
	if len(b.chunk.Entries) < maxBatchEntries && b.size < maxBatchBytes {
		return nil
	}
	err := b.send(b.chunk)
	b.chunk.Entries, b.size = nil, 0
	return err
}

func (b *batcher) finish() error {
	b.chunk.IsLast = true
	return b.send(b.chunk)
}

/* ====================================================================================
	RECEIVER
==================================================================================== */

// errIncompleteDelta means a delta did not lead to the donor's position, so the
// shard needs a full copy.
var errIncompleteDelta = errors.New("the missing entries do not add up to the donor's position")

// syncFrom brings this shard up to date with a peer. A full copy is stored under
// newTerm, or under the peer's term if newTerm is "".
func (s *Shard) syncFrom(ctx context.Context, peer NodeClient, from Position, newTerm string) error {
	err := s.receive(ctx, peer, from, newTerm)
	if errors.Is(err, errIncompleteDelta) {
		log.Printf("shard %s: %v; requesting a full copy", s.id, err)
		err = s.receive(ctx, peer, Position{}, newTerm)
	}
	return err
}

func (s *Shard) receive(ctx context.Context, peer NodeClient, from Position, newTerm string) error {
	// Entries applied from here on could be newer than the copy and get lost when
	// it replaces them, so refuse them until it is in place.
	s.writeMu.Lock()
	s.recovering = true
	s.writeMu.Unlock()

	finished := false
	err := peer.Replay(ctx, from, func(c ReplayChunk) error {
		finished = c.IsLast
		if newTerm != "" {
			c.Donor.Term = newTerm
		}
		return s.applyChunk(c)
	})

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err == nil && !finished {
		err = errors.New("the stream ended before its final chunk")
	}
	s.discardSnapshotLocked()
	s.recovering = false
	return err
}

// applyChunk handles one chunk of a recovery stream. Deltas are applied right
// away: stopping halfway leaves a valid earlier position. Chunks of a full copy
// are kept aside until the final one, which replaces all local data in one step;
// until then, and after an error, the shard still has its old data.
func (s *Shard) applyChunk(c ReplayChunk) (err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	defer func() {
		if err != nil {
			s.discardSnapshotLocked()
		}
	}()

	entries := make([]storageengine.Entry, len(c.Entries))
	for i, e := range c.Entries {
		if entries[i], err = e.toEngine(); err != nil {
			return err
		}
	}

	if c.Delta {
		if err := s.engine.Apply(entries); err != nil {
			return err
		}
		if c.IsLast && s.engine.LastSeq() != c.Donor.SeqNum {
			return fmt.Errorf("%w: at seq %d, want %d", errIncompleteDelta, s.engine.LastSeq(), c.Donor.SeqNum)
		}
		return nil
	}

	if s.snapshot == nil {
		if s.snapshot, err = s.engine.NewSnapshot(); err != nil {
			return err
		}
	}
	if err := s.snapshot.Add(entries); err != nil {
		return err
	}
	if !c.IsLast {
		return nil
	}
	if err := s.snapshot.Commit(c.Donor.SeqNum, c.Donor.Term); err != nil {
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

/* ====================================================================================
	WHEN TO RECOVER
==================================================================================== */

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

// RecoverIfNeeded synchronizes this shard with its peers if its own data is
// missing, incomplete or behind. A leader recovers from its most up-to-date
// follower, a follower from its leader.
func (s *Shard) RecoverIfNeeded(ctx context.Context) error {
	s.recoverMu.Lock()
	defer s.recoverMu.Unlock()
	if s.isLeader {
		return s.recoverLeader(ctx)
	}
	return s.recoverFollower(ctx)
}

func (s *Shard) recoverLeader(ctx context.Context) error {
	mine, damaged := s.Position(), s.engine.Damaged()
	if len(s.followers) == 0 || (mine.SeqNum > 0 && !damaged) {
		if mine.Term == "" {
			return s.engine.SetTerm(nextTerm(""))
		}
		return nil // recovered from its own WAL and SSTables
	}

	// Find the most up-to-date follower. Later terms win over earlier ones.
	var best NodeClient
	var bestPos Position
	newestTerm, answers := mine.Term, 0
	for _, f := range s.followers {
		pos, err := f.Position(ctx)
		if err != nil {
			log.Printf("shard %s: recovery could not ask a follower for its position: %v", s.id, err)
			continue
		}
		answers++
		newestTerm = max(newestTerm, pos.Term)
		if pos.SeqNum > 0 && (best == nil || pos.Term > bestPos.Term ||
			(pos.Term == bestPos.Term && pos.SeqNum > bestPos.SeqNum)) {
			best, bestPos = f, pos
		}
	}

	// A damaged leader still has most of its data. Only replace it with a copy
	// that has at least as much.
	if best != nil && mine.SeqNum > 0 && (bestPos.Term != mine.Term || bestPos.SeqNum < mine.SeqNum) {
		best = nil
	}
	if best == nil {
		// Carry on with the data at hand. Followers may have writes this node lost,
		// under sequence numbers it is about to reuse, so start a new history.
		return s.engine.SetTerm(nextTerm(newestTerm))
	}

	// The same goes for followers that did not answer. If all did, none is ahead of
	// the copy, and its term can stay.
	newTerm := bestPos.Term
	if answers < len(s.followers) || newTerm == "" {
		newTerm = nextTerm(newestTerm)
	}
	log.Printf("shard %s: leader has incomplete data (seq=%d damaged=%v); recovering from the follower at seq=%d",
		s.id, mine.SeqNum, damaged, bestPos.SeqNum)
	if err := s.syncFrom(ctx, best, Position{}, newTerm); err != nil {
		return fmt.Errorf("shard %s: leader recovery from follower failed: %w", s.id, err)
	}
	log.Printf("shard %s: leader recovered up to seq=%d", s.id, s.GetSeqNum())
	return nil
}

func (s *Shard) recoverFollower(ctx context.Context) error {
	if s.leaderClient == nil {
		return nil
	}
	leader, err := s.leaderClient.Position(ctx)
	if err != nil {
		return fmt.Errorf("shard %s: ask the leader for its position: %w", s.id, err)
	}
	mine, damaged := s.Position(), s.engine.Damaged()
	if mine.Term == leader.Term && mine.SeqNum >= leader.SeqNum && !damaged {
		return nil
	}
	if leader.SeqNum == 0 && mine.SeqNum > 0 {
		// Never throw data away for nothing.
		log.Printf("shard %s: the leader is empty; keeping local data up to seq=%d", s.id, mine.SeqNum)
		return nil
	}

	log.Printf("shard %s: follower is out of date (seq=%d term=%q damaged=%v; leader seq=%d term=%q); recovering",
		s.id, mine.SeqNum, mine.Term, damaged, leader.SeqNum, leader.Term)
	from := mine
	if damaged {
		from = Position{} // entries are missing, so a delta would not do
	}
	if err := s.syncFrom(ctx, s.leaderClient, from, ""); err != nil {
		return fmt.Errorf("shard %s: recover from the leader: %w", s.id, err)
	}
	log.Printf("shard %s: follower recovered up to seq=%d", s.id, s.GetSeqNum())
	return nil
}

// nextTerm returns a term that sorts after prev and that no other node picks.
func nextTerm(prev string) string {
	var n uint64
	_, _ = fmt.Sscanf(prev, "%d-", &n) // "" counts as 0
	return fmt.Sprintf("%010d-%s", n+1, rand.Text()[:8])
}
