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

	// positionTimeout bounds asking a peer for its position.
	positionTimeout = 2 * time.Second

	// leaderPatience is how long a leader without its data insists on hearing from
	// every follower. After that one is enough.
	leaderPatience = 10 * time.Second

	// Time between two attempts to recover, and between a follower's checks that it
	// still keeps up with its leader.
	recoveryRetryDelay = 250 * time.Millisecond
	followerCheckDelay = 5 * time.Second
)

/* ====================================================================================
	DONOR
==================================================================================== */

// Position tells a peer how far this shard's log has got. A leader that still
// needs to recover itself returns ErrRecovering.
func (s *Shard) Position() (Position, error) {
	if s.isLeader && s.waiting.Load() {
		return Position{}, ErrRecovering
	}
	return s.position(), nil
}

// position returns how far this shard's log has got. It survives restarts. The
// data of a damaged follower matches no term, so it reports none.
func (s *Shard) position() Position {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	pos := Position{Term: s.engine.Term(), SeqNum: s.engine.LastSeq()}
	if !s.isLeader && s.engine.Damaged() {
		pos.Term = ""
	}
	return pos
}

// Replay brings a peer at position from up to date. It sends the writes the peer
// is missing if they are known and few enough, and otherwise a full copy, as of
// when the call started. Writes continue meanwhile. The final chunk may be empty.
func (s *Shard) Replay(from Position, send func(ReplayChunk) error) error {
	if s.isLeader && s.waiting.Load() {
		return ErrRecovering
	}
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

// Start recovers the shard in the background and keeps a follower up to date from
// then on. Until the shard has usable data it refuses client requests. Its peers
// must be able to reach this node by now, as they may be waiting for it too.
func (s *Shard) Start() {
	s.waiting.Store(true)
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		s.maintain()
	}()
}

// Ready reports whether the shard serves client requests.
func (s *Shard) Ready() bool { return !s.waiting.Load() }

func (s *Shard) maintain() {
	started, lastErr := time.Now(), ""
	for {
		ctx, cancel := context.WithTimeout(s.ctx, catchUpTimeout)
		err := s.recover(ctx, recoverOptions{
			allFollowers: time.Since(started) < leaderPatience,
			onlyIfStuck:  s.Ready(),
		})
		cancel()
		if s.ctx.Err() != nil {
			return
		}

		if err != nil && err.Error() != lastErr { // log once per problem, not per attempt
			log.Printf("shard %s: recovery will be retried: %v", s.id, err)
			lastErr = err.Error()
		} else if err == nil {
			lastErr = ""
		}
		if s.waiting.Load() && (err == nil || s.canServeStale()) {
			s.waiting.Store(false)
			log.Printf("shard %s: ready at seq=%d", s.id, s.GetSeqNum())
		}
		if err == nil && s.isLeader {
			return // from here on the leader's own data is the reference
		}

		delay := s.checkDelay
		if err != nil {
			delay = recoveryRetryDelay
		}
		select {
		case <-time.After(delay):
		case <-s.ctx.Done():
			return
		}
	}
}

// canServeStale reports whether a follower that cannot reach its leader may serve
// what it has: complete data that is possibly out of date.
func (s *Shard) canServeStale() bool {
	return !s.isLeader && s.GetSeqNum() > 0 && !s.engine.Damaged()
}

// catchUpLater recovers from the leader in the background, unless that is already
// happening. Callers hold writeMu.
func (s *Shard) catchUpLater() {
	if s.ctx.Err() != nil || !s.catchingUp.CompareAndSwap(false, true) {
		return
	}
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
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
	return s.recover(ctx, recoverOptions{})
}

type recoverOptions struct {
	allFollowers bool // a leader needs an answer from every follower, not just one
	onlyIfStuck  bool // a follower that is behind but progressing is left alone
}

func (s *Shard) recover(ctx context.Context, o recoverOptions) error {
	s.recoverMu.Lock()
	defer s.recoverMu.Unlock()
	if s.isLeader {
		return s.recoverLeader(ctx, o.allFollowers)
	}
	return s.recoverFollower(ctx, o.onlyIfStuck)
}

func askPosition(ctx context.Context, peer NodeClient) (Position, error) {
	ctx, cancel := context.WithTimeout(ctx, positionTimeout)
	defer cancel()
	return peer.Position(ctx)
}

func (s *Shard) recoverLeader(ctx context.Context, needAll bool) error {
	mine, damaged := s.position(), s.engine.Damaged()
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
	var lastErr error
	for _, f := range s.followers {
		pos, err := askPosition(ctx, f)
		if err != nil {
			lastErr = err
			continue
		}
		answers++
		newestTerm = max(newestTerm, pos.Term)
		if pos.SeqNum > 0 && (best == nil || pos.Term > bestPos.Term ||
			(pos.Term == bestPos.Term && pos.SeqNum > bestPos.SeqNum)) {
			best, bestPos = f, pos
		}
	}

	// Going on without hearing from a follower could lose the only copy of the data.
	if answers == 0 || (needAll && answers < len(s.followers)) {
		return fmt.Errorf("the leader has incomplete data, and only %d of %d followers answered: %w",
			answers, len(s.followers), lastErr)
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
		return fmt.Errorf("leader recovery from a follower failed: %w", err)
	}
	log.Printf("shard %s: leader recovered up to seq=%d", s.id, s.GetSeqNum())
	return nil
}

func (s *Shard) recoverFollower(ctx context.Context, onlyIfStuck bool) error {
	if s.leaderClient == nil {
		return nil
	}
	leader, err := askPosition(ctx, s.leaderClient)
	if err != nil {
		return fmt.Errorf("ask the leader for its position: %w", err)
	}
	s.leaderSeq.Store(leader.SeqNum)
	mine, damaged := s.position(), s.engine.Damaged()
	progressed := mine != s.lastChecked
	s.lastChecked = mine
	if mine.Term == leader.Term && !damaged &&
		(mine.SeqNum >= leader.SeqNum || (onlyIfStuck && progressed)) {
		return nil
	}
	if leader.SeqNum == 0 && mine.SeqNum > 0 {
		// Never throw data away for nothing.
		if progressed {
			log.Printf("shard %s: the leader is empty; keeping local data up to seq=%d", s.id, mine.SeqNum)
		}
		return nil
	}

	log.Printf("shard %s: follower is out of date (seq=%d term=%q damaged=%v; leader seq=%d term=%q); recovering",
		s.id, mine.SeqNum, mine.Term, damaged, leader.SeqNum, leader.Term)
	// A damaged follower has no term here, so it gets a full copy.
	if err := s.syncFrom(ctx, s.leaderClient, mine, ""); err != nil {
		return fmt.Errorf("recover from the leader: %w", err)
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
