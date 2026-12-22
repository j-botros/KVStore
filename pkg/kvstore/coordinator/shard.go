package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// writePatience is how long a write waits for a node that can take it. Electing a
// new leader takes one to two seconds.
const writePatience = 5 * time.Second

// answerPatience is how long a write that was passed on may take once the shard has
// another leader. The old one can still answer then, unless it hangs.
const answerPatience = time.Second

// ShardConfig describes this node's copy of one shard.
type ShardConfig struct {
	ID     string
	MinKey string // inclusive; "" means no lower bound
	MaxKey string // exclusive; "" means no upper bound

	NodeID    string
	Peers     map[string]NodeClient // the other nodes of the shard, by ID
	Preferred string                // the node that leads the shard when it can

	Engine  *storageengine.StorageEngine // holds only this shard's data
	RaftDir string                       // where to keep the Raft log

	Tick     time.Duration // the unit of Raft's timeouts; 0 means the default
	LogBytes int64         // how large the Raft log may get; 0 means the default
}

// Shard is this node's copy of one shard. The nodes of a shard form a Raft group:
// they elect a leader, and a write is done once a majority of them has it on disk.
// A node in several shards has one Shard for each, and they share no state.
type Shard struct {
	id     string
	minKey string
	maxKey string
	nodeID string
	peers  map[string]NodeClient
	engine *storageengine.StorageEngine
	log    *slog.Logger
	group  *group // runs Raft

	ready atomic.Bool // the data is recent enough to serve reads

	mu      sync.Mutex
	leader  string        // the shard's leader, or "" if none is known
	changed chan struct{} // closed when leader changes
	stats   ShardStatus

	ctx   context.Context // ends when the shard closes
	close context.CancelFunc
	bg    sync.WaitGroup // background goroutines
}

// ShardStatus describes this node's copy of a shard.
type ShardStatus struct {
	ShardID       string
	Ready         bool   // serves reads
	Leader        string // "" if none is known
	IsLeader      bool   // this node leads the shard
	Term          uint64
	LeaderChanges uint64 // since this node started

	// Lag is how many committed writes this copy lacks, as far as this node knows.
	Lag uint64
	// Pending is, on the leader, how many writes each other node still lacks.
	Pending map[string]uint64
}

// NewShard opens this node's copy of a shard. It does nothing until Start.
func NewShard(cfg ShardConfig) (*Shard, error) {
	s := &Shard{
		id:      cfg.ID,
		minKey:  cfg.MinKey,
		maxKey:  cfg.MaxKey,
		nodeID:  cfg.NodeID,
		peers:   cfg.Peers,
		engine:  cfg.Engine,
		log:     slog.With("shard", cfg.ID),
		changed: make(chan struct{}),
		stats:   ShardStatus{ShardID: cfg.ID},
	}
	s.ctx, s.close = context.WithCancel(context.Background())
	g, err := newGroup(s, cfg)
	if err != nil {
		return nil, fmt.Errorf("shard %s: %w", cfg.ID, err)
	}
	s.group = g
	return s, nil
}

// Start joins the shard's group. This node's gRPC server must already be running.
func (s *Shard) Start() { s.group.start() }

// HandOver makes another node lead the shard if this one does, so that a planned stop
// does not cost the clients an election. It returns once that is done, or ctx ends.
func (s *Shard) HandOver(ctx context.Context) error {
	for {
		leader, changed := s.currentLeader()
		if leader != s.nodeID || len(s.peers) == 0 {
			return nil
		}
		s.group.call(func() {
			if !s.group.raft.Transferring() {
				s.group.raft.TransferAny()
			}
		})
		select {
		case <-changed:
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("shard %s: no other node took over: %w", s.id, ctx.Err())
		}
	}
}

// Close leaves the group and closes the engine. The shard must not be used
// afterwards.
func (s *Shard) Close() {
	s.close()
	s.bg.Wait()
	s.engine.Close()
	s.group.storage.Close()
}

// Ready reports whether this node serves reads of the shard. A new or damaged node
// first has to get the data, and any other to catch up.
func (s *Shard) Ready() bool { return s.ready.Load() }

// Status describes this node's copy of the shard. It can be a moment old.
func (s *Shard) Status() ShardStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.Leader, st.IsLeader, st.Ready = s.leader, s.leader == s.nodeID, s.ready.Load()
	return st
}

// ownsKey reports whether key falls in this shard's range [minKey, maxKey).
func (s *Shard) ownsKey(key string) bool {
	return inRange(key, s.minKey, s.maxKey)
}

// inRange reports whether key is in [minKey, maxKey). An empty bound is open.
func inRange(key, minKey, maxKey string) bool {
	return key >= minKey && (maxKey == "" || key < maxKey)
}

// Get reads a key from this node's copy, which can lag behind the leader's.
func (s *Shard) Get(key string) ([]byte, error) {
	if !s.ready.Load() {
		return nil, ErrRecovering
	}
	value, err := s.engine.Get(key)
	if errors.Is(err, storageengine.ErrKeyNotFound) {
		return nil, ErrNotFound
	}
	return value, err
}

// readers returns the other nodes of the shard, the leader first.
func (s *Shard) readers() []NodeClient {
	leader, _ := s.currentLeader()
	var out []NodeClient
	if n := s.peers[leader]; n != nil {
		out = append(out, n)
	}
	for id, n := range s.peers {
		if id != leader {
			out = append(out, n)
		}
	}
	return out
}

func (s *Shard) currentLeader() (id string, changed <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.leader, s.changed
}

func (s *Shard) setLeader(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == s.leader {
		return
	}
	s.leader = id
	if id != "" {
		s.stats.LeaderChanges++
		s.log.Info("the shard has a new leader", "leader", id, "term", s.group.raft.Term())
	} else {
		s.log.Warn("the shard has no leader")
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

// write has the leader of the shard carry out a write, wherever that is. forward
// passes the write on to a node.
func (s *Shard) write(ctx context.Context, w write) error {
	return retryWrite(ctx, func() (error, <-chan struct{}) {
		leader, changed := s.currentLeader()
		switch leader {
		case "":
			return ErrNotLeader, changed
		case s.nodeID:
			return s.group.propose(ctx, w.command()), changed
		}
		return s.passOn(ctx, w, leader, changed), changed
	})
}

// passOn sends a write to the leader and waits for the answer, but not much longer
// than that node leads the shard.
func (s *Shard) passOn(ctx context.Context, w write, leader string, changed <-chan struct{}) error {
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-callCtx.Done():
			return
		case <-changed:
		}
		select {
		case <-callCtx.Done():
		case <-time.After(answerPatience):
			cancel()
		}
	}()
	err := w.forward(callCtx, s.peers[leader])
	if err != nil && callCtx.Err() != nil && ctx.Err() == nil {
		return fmt.Errorf("%w: %s stopped answering", ErrUncertain, leader)
	}
	return err
}

// writeHere carries out a write if this node leads the shard. It never passes the
// write on, so nodes that disagree about the leader cannot send it in circles.
func (s *Shard) writeHere(ctx context.Context, w write) error {
	return s.group.propose(ctx, w.command())
}

// retryWrite calls try until the write is done, has failed, or may have been done.
// Between two calls it waits a moment, or until the channel that try returned is
// closed.
func retryWrite(ctx context.Context, try func() (error, <-chan struct{})) error {
	patience := time.NewTimer(writePatience)
	defer patience.Stop()
	for {
		err, changed := try()
		if !notDone(err) {
			return err
		}
		select {
		case <-ctx.Done():
			// Unlike most writes that run out of time, this one was certainly not done.
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		case <-patience.C:
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		case <-changed:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// write is a PUT or DELETE.
type write struct {
	op    byte
	key   string
	value []byte
}

func (w write) command() []byte { return encodeCommand(w.op, w.key, w.value) }

func (w write) forward(ctx context.Context, to NodeClient) error {
	if w.op == opDelete {
		return to.ForwardDelete(ctx, w.key)
	}
	return to.ForwardPut(ctx, w.key, w.value)
}

// LastSeq returns the log index of the newest write in this node's copy.
func (s *Shard) LastSeq() uint64 { return s.engine.LastSeq() }

// ReceiveRaft takes messages from the other nodes of the shard.
func (s *Shard) ReceiveRaft(ctx context.Context, ms []raft.Message) error {
	select {
	case s.group.inbox <- ms:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return ErrUnavailable
	}
}
