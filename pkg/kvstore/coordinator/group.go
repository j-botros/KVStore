package coordinator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"
)

const (
	defaultTick    = 100 * time.Millisecond
	electionTicks  = 10  // a leader is missed after one to two seconds
	rebalanceTicks = 100 // the preferred node leads again after keeping up this long

	maxAppendBytes  = 1 << 20
	maxInflight     = 64
	maxPendingBytes = 64 << 20

	// The log is compacted once it exceeds this, down to about half. A node that missed
	// more than is left gets a full copy.
	defaultLogBytes = 64 << 20

	// leaderPatience is how long a node waits for a leader before it serves reads from
	// the data it has.
	leaderPatience = 10 * time.Second

	diskRetryDelay = time.Second
)

// group runs this node's part of a shard's Raft group. One goroutine owns all of it;
// the others talk to it through the channels.
type group struct {
	shard   *Shard
	engine  *storageengine.StorageEngine
	raft    *raft.Raft
	storage *raft.Storage
	tick    time.Duration
	ticks   int
	maxLog  int64 // see defaultLogBytes

	inbox     chan []raft.Message
	proposals chan proposal
	calls     chan func()
	outboxes  map[string]*outbox
	waiters   map[uint64]waiter // open proposals, by log index
	fetching  bool              // a snapshot is on its way
}

type proposal struct {
	command []byte
	done    chan error // receives one result; has room for it
}

type waiter struct {
	term uint64
	done chan error
}

func newGroup(s *Shard, cfg ShardConfig) (*group, error) {
	cfg.Tick = cmp.Or(cfg.Tick, defaultTick)
	cfg.LogBytes = cmp.Or(cfg.LogBytes, defaultLogBytes)
	storage, rc, err := openLog(cfg)
	if err != nil {
		return nil, err
	}
	rc.ID, rc.Preferred, rc.Members = cfg.NodeID, cfg.Preferred, []string{cfg.NodeID}
	for id := range cfg.Peers {
		rc.Members = append(rc.Members, id)
	}
	slices.Sort(rc.Members)
	rc.ElectionTicks, rc.RebalanceTicks = electionTicks, rebalanceTicks
	rc.MaxAppendBytes, rc.MaxInflight, rc.MaxPendingBytes = maxAppendBytes, maxInflight, maxPendingBytes
	rc.Rand = rand.IntN

	g := &group{
		shard: s, engine: cfg.Engine, raft: raft.New(rc), storage: storage,
		tick: cfg.Tick, maxLog: cfg.LogBytes,
		inbox:     make(chan []raft.Message, 64),
		proposals: make(chan proposal, 64),
		calls:     make(chan func()),
		outboxes:  map[string]*outbox{},
		waiters:   map[uint64]waiter{},
	}
	for id, client := range cfg.Peers {
		g.outboxes[id] = newOutbox(g, id, client)
	}
	return g, nil
}

// openLog opens the Raft log and makes it agree with the engine, which hold different
// parts of the same data.
func openLog(cfg ShardConfig) (*raft.Storage, raft.Config, error) {
	storage, st, err := raft.OpenStorage(cfg.RaftDir, cfg.LogBytes/8)
	if err != nil {
		return nil, raft.Config{}, err
	}
	applied := cfg.Engine.LastSeq()
	state := st.State
	log := raft.Config{Base: st.Base, BaseTerm: st.BaseTerm, Entries: st.Entries}
	restart := func(base, term uint64) error {
		log = raft.Config{Base: base, BaseTerm: term}
		return storage.Reset(base, term)
	}
	last := func() uint64 { return log.Base + uint64(len(log.Entries)) }

	if index, term, ok := parseSnapshotName(cfg.Engine.Term()); ok && index >= log.Base && !st.New {
		// The engine's data started as a snapshot. If the process died right after
		// installing it, the log is still the old one.
		have, known := log.BaseTerm, index == log.Base
		if index > log.Base && index <= last() {
			have, known = log.Entries[index-log.Base-1].Term, true
		}
		if !known || have != term {
			err = restart(index, term)
		}
	}
	switch {
	case err != nil:
	case st.New && applied > 0:
		// Data from before Raft, or the log was lost. Whether it is the newest data, or
		// even the same as the others have, only an election can tell.
		state.Joined, state.Repair = false, true
		err = restart(applied, oldTerm(cfg.Engine.Term()))
	case applied > last():
		// The end of the log was unreadable. The engine has those entries, though.
		state.Joined = false
		term := log.BaseTerm
		if n := len(log.Entries); n > 0 {
			term = log.Entries[n-1].Term
		}
		err = restart(applied, term)
	}
	if err == nil && (applied < log.Base || cfg.Engine.Damaged()) {
		state.Joined, state.Repair = false, true // entries are missing in the engine
	}
	if err == nil && (state != st.State || st.New) {
		err = storage.SaveState(state)
	}
	if err != nil {
		storage.Close()
		return nil, raft.Config{}, err
	}
	log.State, log.Applied = state, max(applied, log.Base)
	return storage, log, nil
}

// snapshotName is what the engine remembers about the snapshot its data started as.
func snapshotName(index, term uint64) string { return fmt.Sprintf("raft-%d-%d", term, index) }

func parseSnapshotName(name string) (index, term uint64, ok bool) {
	_, err := fmt.Sscanf(name, "raft-%d-%d", &term, &index)
	return index, term, err == nil
}

// oldTerm returns the term of data written before Raft, when terms looked like
// 0000000003-ab12cd34. It is at least 1, because data beats no data.
func oldTerm(name string) uint64 {
	if _, term, ok := parseSnapshotName(name); ok {
		return max(term, 1)
	}
	var n uint64
	_, _ = fmt.Sscanf(name, "%d-", &n)
	return max(n, 1)
}

func (g *group) start() {
	g.shard.bg.Add(1)
	go func() {
		defer g.shard.bg.Done()
		g.run()
	}()
	for _, o := range g.outboxes {
		o.start()
	}
}

func (g *group) run() {
	ticker := time.NewTicker(g.tick)
	defer ticker.Stop()
	for g.work() {
		g.publish()
		select {
		case <-g.shard.ctx.Done():
			return
		case ms := <-g.inbox:
			g.step(ms)
		case p := <-g.proposals:
			g.accept(p)
		case f := <-g.calls:
			f()
		case <-ticker.C:
			// Messages that came in while this node was busy count first, or it could
			// take a leader for dead that is not.
			g.stepAll()
			g.raft.Tick()
			g.ticks++
			g.compact()
		}
	}
}

// call runs f on the group's goroutine and waits for it. It returns false if the
// shard closes first.
func (g *group) call(f func()) bool {
	done := make(chan struct{})
	select {
	case g.calls <- func() { f(); close(done) }:
		<-done
		return true
	case <-g.shard.ctx.Done():
		return false
	}
}

func (g *group) step(ms []raft.Message) {
	for _, m := range ms {
		g.raft.Step(m)
	}
}

func (g *group) stepAll() {
	for {
		select {
		case ms := <-g.inbox:
			g.step(ms)
		default:
			return
		}
	}
}

/* ====================================================================================
	PROPOSALS
==================================================================================== */

// propose writes a command to the log and waits until it has been applied here.
func (g *group) propose(ctx context.Context, command []byte) error {
	p := proposal{command: command, done: make(chan error, 1)}
	select {
	case g.proposals <- p:
	case <-ctx.Done():
		return ctx.Err()
	case <-g.shard.ctx.Done():
		return ErrNotLeader
	}
	select {
	case err := <-p.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-g.shard.ctx.Done():
		return ErrUncertain
	}
}

// accept proposes p together with all others that are waiting, so that they share one
// disk write.
func (g *group) accept(p proposal) {
	batch, size := []proposal{p}, len(p.command)
	for more := true; more && size < maxAppendBytes; {
		select {
		case p := <-g.proposals:
			batch, size = append(batch, p), size+len(p.command)
		default:
			more = false
		}
	}
	commands := make([][]byte, len(batch))
	for i, p := range batch {
		commands[i] = p.command
	}
	first, err := g.raft.Propose(commands...)
	switch {
	case errors.Is(err, raft.ErrBusy):
		err = ErrBusy
	case err != nil:
		err = ErrNotLeader
	}
	for i, p := range batch {
		if err != nil {
			p.done <- err
		} else {
			g.waiters[first+uint64(i)] = waiter{g.raft.Term(), p.done}
		}
	}
}

/* ====================================================================================
	WORK
==================================================================================== */

// work does everything Raft asks for. It returns false if the shard closes.
func (g *group) work() bool {
	for g.raft.HasReady() {
		rd := g.raft.Ready()
		g.send(rd.Messages)
		if rd.State != nil && !g.retry("save the Raft state", func() error { return g.storage.SaveState(*rd.State) }) {
			return false
		}
		if !g.retry("write the Raft log", func() error { return g.storage.Append(rd.Entries) }) {
			return false
		}
		g.send(rd.AfterSync)
		if !g.apply(rd.Committed) {
			return false
		}
		g.raft.Advance(rd)
		if rd.Snapshot != nil && !g.fetching {
			g.fetchSnapshot(rd.Snapshot.From)
		}
	}
	return true
}

// retry repeats f until it succeeds. Meanwhile this node is silent, so if it leads the
// shard, another one takes over. It returns false if the shard closes.
func (g *group) retry(what string, f func() error) bool {
	for {
		err := f()
		if err == nil {
			return true
		}
		g.shard.log.Error("cannot "+what+"; this node pauses until it can", "error", err)
		select {
		case <-g.shard.ctx.Done():
			return false
		case <-time.After(diskRetryDelay):
		}
	}
}

func (g *group) send(ms []raft.Message) {
	for _, m := range ms {
		g.outboxes[m.To].add(m)
	}
}

// apply carries out committed writes in the engine and answers those who wait for
// them.
func (g *group) apply(entries []raft.Entry) bool {
	type answer struct {
		to  chan error
		err error
	}
	var batch []storageengine.Entry
	var answers []answer
	flush := func() bool {
		if !g.retry("apply writes", func() error { return g.engine.ApplyUnsynced(batch) }) {
			return false
		}
		for _, a := range answers {
			a.to <- a.err
		}
		batch, answers = nil, nil
		return true
	}

	for _, e := range entries {
		w, waiting := g.waiters[e.Index]
		delete(g.waiters, e.Index)
		if waiting && w.term != e.Term {
			w.done <- ErrNotLeader // another leader used this index, so the write is gone
			waiting = false
		}
		if len(e.Data) == 0 {
			continue
		}
		en, err := decodeCommand(e.Index, e.Data)
		if err != nil {
			g.shard.log.Error("skipping an entry", "error", err)
		} else if waiting && en.Tombstone {
			// Only the state right before the deletion tells whether the key was there.
			if !flush() {
				return false
			}
			if _, getErr := g.engine.Get(en.Key); errors.Is(getErr, storageengine.ErrKeyNotFound) {
				err = ErrNotFound
			}
		}
		if en.Seq > 0 {
			batch = append(batch, en)
		}
		if waiting {
			answers = append(answers, answer{w.done, err})
		}
	}
	return flush()
}

// publish makes the group's state visible to other goroutines.
func (g *group) publish() {
	s := g.shard
	if !s.ready.Load() {
		// Without a leader, old data is better than none. Not on a node that may have
		// lost data, though: it would deny that keys exist.
		stale := g.raft.Leader() == "" && g.raft.Joined() && time.Duration(g.ticks)*g.tick >= leaderPatience
		if stale || g.raft.CaughtUp() {
			s.ready.Store(true)
			s.log.Info("shard is ready", "seq", g.engine.LastSeq(), "may_be_outdated", stale)
		}
	}
	s.setLeader(g.raft.Leader())

	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Term, s.stats.Lag = g.raft.Term(), g.raft.Lag()
	s.stats.Pending = g.raft.Behind()
}

// compact drops old entries from the log when it has become too large.
func (g *group) compact() {
	size := g.storage.Bytes()
	if size <= g.maxLog {
		return
	}
	to := g.storage.Prefix(size - g.maxLog/2)
	if size < 4*g.maxLog {
		to = min(to, g.raft.Floor()) // spare nodes that are catching up another full copy
	}
	if !g.storage.Frees(to) {
		return
	}
	// The engine writes without waiting for the disk, and relies on the log for what a
	// crash undoes.
	durable, err := g.engine.Sync()
	if err != nil {
		g.shard.log.Error("cannot sync the engine; keeping the Raft log", "error", err)
		return
	}
	to = min(to, durable)
	term, ok := g.raft.EntryTerm(to)
	if !ok || !g.storage.Frees(to) {
		return
	}
	if err := g.storage.Compact(to, term); err != nil {
		g.shard.log.Error("cannot compact the Raft log", "error", err)
		return
	}
	g.raft.Compact(to)
	g.shard.log.Info("compacted the Raft log", "up_to", to, "bytes_before", size, "bytes", g.storage.Bytes())
}
