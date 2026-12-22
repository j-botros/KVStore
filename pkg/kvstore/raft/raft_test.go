package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// group is a set of nodes with a perfect network, for tests of single rules. The
// simulation covers everything that goes wrong between them.
type group struct {
	t     *testing.T
	nodes map[string]*Raft
	ids   []string
	down  map[string]bool // messages from and to these are lost
	saved map[string]State
}

var joined = State{Joined: true}

func newGroup(t *testing.T, states ...State) *group {
	g := &group{t: t, nodes: map[string]*Raft{}, down: map[string]bool{}, saved: map[string]State{}}
	for i := range states {
		g.ids = append(g.ids, string(rune('a'+i)))
	}
	for i, id := range g.ids {
		g.add(id, states[i], nil)
	}
	return g
}

func (g *group) add(id string, st State, log []Entry) *Raft {
	// Fixed but different timeouts, or the nodes would tie in every election.
	delay := 3 * slices.Index(g.ids, id)
	n := New(Config{ID: id, Members: g.ids, ElectionTicks: 10, MaxAppendBytes: 1 << 10, MaxInflight: 4,
		MaxPendingBytes: 100, Rand: func(int) int { return delay }, State: st, Entries: log})
	g.nodes[id], g.saved[id] = n, st
	return n
}

// run does all pending work and delivers all messages, until nothing is left.
func (g *group) run() {
	for busy := true; busy; {
		busy = false
		for _, id := range g.ids {
			for n := g.nodes[id]; n.HasReady(); busy = true {
				rd := n.Ready()
				if rd.State != nil {
					g.saved[id] = *rd.State
				}
				n.Advance(rd)
				for _, m := range append(rd.Messages, rd.AfterSync...) {
					if !g.down[m.From] && !g.down[m.To] {
						g.nodes[m.To].Step(m)
					}
				}
			}
		}
	}
}

func (g *group) tick(id string, n int) {
	for range n {
		g.nodes[id].Tick()
		g.run()
	}
}

func (g *group) tickAll(n int) {
	for range n {
		for _, id := range g.ids {
			if !g.down[id] {
				g.nodes[id].Tick()
			}
		}
		g.run()
	}
}

func (g *group) elect(id string) {
	g.t.Helper()
	g.tick(id, g.nodes[id].timeout)
	if !g.nodes[id].IsLeader() {
		g.t.Fatalf("%s was not elected", id)
	}
}

func (g *group) propose(id, data string) uint64 {
	g.t.Helper()
	i, err := g.nodes[id].Propose([]byte(data))
	if err != nil {
		g.t.Fatal(err)
	}
	g.run()
	return i
}

func TestElectionAndReplication(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	i := g.propose("a", "x")
	for _, id := range g.ids {
		if n := g.nodes[id]; n.Leader() != "a" || n.Applied() != i {
			t.Errorf("%s follows %q and applied %d, want a and %d", id, n.Leader(), n.Applied(), i)
		}
	}
	if _, err := g.nodes["b"].Propose([]byte("y")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("Propose on a follower = %v", err)
	}
}

func TestLeaderFailure(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.down["a"] = true
	g.tick("c", 10) // so that c no longer expects to hear from a
	g.elect("b")
	i := g.propose("b", "x")
	if g.nodes["b"].Commit() != i {
		t.Error("two of three nodes cannot commit")
	}
	g.down["c"] = true
	if i := g.propose("b", "y"); g.nodes["b"].Commit() >= i {
		t.Error("one of three nodes can commit")
	}
}

// A leader that is cut off must stop calling itself one, or its clients would wait
// for writes that can never be confirmed.
func TestLeaderStepsDownWithoutQuorum(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.tickAll(30)
	if !g.nodes["a"].IsLeader() {
		t.Fatal("a healthy leader stepped down")
	}
	g.down["b"] = true
	g.tick("a", 30)
	if !g.nodes["a"].IsLeader() {
		t.Fatal("the leader stepped down although it has a majority")
	}
	g.down["c"] = true
	g.tick("a", 21)
	if g.nodes["a"].IsLeader() {
		t.Error("still the leader without a majority")
	}
}

// A node that was cut off asks for votes over and over. On its return, that must
// neither unseat the leader nor raise the term.
func TestReturningNodeDoesNotDisturb(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	term := g.nodes["a"].Term()
	g.down["c"] = true
	g.tick("c", 100)
	g.down["c"] = false
	g.tick("c", 40) // asks for votes before it hears from the leader
	g.tickAll(5)
	for _, id := range g.ids {
		if n := g.nodes[id]; n.Leader() != "a" || n.Term() != term {
			t.Errorf("%s follows %q in term %d, want a in term %d", id, n.Leader(), n.Term(), term)
		}
	}
}

func TestVote(t *testing.T) {
	log := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}
	ask := func(st State, m Message) (bool, State) {
		g := newGroup(t, joined, joined, joined)
		n := g.add("a", st, slices.Clone(log))
		m.Type, m.From, m.To = MsgVote, "b", "a"
		n.Step(m)
		rd := n.Ready()
		if rd.State != nil {
			st = *rd.State
		}
		return len(rd.AfterSync) == 1 && !rd.AfterSync[0].Reject, st
	}
	for _, tc := range []struct {
		name string
		st   State
		m    Message
		want bool
	}{
		{"same log", State{Term: 2, Joined: true}, Message{Term: 3, Index: 2, LogTerm: 2}, true},
		{"longer log", State{Term: 2, Joined: true}, Message{Term: 3, Index: 9, LogTerm: 2}, true},
		{"later term, shorter log", State{Term: 2, Joined: true}, Message{Term: 4, Index: 1, LogTerm: 3}, true},
		{"shorter log", State{Term: 2, Joined: true}, Message{Term: 3, Index: 1, LogTerm: 2}, false},
		{"earlier term, longer log", State{Term: 2, Joined: true}, Message{Term: 3, Index: 9, LogTerm: 1}, false},
		{"voted for another", State{Term: 3, Vote: "c", Joined: true}, Message{Term: 3, Index: 2, LogTerm: 2}, false},
		{"asked again", State{Term: 3, Vote: "b", Joined: true}, Message{Term: 3, Index: 2, LogTerm: 2}, true},
		{"old term", State{Term: 5, Joined: true}, Message{Term: 3, Index: 2, LogTerm: 2}, false},
		{"damaged data", State{Term: 2, Joined: true}, Message{Term: 3, Index: 9, LogTerm: 2, Repair: true}, false},
	} {
		got, st := ask(tc.st, tc.m)
		if got != tc.want {
			t.Errorf("%s: granted = %v, want %v", tc.name, got, tc.want)
		}
		if got && (st.Vote != "b" || st.Term != tc.m.Term) {
			t.Errorf("%s: the vote was not written to disk: %+v", tc.name, st)
		}
	}

	// The term is known already, so only the vote itself changes.
	if ok, st := ask(State{Term: 3, Joined: true}, Message{Term: 3, Index: 2, LogTerm: 2}); !ok || st.Vote != "b" {
		t.Errorf("vote in a known term: granted = %v, on disk %+v", ok, st)
	}
}

// Figure 8 of the Raft paper: an entry of an earlier term can be on a majority of
// disks and still be replaced, so it only counts once a newer one is committed.
func TestEntryOfEarlierTermIsNotCommittedByCount(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	n := g.add("a", State{Term: 4, Joined: true}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}})
	n.campaign(candidate, false)
	n.Advance(n.Ready())
	n.Step(Message{Type: MsgVoteResp, From: "b", To: "a", Term: 5})
	n.Advance(n.Ready())
	n.Step(Message{Type: MsgAppendResp, From: "b", To: "a", Term: 5, Index: 2})
	if n.Commit() != 0 {
		t.Errorf("committed up to %d by counting entries of term 2", n.Commit())
	}
	n.Step(Message{Type: MsgAppendResp, From: "b", To: "a", Term: 5, Index: 3})
	if n.Commit() != 3 {
		t.Errorf("commit = %d, want 3 with an entry of this term", n.Commit())
	}
}

// A leader sends entries before its own disk has them, so its own copy must not
// count until then.
func TestLeaderCountsOwnCopyOnceWritten(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	n := g.nodes["a"]
	i, _ := n.Propose([]byte("x"))
	n.Step(Message{Type: MsgAppendResp, From: "b", To: "a", Term: n.Term(), Index: i})
	if n.Commit() >= i {
		t.Fatal("committed with one copy on disk")
	}
	n.Advance(n.Ready())
	if n.Commit() != i {
		t.Error("not committed with two copies on disk")
	}
}

func TestNewGroupNeedsAllMembers(t *testing.T) {
	g := newGroup(t, State{}, State{}, State{})
	g.down["c"] = true
	g.tickAll(50)
	for _, id := range g.ids {
		if g.nodes[id].Leader() != "" {
			t.Fatal("elected a leader although c may hold data the others lost")
		}
	}
	g.down["c"] = false
	g.tickAll(50)
	for _, id := range g.ids {
		if !g.saved[id].Joined || g.nodes[id].Leader() == "" {
			t.Errorf("%s: %+v, leader %q", id, g.saved[id], g.nodes[id].Leader())
		}
	}
}

// a and b committed an entry, then b's disk was replaced. b and c are a majority,
// but neither knows of the entry, so they must wait for a.
func TestWipedNodeCannotElectAlone(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.down["c"] = true
	i := g.propose("a", "x")
	if g.nodes["a"].Commit() != i {
		t.Fatal("setup: not committed")
	}
	g.down["a"], g.down["c"] = true, false
	g.add("b", State{}, nil)
	g.tickAll(100)
	if g.nodes["b"].Leader() != "" || g.nodes["c"].Leader() != "" {
		t.Fatal("elected a leader that lacks a committed entry")
	}

	g.down["a"] = false
	g.tickAll(50)
	for _, id := range g.ids {
		if n := g.nodes[id]; n.Applied() < i || !g.saved[id].Joined {
			t.Errorf("%s: applied %d, want at least %d; %+v", id, n.Applied(), i, g.saved[id])
		}
	}
}

// c leads a later term and committed an entry with b, then b's disk was replaced. The
// old leader a cannot know that, so it must not let b join on its own word.
func TestOldLeaderCannotAdmit(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.propose("a", "x")
	g.down["c"] = true // from here on, a hears from b alone
	a := g.nodes["a"]
	a.elapsed = -100 // and does not notice for a while
	a.Step(Message{Type: MsgHeartbeatResp, From: "b", To: "a", Term: a.Term(), Blank: true})
	g.add("b", State{}, nil)
	g.tick("a", 50)
	if g.nodes["b"].Commit() < 2 {
		t.Fatal("setup: b did not catch up")
	}
	if g.saved["b"].Joined {
		t.Error("b joined although no majority confirmed the leader")
	}
	g.down["c"] = false
	g.tick("a", 5)
	if !g.saved["b"].Joined {
		t.Error("b did not join after a majority confirmed the leader")
	}
}

// A blank node that receives heartbeats but not the entries must not join.
func TestBlankNodeJoinsOnlyWithAllEntries(t *testing.T) {
	g := newGroup(t, joined, joined, State{})
	g.elect("a")
	a, c := g.nodes["a"], g.nodes["c"]
	g.down["c"] = true
	g.propose("a", "x")
	for range 5 {
		a.Tick()
		for a.HasReady() {
			rd := a.Ready()
			a.Advance(rd)
			for _, m := range rd.Messages {
				if m.To == "b" {
					g.nodes["b"].Step(m)
				} else if m.Type == MsgHeartbeat {
					c.Step(m)
				}
			}
		}
		for _, id := range []string{"b", "c"} {
			n := g.nodes[id]
			rd := n.Ready()
			n.Advance(rd)
			for _, m := range rd.AfterSync {
				a.Step(m)
			}
		}
	}
	if c.Joined() {
		t.Fatal("joined without the committed entries")
	}
	g.down["c"] = false
	g.tick("a", 5)
	if !c.Joined() || c.Commit() != a.Commit() {
		t.Errorf("joined = %v with commit %d, want true and %d", c.Joined(), c.Commit(), a.Commit())
	}
}

// A node that restarts is not caught up just because it has all it once had.
func TestCaughtUp_KnowsWhatIsMissing(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	i := g.propose("a", "x")
	g.down["c"] = true
	g.propose("a", "y")
	old := g.nodes["c"]
	c := New(Config{ID: "c", Members: g.ids, ElectionTicks: 10, Rand: old.cfg.Rand, State: g.saved["c"],
		Entries: slices.Clone(old.log.entries), Applied: i})
	g.nodes["c"] = c
	if c.CaughtUp() {
		t.Error("caught up without having heard from a leader")
	}
	a := g.nodes["a"]
	a.Tick()
	rd := a.Ready()
	a.Advance(rd)
	for _, m := range rd.Messages {
		if m.To == "c" && m.Type == MsgHeartbeat {
			c.Step(m)
		}
	}
	if c.CaughtUp() || c.Lag() != 1 {
		t.Errorf("after a heartbeat: caught up = %v, lag = %d, want one missing entry", c.CaughtUp(), c.Lag())
	}
	g.down["c"] = false
	g.tick("a", 3)
	if !c.CaughtUp() || c.Lag() != 0 {
		t.Errorf("after replication: caught up = %v, lag = %d", c.CaughtUp(), c.Lag())
	}
}

func TestTransfer(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.propose("a", "x")
	if err := g.nodes["a"].Transfer("b"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.nodes["a"].Propose([]byte("y")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("Propose during a transfer = %v", err)
	}
	g.run()
	if !g.nodes["b"].IsLeader() || g.nodes["a"].Leader() != "b" {
		t.Fatal("b did not take over")
	}

	// A target that does not answer must not block writes for long.
	if err := g.nodes["b"].Transfer("c"); err != nil {
		t.Fatal(err)
	}
	g.down["c"] = true
	g.tick("b", 10)
	g.propose("b", "z")
}

func TestPreferredNodeLeadsAgain(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	for _, n := range g.nodes {
		n.cfg.Preferred, n.cfg.RebalanceTicks = "b", 30
	}
	g.elect("a")
	g.tickAll(20)
	if !g.nodes["a"].IsLeader() {
		t.Fatal("handed over too early")
	}
	g.tickAll(20)
	if !g.nodes["b"].IsLeader() {
		t.Error("the preferred node does not lead")
	}
}

func TestProposalsAreLimited(t *testing.T) {
	g := newGroup(t, joined, joined, joined)
	g.elect("a")
	g.down["b"], g.down["c"] = true, true
	g.propose("a", string(make([]byte, 101)))
	if _, err := g.nodes["a"].Propose([]byte("y")); !errors.Is(err, ErrBusy) {
		t.Errorf("Propose over the limit = %v, want ErrBusy", err)
	}
	g.down = map[string]bool{}
	g.tick("a", 3)
	g.propose("a", "z")
}

func TestMemLog(t *testing.T) {
	var l memLog
	for i := range uint64(5) {
		l.append([]Entry{{Index: i + 1, Term: 1, Data: []byte("1234")}})
	}
	l.stable = 5
	sent := l.slice(4, 5, 100)
	l.append([]Entry{{Index: 4, Term: 1}, {Index: 5, Term: 2}, {Index: 6, Term: 2}})
	if l.last() != 6 || l.lastTerm() != 2 || l.stable != 4 {
		t.Errorf("after a conflict at 5: last=%d term=%d stable=%d", l.last(), l.lastTerm(), l.stable)
	}
	if sent[1].Term != 1 {
		t.Error("replacing entries changed a slice handed out before")
	}
	if got := l.slice(1, 6, 8); len(got) != 2 {
		t.Errorf("slice of 8 bytes has %d entries, want 2", len(got))
	}
	if got := l.slice(1, 6, 1); len(got) != 1 {
		t.Errorf("slice returned %d entries, want at least and at most 1", len(got))
	}
	l.compact(4)
	if t4, ok := l.term(4); !ok || t4 != 1 || l.last() != 6 {
		t.Errorf("after compact(4): term(4)=%d,%v last=%d", t4, ok, l.last())
	}
	if _, ok := l.term(3); ok {
		t.Error("term of a compacted entry is known")
	}
	l.restore(5, 2)
	if l.base != 5 || l.last() != 6 {
		t.Errorf("a matching snapshot must keep later entries: %+v", fmt.Sprint(l.base, l.last()))
	}
	l.restore(6, 9)
	if l.base != 6 || l.last() != 6 || l.lastTerm() != 9 {
		t.Errorf("a conflicting snapshot must replace the log: base=%d last=%d", l.base, l.last())
	}
}
