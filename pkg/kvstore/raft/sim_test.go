package raft

import (
	"flag"
	"fmt"
	"hash/fnv"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

var (
	simRuns = flag.Int("sim.runs", 1500, "random failure schedules to simulate for each group size")
	simSeed = flag.Int64("sim.seed", 0, "simulate only this seed, and print what happens")
)

// sim runs a group on a simulated network and simulated disks. Everything random
// comes from one seed, so a failure can be replayed exactly.
type sim struct {
	rng   *rand.Rand
	now   int
	nodes map[string]*simNode
	ids   []string
	net   []simMsg
	calm  bool               // no more failures: the group has to recover
	cut   map[[2]string]bool // links, from and to, that lose everything
	mood
	trace func(format string, args ...any)

	leaders map[uint64]string // term -> its only leader
	chain   []simEntry        // chain[i] is what every node applied at index i
	acked   []uint64          // indexes of proposals that were confirmed to a client
	next    int               // numbers proposals
	stats   map[string]int
}

// mood is how badly a schedule treats the group. It differs from seed to seed,
// because each kind of bug shows under a different mix of failures.
type mood struct {
	crashIn   int // a node crashes at one in so many of the points where it can
	downFor   int // for at most this long
	troubleIn int // something else goes wrong in one of so many steps
	loss      int // percent of messages lost
	slow      int // percent of messages that take much longer
	wipes     int // how likely a node that is down loses its disk
	proposeIn int // a leader proposes in one of so many steps
}

func (s *sim) pick(options ...int) int { return options[s.rng.Intn(len(options))] }

type simEntry struct {
	term uint64
	data string
	hash uint64 // of this and all earlier entries, standing in for the data so far
	set  bool
}

type simMsg struct {
	at int
	m  Message
}

// simNode is a node with its disk. raft is nil while the node is down.
type simNode struct {
	id   string
	raft *Raft
	wake int // when a node that is down starts again

	state          State
	base, baseTerm uint64
	log            []Entry
	applied        uint64 // the state machine, including what a crash may undo
	durable        uint64 // the part of applied that survives a crash
	hash           uint64
	mine           map[uint64]uint64 // index -> term of this node's open proposals
}

type simFailure string

func (s *sim) fail(format string, args ...any) {
	panic(simFailure(fmt.Sprintf("t=%d: ", s.now) + fmt.Sprintf(format, args...)))
}

func newSim(seed int64, size int, trace func(string, ...any)) *sim {
	s := &sim{rng: rand.New(rand.NewSource(seed)), nodes: map[string]*simNode{}, leaders: map[uint64]string{},
		chain: []simEntry{{set: true}}, cut: map[[2]string]bool{}, stats: map[string]int{}, trace: trace}
	s.mood = mood{
		crashIn: s.pick(20, 60, 200, 1000, 5000), downFor: s.pick(3, 15, 60, 150), troubleIn: s.pick(2, 5, 20, 60),
		loss: s.pick(0, 5, 20, 40), slow: s.pick(0, 5, 30), wipes: s.pick(0, 1, 5, 20), proposeIn: s.pick(1, 3, 20),
	}
	for i := range size {
		id := fmt.Sprintf("n%d", i)
		s.ids = append(s.ids, id)
		s.nodes[id] = &simNode{id: id}
	}
	for _, id := range s.ids {
		s.start(s.nodes[id])
	}
	return s
}

func (s *sim) start(n *simNode) {
	n.mine = map[uint64]uint64{}
	n.raft = New(Config{
		ID: n.id, Members: s.ids, Preferred: "n0", ElectionTicks: 10, RebalanceTicks: 60,
		MaxAppendBytes: 24, MaxInflight: 3, MaxPendingBytes: 200, Rand: s.rng.Intn,
		State: n.state, Base: n.base, BaseTerm: n.baseTerm, Entries: slices.Clone(n.log), Applied: n.applied,
	})
	s.trace("%d %s starts: %+v log=(%d,%d] applied=%d", s.now, n.id, n.state, n.base, n.base+uint64(len(n.log)), n.applied)
}

// crash stops a node. What it had not written is lost, and so is the tail of its
// state machine, which is written without a sync.
func (s *sim) crash(n *simNode, downFor int) {
	s.stats["crash"]++
	n.raft, n.wake = nil, s.now+downFor
	if n.hash != poisoned {
		n.applied = n.durable + uint64(s.rng.Int63n(int64(n.applied-n.durable)+1))
		n.hash = s.chain[n.applied].hash
	}
	s.trace("%d %s crashes, back at %d", s.now, n.id, n.wake)
}

const poisoned = 1<<64 - 1 // the hash of a state machine that lost data

// wipe replaces the disk of a node that is down. Its connections died with it.
func (s *sim) wipe(n *simNode, damage bool) {
	s.net = slices.DeleteFunc(s.net, func(m simMsg) bool { return m.m.To == n.id })
	n.wake = s.now + 1 + s.rng.Intn(60)
	if len(s.ids) > 4 {
		n.wake += 45 // longer than an election takes; see quorum
	}
	if damage {
		s.stats["damage"]++
		s.trace("%d %s is damaged", s.now, n.id)
		n.state.Joined, n.state.Repair, n.hash = false, true, poisoned
		return
	}
	s.stats["wipe"]++
	s.trace("%d %s is wiped", s.now, n.id)
	*n = simNode{id: n.id, wake: n.wake}
}

// mayLose reports whether another disk may fail. Raft survives the loss of fewer
// disks than half the group at a time.
func (s *sim) mayLose() bool {
	lost := 0
	for _, n := range s.nodes {
		if !n.state.Joined {
			lost++
		}
	}
	return lost+1 <= (len(s.ids)-1)/2
}

func (s *sim) send(ms []Message) {
	for _, m := range ms {
		if !s.calm {
			if s.cut[[2]string{m.From, m.To}] || s.rng.Intn(100) < s.loss {
				continue
			}
			if s.rng.Intn(100) < 3 {
				s.net = append(s.net, simMsg{s.now + 1 + s.rng.Intn(30), m})
			}
		}
		delay := 1 + s.rng.Intn(2)
		if !s.calm && s.rng.Intn(100) < s.slow {
			delay += s.rng.Intn(25)
		}
		s.net = append(s.net, simMsg{s.now + delay, m})
	}
}

// process does the work a node has, and may crash it at any point of that.
func (s *sim) process(n *simNode) {
	crashed := func() bool {
		if s.calm || s.rng.Intn(s.crashIn) > 0 {
			return false
		}
		s.crash(n, 1+s.rng.Intn(s.downFor))
		return true
	}
	for n.raft != nil && n.raft.HasReady() {
		rd := n.raft.Ready()
		s.send(rd.Messages)
		if crashed() {
			return
		}
		if len(rd.Entries) > 0 {
			first := rd.Entries[0].Index
			keep := int(first - n.base - 1)
			// A crash during the write leaves only the first few entries.
			if !s.calm && s.rng.Intn(s.crashIn) == 0 {
				part := s.rng.Intn(len(rd.Entries) + 1)
				n.log = append(slices.Clone(n.log[:keep]), rd.Entries[:part]...)
				s.crash(n, 1+s.rng.Intn(s.downFor))
				return
			}
			n.log = append(slices.Clone(n.log[:keep]), rd.Entries...)
		}
		if rd.State != nil {
			n.state = *rd.State
		}
		if crashed() {
			return
		}
		s.send(rd.AfterSync)
		if crashed() {
			return
		}
		for _, e := range rd.Committed {
			s.apply(n, e)
		}
		n.raft.Advance(rd)
		if rd.Snapshot != nil {
			s.fetch(n, rd.Snapshot.From)
		}
		s.check(n)
	}
}

func (s *sim) apply(n *simNode, e Entry) {
	if e.Index != n.applied+1 {
		s.fail("%s applies %d after %d", n.id, e.Index, n.applied)
	}
	if n.hash == poisoned && !n.raft.IsLeader() && !n.raft.state.Joined {
		s.fail("%s applies an entry to damaged data", n.id)
	}
	h := fnv.New64a()
	fmt.Fprint(h, n.hash, e.Index, e.Term, string(e.Data))
	got := simEntry{e.Term, string(e.Data), h.Sum64(), true}
	if int(e.Index) == len(s.chain) {
		s.chain = append(s.chain, got)
	} else if want := s.chain[e.Index]; want != got {
		s.fail("%s applied %+v at %d, others %+v", n.id, got, e.Index, want)
	}
	n.applied, n.hash = e.Index, got.hash
	if t, ok := n.mine[e.Index]; ok {
		delete(n.mine, e.Index)
		if t == e.Term {
			s.acked = append(s.acked, e.Index)
			s.stats["acked"]++
		}
	}
}

// fetch copies the state machine of another node, if that is possible right now.
func (s *sim) fetch(n *simNode, from string) {
	d := s.nodes[from]
	if d.raft == nil || (!s.calm && (s.cut[[2]string{from, n.id}] || s.rng.Intn(4) == 0)) {
		return
	}
	term, ok := d.raft.EntryTerm(d.applied)
	if !ok || !n.raft.NeedsSnapshot(d.applied) {
		return
	}
	s.stats["snapshot"]++
	s.trace("%d %s installs the snapshot of %s at %d", s.now, n.id, from, d.applied)
	n.applied, n.durable, n.hash = d.applied, d.applied, d.hash
	// A crash here leaves the new data next to the old log. Restarting sorts it out.
	crash := !s.calm && s.rng.Intn(10) == 0
	i := int(n.applied) - int(n.base)
	if i >= 0 && i <= len(n.log) && ((i == 0 && n.baseTerm == term) || (i > 0 && n.log[i-1].Term == term)) {
		n.log = slices.Clone(n.log[i:])
	} else {
		n.log = nil
	}
	n.base, n.baseTerm = n.applied, term
	if crash {
		s.crash(n, 1+s.rng.Intn(s.downFor))
		return
	}
	if !n.raft.Restored(d.applied, term) {
		s.fail("%s refused a snapshot it had asked for", n.id)
	}
}

// check verifies Raft's guarantees after a node did something.
func (s *sim) check(n *simNode) {
	r := n.raft
	if r == nil || !r.IsLeader() {
		return
	}
	if old, ok := s.leaders[r.Term()]; ok && old != n.id {
		s.fail("%s and %s both led term %d", old, n.id, r.Term())
	} else if !ok {
		s.leaders[r.Term()] = n.id
		s.stats["leader"]++
		s.trace("%d %s leads term %d", s.now, n.id, r.Term())
		if n.hash == poisoned {
			s.fail("%s leads with damaged data", n.id)
		}
		// Everything committed so far must be in the new leader's log.
		for i := r.log.base; i < uint64(len(s.chain)); i++ {
			if i > 0 && !r.log.matches(i, s.chain[i].term) {
				s.fail("%s leads term %d without committed entry %d", n.id, r.Term(), i)
			}
		}
	}
}

func (s *sim) step() {
	s.now++
	if !s.calm {
		s.trouble()
	}

	var due []Message
	s.net = slices.DeleteFunc(s.net, func(m simMsg) bool {
		if m.at <= s.now {
			due = append(due, m.m)
		}
		return m.at <= s.now
	})
	s.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, m := range due {
		n := s.nodes[m.To]
		if n.raft == nil {
			if from := s.nodes[m.From].raft; from != nil && s.rng.Intn(2) == 0 {
				from.Unreachable(m.To)
			}
			continue
		}
		n.raft.Step(m)
		s.process(n)
	}

	for _, id := range s.ids {
		n := s.nodes[id]
		if n.raft == nil {
			if s.now >= n.wake {
				s.start(n)
			}
			continue
		}
		if s.calm || s.rng.Intn(100) > 3 { // clocks do not run evenly
			n.raft.Tick()
		}
		if n.raft.IsLeader() && s.rng.Intn(s.proposeIn) == 0 {
			s.propose(n)
		}
		s.process(n)
		if n.raft != nil && s.rng.Intn(40) == 0 {
			s.compact(n)
		}
	}
}

func (s *sim) propose(n *simNode) {
	var data [][]byte
	for range 1 + s.rng.Intn(3) {
		s.next++
		data = append(data, []byte(fmt.Sprintf("%d-%s", s.next, strings.Repeat("x", s.rng.Intn(20)))))
	}
	first, err := n.raft.Propose(data...)
	if err != nil {
		return
	}
	for i := range data {
		n.mine[first+uint64(i)] = n.raft.Term()
	}
}

func (s *sim) compact(n *simNode) {
	if n.hash == poisoned {
		return
	}
	n.durable = n.applied
	to := n.applied - min(n.applied, uint64(s.rng.Intn(30)))
	if to <= n.base {
		return
	}
	n.raft.Compact(to)
	n.baseTerm = n.log[to-n.base-1].Term
	n.log = slices.Clone(n.log[to-n.base:])
	n.base = to
}

// trouble causes failures, at random.
func (s *sim) trouble() {
	for _, n := range s.nodesInOrder() {
		if n.raft == nil && n.wake > s.now && s.rng.Intn(400) < s.wipes && s.mayLose() {
			s.wipe(n, s.rng.Intn(3) == 0 && n.applied > 0)
		}
	}
	if s.rng.Intn(s.troubleIn) > 0 {
		return
	}
	n := s.nodes[s.ids[s.rng.Intn(len(s.ids))]]
	switch s.rng.Intn(9) {
	case 0:
		if n.raft != nil {
			s.crash(n, 1+s.rng.Intn(s.downFor))
		}
	case 1: // split the group in two
		clear(s.cut)
		side := map[string]int{}
		for _, id := range s.ids {
			side[id] = s.rng.Intn(2)
		}
		for _, a := range s.ids {
			for _, b := range s.ids {
				s.cut[[2]string{a, b}] = side[a] != side[b]
			}
		}
	case 2: // cut single links, in one direction
		for range 1 + s.rng.Intn(len(s.ids)) {
			s.cut[[2]string{n.id, s.ids[s.rng.Intn(len(s.ids))]}] = true
		}
	case 3, 4, 5:
		clear(s.cut)
	case 6:
		if n.raft != nil && n.raft.IsLeader() {
			if n.raft.TransferAny() {
				s.stats["transfer"]++
			}
			s.process(n)
		}
	case 7: // everyone at once
		if s.rng.Intn(5) == 0 {
			for _, n := range s.nodesInOrder() {
				if n.raft != nil {
					s.crash(n, 1+s.rng.Intn(s.downFor))
				}
			}
		}
	}
}

func (s *sim) nodesInOrder() []*simNode {
	out := make([]*simNode, len(s.ids))
	for i, id := range s.ids {
		out[i] = s.nodes[id]
	}
	return out
}

// settle ends all failures and requires that the group recovers fully.
func (s *sim) settle() {
	s.calm = true
	clear(s.cut)
	s.proposeIn = 3
	for _, n := range s.nodes {
		if n.raft == nil {
			n.wake = min(n.wake, s.now+10)
		}
	}
	committed := len(s.chain)
	why := ""
	for range 1500 {
		s.step()
		if why = s.unsettled(committed); why == "" {
			return
		}
	}
	s.fail("no recovery after the failures ended: %s", why)
}

func (s *sim) unsettled(committed int) string {
	if len(s.chain) < committed+20 {
		return fmt.Sprintf("only %d new entries", len(s.chain)-committed)
	}
	for _, id := range s.ids {
		n := s.nodes[id]
		switch {
		case n.raft == nil:
			return id + " is down"
		case n.raft.Leader() != "n0":
			return fmt.Sprintf("%s follows %q, not the preferred node", id, n.raft.Leader())
		case !n.state.Joined || n.state.Repair:
			return id + " has not joined"
		case n.applied+30 < uint64(len(s.chain)):
			return fmt.Sprintf("%s is at %d of %d", id, n.applied, len(s.chain)-1)
		}
	}
	return ""
}

// simulate runs one schedule. It returns what went wrong, or "".
func simulate(seed int64, size, steps int, trace func(string, ...any)) (failure string, stats map[string]int) {
	s := newSim(seed, size, trace)
	defer func() {
		stats = s.stats
		switch e := recover().(type) {
		case nil:
		case simFailure:
			failure = string(e)
		default:
			buf := make([]byte, 4096)
			failure = fmt.Sprintf("t=%d: panic: %v\n%s", s.now, e, buf[:runtime.Stack(buf, false)])
		}
	}()
	for range steps {
		s.step()
	}
	s.settle()
	return "", s.stats
}

func TestSimulation(t *testing.T) {
	if *simSeed != 0 {
		for _, size := range []int{1, 2, 3, 4, 5} {
			if f, _ := simulate(*simSeed, size, 1500, func(f string, a ...any) { fmt.Printf(f+"\n", a...) }); f != "" {
				t.Errorf("%d nodes: %s", size, f)
			}
		}
		return
	}
	for _, size := range []int{1, 2, 3, 4, 5} {
		t.Run(fmt.Sprintf("%d nodes", size), func(t *testing.T) {
			runs := *simRuns
			if testing.Short() {
				runs /= 10
			}
			var mu sync.Mutex
			var wg sync.WaitGroup
			total := map[string]int{}
			failed := 0
			seeds := make(chan int64)
			for range max(1, runtime.NumCPU()/2) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for seed := range seeds {
						f, stats := simulate(seed, size, 1500, func(string, ...any) {})
						mu.Lock()
						for k, v := range stats {
							total[k] += v
						}
						if f != "" {
							if failed++; failed <= 3 {
								t.Errorf("seed %d: %s", seed, f)
							}
						}
						mu.Unlock()
					}
				}()
			}
			for i := range runs {
				seeds <- int64(i + 1)
			}
			close(seeds)
			wg.Wait()
			if failed > 0 {
				t.Errorf("%d of %d schedules failed; rerun one with -run TestSimulation -sim.seed N", failed, runs)
			}
			t.Logf("%d schedules: %v", runs, total)
			// A simulation in which nothing happens proves nothing.
			for _, k := range []string{"leader", "acked", "crash"} {
				if total[k] < runs/2 {
					t.Errorf("only %d times %q in %d runs", total[k], k, runs)
				}
			}
		})
	}
}
