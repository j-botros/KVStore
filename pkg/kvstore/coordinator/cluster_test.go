package coordinator

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// cluster is a set of nodes that share one shard, in one process. Its network can lose
// contact between any two of them.
type cluster struct {
	t        *testing.T
	ids      []string
	dirs     map[string]string
	logBytes int64

	mu     sync.Mutex
	nodes  map[string]*Coordinator // running ones
	cut    map[[2]string]bool
	copies int // snapshots sent
}

// link is the connection from one node to another.
type link struct {
	c        *cluster
	from, to string
}

func (l link) peer() (*Coordinator, error) {
	l.c.mu.Lock()
	defer l.c.mu.Unlock()
	n := l.c.nodes[l.to]
	if n == nil || l.c.nodes[l.from] == nil || l.c.cut[[2]string{l.from, l.to}] {
		return nil, ErrUnreachable
	}
	return n, nil
}

func (l link) ForwardGet(_ context.Context, key string) ([]byte, bool, error) {
	n, err := l.peer()
	if err != nil {
		return nil, false, err
	}
	v, err := n.GetHere(key)
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	return v, err == nil, err
}

func (l link) ForwardPut(ctx context.Context, key string, value []byte) error {
	n, err := l.peer()
	if err != nil {
		return err
	}
	return l.answer(n.PutHere(ctx, key, value))
}

func (l link) ForwardDelete(ctx context.Context, key string) error {
	n, err := l.peer()
	if err != nil {
		return err
	}
	return l.answer(n.DeleteHere(ctx, key))
}

// answer is what becomes of a write's result if contact was lost in the meantime.
func (l link) answer(result error) error {
	if _, err := l.peer(); err != nil {
		return ErrUncertain
	}
	return result
}

func (l link) SendRaft(ctx context.Context, ms []raft.Message) error {
	n, err := l.peer()
	if err != nil {
		return err
	}
	ms, err = raft.DecodeMessages(raft.EncodeMessages(ms)) // nodes share no memory
	if err != nil {
		return err
	}
	return n.ReceiveRaft(ctx, "s1", ms)
}

func (l link) FetchSnapshot(_ context.Context, onChunk func(SnapshotChunk) error) error {
	n, err := l.peer()
	if err != nil {
		return err
	}
	l.c.mu.Lock()
	l.c.copies++
	l.c.mu.Unlock()
	return n.shards[0].SendSnapshot(func(c SnapshotChunk) error {
		if _, err := l.peer(); err != nil {
			return err
		}
		return onChunk(c)
	})
}

// newCluster prepares n nodes with empty disks. n0 is the preferred leader.
func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, dirs: map[string]string{}, nodes: map[string]*Coordinator{}, cut: map[[2]string]bool{}}
	for i := range n {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.dirs[id] = filepath.Join(t.TempDir(), "s1")
	}
	t.Cleanup(func() { c.stop(c.ids...) })
	return c
}

func (c *cluster) start(ids ...string) {
	c.t.Helper()
	for _, id := range ids {
		peers := map[string]NodeClient{}
		for _, other := range c.ids {
			if other != id {
				peers[other] = link{c, id, other}
			}
		}
		s, err := NewShard(ShardConfig{ID: "s1", NodeID: id, Peers: peers, Preferred: "n0", LogBytes: c.logBytes,
			Engine: openEngineIn(c.t, c.dirs[id]), RaftDir: filepath.Join(c.dirs[id], "raft"), Tick: 20 * time.Millisecond})
		if err != nil {
			c.t.Fatal(err)
		}
		n := NewCoordinator(NewShardRouter(nil), s)
		c.mu.Lock()
		c.nodes[id] = n
		c.mu.Unlock()
		n.Start()
	}
}

// form starts all nodes and waits until each of them is a full member and n0 leads.
// From then on the shard survives the loss of a minority.
func (c *cluster) form() {
	c.t.Helper()
	c.start(c.ids...)
	for _, id := range c.ids {
		if err := c.node(id).WaitReady(timeout(c.t, 20*time.Second)); err != nil {
			c.t.Fatal(err)
		}
	}
	// Another node can win the first election if n0 is slow to start, but not for long.
	waitFor(c.t, "n0 to lead", func() bool {
		for _, id := range c.ids {
			if c.node(id).Status()[0].Leader != "n0" {
				return false
			}
		}
		return true
	})
}

func (c *cluster) stop(ids ...string) {
	for _, id := range ids {
		c.mu.Lock()
		n := c.nodes[id]
		delete(c.nodes, id)
		c.mu.Unlock()
		if n != nil {
			n.Close()
		}
	}
}

func (c *cluster) wipe(id string) {
	c.t.Helper()
	if err := os.RemoveAll(c.dirs[id]); err != nil {
		c.t.Fatal(err)
	}
}

// isolate cuts a node off from all others, or connects it again.
func (c *cluster) isolate(id string, off bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, other := range c.ids {
		c.cut[[2]string{id, other}], c.cut[[2]string{other, id}] = off, off
	}
}

func (c *cluster) node(id string) *Coordinator {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// leader waits until all given nodes agree on a leader among them.
func (c *cluster) leader(among ...string) string {
	c.t.Helper()
	leader := ""
	waitFor(c.t, "a leader among "+strings.Join(among, ","), func() bool {
		leader = ""
		for _, id := range among {
			l := c.node(id).Status()[0].Leader
			if l == "" || (leader != "" && l != leader) {
				return false
			}
			leader = l
		}
		return strings.Contains(strings.Join(among, ","), leader)
	})
	return leader
}

func (c *cluster) put(via, key, value string) {
	c.t.Helper()
	if err := c.node(via).Put(timeout(c.t, 15*time.Second), key, []byte(value)); err != nil {
		c.t.Fatalf("Put(%q) via %s: %v", key, via, err)
	}
}

func (c *cluster) dump(id string) string {
	var b strings.Builder
	s := c.node(id).shards[0]
	fmt.Fprintf(&b, "keys=%d", s.engine.Stats().KeysTotal)
	_ = s.engine.Scan(func(k string, v []byte) error { fmt.Fprintf(&b, " %s=%.30s", k, v); return nil })
	return b.String()
}

// converge waits until all nodes are ready and hold the same data.
func (c *cluster) converge() {
	c.t.Helper()
	why := ""
	deadline := time.Now().Add(20 * time.Second)
	for {
		why = ""
		want := c.dump(c.ids[0])
		for _, id := range c.ids {
			if !c.node(id).shards[0].Ready() {
				why = id + " is not ready"
			} else if got := c.dump(id); got != want {
				why = fmt.Sprintf("%s holds %.600s\nbut %s holds %.600s", id, got, c.ids[0], want)
			}
		}
		if why == "" {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the nodes did not converge: %s", why)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cluster) has(key, value string) {
	c.t.Helper()
	for _, id := range c.ids {
		if v, err := c.node(id).GetHere(key); err != nil || string(v) != value {
			c.t.Errorf("%s: %s = %q, %v, want %q", id, key, v, err, value)
		}
	}
}

/* ====================================================================================
	TESTS
==================================================================================== */

func TestCluster_WritesReachAllNodes(t *testing.T) {
	c := newCluster(t, 3)
	c.start(c.ids...)
	for _, id := range c.ids {
		c.put(id, "via-"+id, id)
	}
	if err := c.node("n1").Delete(timeout(t, 5*time.Second), "via-n2"); err != nil {
		t.Error(err)
	}
	if err := c.node("n2").Delete(timeout(t, 5*time.Second), "via-n2"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Delete of a missing key through a follower = %v, want ErrNotFound", err)
	}
	c.converge()
	c.has("via-n1", "n1")
	if st := c.node("n0").Status()[0]; !st.IsLeader || !st.Ready || st.LeaderChanges == 0 || len(st.Pending) != 2 {
		t.Errorf("status of the leader: %+v", st)
	}
	waitFor(t, "both followers to confirm everything", func() bool {
		p := c.node("n0").Status()[0].Pending
		return p["n1"] == 0 && p["n2"] == 0
	})
}

func TestCluster_LeaderFails(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	c.put("n1", "before", "1")

	c.stop("n0")
	c.put("n1", "during", "2") // must find the new leader by itself
	if l := c.leader("n1", "n2"); l == "n0" {
		t.Fatal("the leader is a node that is down")
	}

	c.start("n0")
	c.converge()
	c.has("before", "1")
	c.has("during", "2")
	waitFor(t, "the preferred node to lead again", func() bool { return c.leader(c.ids...) == "n0" })
	c.put("n2", "after", "3")
}

// A planned stop must move the leadership without an election timeout, which is at least
// 200 ms here.
func TestCluster_HandOver(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	stop := make(chan struct{})
	slowest := make(chan time.Duration)
	go func() {
		var worst time.Duration
		for i := 0; ; i++ {
			select {
			case <-stop:
				slowest <- worst
				return
			default:
			}
			start := time.Now()
			if err := c.node("n1").Put(context.Background(), "k", []byte(fmt.Sprint(i))); err != nil {
				t.Errorf("write %d during the hand-over: %v", i, err)
			}
			worst = max(worst, time.Since(start))
		}
	}()
	time.Sleep(100 * time.Millisecond)
	if err := c.node("n0").HandOver(timeout(t, 2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if l := c.leader("n1", "n2"); l == "n0" {
		t.Error("n0 still leads")
	}
	time.Sleep(100 * time.Millisecond)
	close(stop)
	if d := <-slowest; d > 190*time.Millisecond {
		t.Errorf("a write took %v", d)
	}

	// Without anyone to take over, it must give up in time.
	l := c.leader(c.ids...)
	for _, id := range c.ids {
		if id != l {
			c.stop(id)
		}
	}
	start := time.Now()
	_ = c.node(l).HandOver(timeout(t, 300*time.Millisecond))
	if d := time.Since(start); d > time.Second {
		t.Errorf("HandOver without other nodes took %v", d)
	}
}

// An isolated leader must stop taking writes. What it took but never confirmed is gone
// once it returns.
func TestCluster_IsolatedLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	c.put("n0", "k", "old")

	c.isolate("n0", true)
	if err := c.node("n0").Put(timeout(t, 300*time.Millisecond), "k", []byte("lost")); err == nil {
		t.Fatal("a leader without contact confirmed a write")
	}
	c.leader("n1", "n2")
	c.put("n1", "k", "new")
	waitFor(t, "the old leader to notice", func() bool { return !c.node("n0").Status()[0].IsLeader })
	if v, err := c.node("n0").GetHere("k"); err != nil || string(v) != "old" {
		t.Errorf("read on the isolated node = %q, %v, want its old data", v, err)
	}

	c.isolate("n0", false)
	c.converge()
	c.has("k", "new")
}

func TestCluster_NoMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	c.put("n0", "k", "v")
	c.converge()
	c.stop("n1", "n2")
	if err := c.node("n0").Put(timeout(t, time.Second), "k", []byte("alone")); err == nil {
		t.Error("one of three nodes confirmed a write")
	}
	if v, err := c.node("n0").Get(timeout(t, time.Second), "k"); err != nil || string(v) != "v" {
		t.Errorf("read = %q, %v, want v", v, err)
	}
	c.start("n1")
	c.put("n1", "k", "two")
}

func TestCluster_NewOneNeedsAllNodes(t *testing.T) {
	c := newCluster(t, 3)
	c.start("n0", "n1")
	time.Sleep(time.Second)
	for _, id := range []string{"n0", "n1"} {
		if st := c.node(id).Status()[0]; st.Leader != "" || st.Ready {
			t.Fatalf("%s: %+v, but n2 may have data", id, st)
		}
	}
	c.start("n2")
	c.put("n1", "k", "v")
	c.converge()
}

// Any single node can lose its disk without losing data, the leader included.
func TestCluster_WipedNode(t *testing.T) {
	for _, id := range []string{"n0", "n2"} {
		t.Run(id, func(t *testing.T) {
			c := newCluster(t, 3)
			c.form()
			for i := range 20 {
				c.put("n1", fmt.Sprintf("k%02d", i), "v")
			}
			c.stop(id)
			c.wipe(id)
			c.start(id)
			c.put("n1", "after", "v")
			c.converge()
			c.has("k00", "v")
			waitFor(t, id+" to become a full member", func() bool {
				joined := false
				g := c.node(id).shards[0].group
				g.call(func() { joined = g.raft.Joined() })
				return joined
			})
		})
	}
}

// With all nodes restarted, the one that lost its disk must not win an election.
func TestCluster_FullRestartWithWipedNode(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	c.put("n1", "k", "v")
	c.stop(c.ids...)
	c.wipe("n0")
	c.start(c.ids...)
	c.converge()
	c.has("k", "v")
}

// Once the log was compacted, a node that is far behind gets a full copy.
func TestCluster_FarBehindGetsSnapshot(t *testing.T) {
	for _, wiped := range []bool{false, true} {
		t.Run(fmt.Sprintf("wiped=%v", wiped), func(t *testing.T) {
			c := newCluster(t, 3)
			c.logBytes = 64 << 10
			c.form()
			c.put("n0", "gone", "x")
			c.stop("n2")
			if wiped {
				c.wipe("n2")
			}
			if err := c.node("n0").Delete(timeout(t, 5*time.Second), "gone"); err != nil {
				t.Fatal(err)
			}
			value := strings.Repeat("v", 1000)
			for i := range 300 {
				c.put("n0", fmt.Sprintf("k%03d", i%100), value+fmt.Sprint(i))
			}
			g := c.node("n0").shards[0].group
			waitFor(t, "the log to be compacted", func() bool {
				size := int64(0)
				g.call(func() { size = g.storage.Bytes() })
				return size <= 64<<10+16<<10
			})
			c.start("n2")
			c.converge()
			if c.copies == 0 {
				t.Error("no full copy was sent")
			}
			if _, err := c.node("n2").GetHere("gone"); !errors.Is(err, ErrNotFound) {
				t.Errorf("a key that was deleted meanwhile: %v", err)
			}
			// All of it must survive a restart, too.
			c.stop(c.ids...)
			c.start(c.ids...)
			c.put("n2", "last", "v")
			c.converge()
		})
	}
}

// Files of the engine were found corrupt, so entries are missing in it although the
// Raft log says they were applied.
func TestCluster_DamagedNodeIsRepaired(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	for i := range 10 {
		c.put("n0", fmt.Sprintf("k%d", i), "v")
	}
	c.converge()
	c.stop("n0")
	dir := c.dirs["n0"]
	logs, _ := filepath.Glob(filepath.Join(dir, "wal", "*.log"))
	for _, f := range logs {
		if err := os.Rename(f, f+".corrupt"); err != nil {
			t.Fatal(err)
		}
	}
	c.start("n0")
	c.converge()
	c.has("k5", "v")
	if c.node("n0").shards[0].engine.Damaged() {
		t.Error("still marked as damaged after the repair")
	}
}

// Nodes that were upgraded from the version before Raft hold data without a Raft log.
// The newest copy must win, even if it is not on the preferred node.
func TestCluster_DataFromBeforeRaft(t *testing.T) {
	c := newCluster(t, 3)
	for id, old := range map[string]struct {
		term string
		keys int
	}{"n0": {"0000000001-aaaaaaaa", 9}, "n1": {"0000000002-bbbbbbbb", 5}, "n2": {"0000000002-bbbbbbbb", 4}} {
		e := openEngineIn(t, c.dirs[id])
		w, err := e.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		for i := range old.keys {
			if err := w.Add([]storageengine.Entry{{Seq: uint64(i + 1), Key: fmt.Sprintf("k%d", i), Value: []byte(old.term)}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Commit(uint64(old.keys), old.term); err != nil {
			t.Fatal(err)
		}
		e.Close()
	}
	c.start(c.ids...)
	c.converge()
	c.has("k4", "0000000002-bbbbbbbb")
	if _, err := c.node("n0").GetHere("k8"); !errors.Is(err, ErrNotFound) {
		t.Errorf("a write that only an outdated leader had: %v", err)
	}
	c.put("n0", "new", "v")
	c.converge()
}

// When a node cannot write to its disk, the others go on without it.
func TestCluster_DiskFailure(t *testing.T) {
	c := newCluster(t, 3)
	c.form()
	c.put("n0", "a", "1")
	g := c.node("n0").shards[0].group
	files, _ := filepath.Glob(filepath.Join(c.dirs["n0"], "raft", "*.log"))
	g.call(func() {
		g.storage.Close() // it opens the file again for the next write
		for _, f := range files {
			if err := os.Chmod(f, 0444); err != nil {
				t.Error(err)
			}
		}
	})
	// The leader takes this write but cannot answer. The client should learn that soon
	// after there is a new leader, well before its own timeout.
	start := time.Now()
	if err := c.node("n1").Put(timeout(t, 15*time.Second), "b", []byte("1")); !errors.Is(err, ErrUncertain) {
		t.Errorf("Put on a leader that hangs = %v, want ErrUncertain", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("that took %v", d)
	}
	c.put("n1", "b", "2")
	if l := c.leader("n1", "n2"); l == "n0" {
		t.Error("a node that cannot write still leads")
	}
	for _, f := range files {
		if err := os.Chmod(f, 0644); err != nil {
			t.Fatal(err)
		}
	}
	c.converge()
	c.has("b", "2")
}

// Clients write through random nodes while nodes stop, lose contact and lose disks. No
// confirmed write may be lost, and no key may go back to an older value.
func TestCluster_ConfirmedWritesSurvive_Stress(t *testing.T) {
	c := newCluster(t, 3)
	c.logBytes = 64 << 10 // so that full copies are needed as well
	c.form()

	const clients = 8
	var confirmed, attempted [clients]int
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			key, pad := fmt.Sprintf("client-%d", w), strings.Repeat("x", 300)
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := c.node(c.ids[rng.Intn(len(c.ids))])
				if n == nil {
					continue
				}
				attempted[w]++
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				err := n.Put(ctx, key, []byte(fmt.Sprintf("%d %s", attempted[w], pad)))
				cancel()
				if err == nil {
					confirmed[w] = attempted[w]
				}
			}
		}()
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); {
		id := c.ids[rng.Intn(len(c.ids))]
		if rng.Intn(2) == 0 {
			if l := c.node("n1").Status()[0].Leader; l != "" {
				id = l
			}
		}
		switch rng.Intn(3) {
		case 0:
			c.isolate(id, true)
			time.Sleep(time.Duration(rng.Intn(700)) * time.Millisecond)
			c.isolate(id, false)
		case 1:
			c.stop(id)
			time.Sleep(time.Duration(rng.Intn(500)) * time.Millisecond)
			c.start(id)
		case 2:
			c.stop(id)
			c.wipe(id)
			c.start(id)
			g := c.node(id).shards[0].group
			waitFor(t, "a wiped node to join again", func() bool {
				joined := false
				g.call(func() { joined = g.raft.Joined() })
				return joined
			})
		}
		time.Sleep(time.Duration(rng.Intn(300)) * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	c.converge()

	total := 0
	for w := range clients {
		v, err := c.node("n0").GetHere(fmt.Sprintf("client-%d", w))
		var got int
		if _, scanErr := fmt.Sscanf(string(v), "%d", &got); err != nil || scanErr != nil {
			t.Fatalf("client %d: %.20q, %v", w, v, err)
		}
		if got < confirmed[w] || got > attempted[w] {
			t.Errorf("client %d: the value is from write %d, but write %d was confirmed", w, got, confirmed[w])
		}
		total += confirmed[w]
	}
	t.Logf("%d writes, %d full copies", total, c.copies)
	if total < 100 {
		t.Errorf("only %d writes were confirmed", total)
	}
}

/* ====================================================================================
	OPENING THE LOG
==================================================================================== */

// openLog must bring the engine and the Raft log together after any crash.
func TestOpenLog(t *testing.T) {
	entries := func(first, last, term uint64) (es []raft.Entry) {
		for i := first; i <= last; i++ {
			es = append(es, raft.Entry{Index: i, Term: term, Data: encodeCommand(opPut, fmt.Sprint(i), nil)})
		}
		return es
	}
	member := raft.State{Term: 3, Joined: true}
	for _, tc := range []struct {
		name       string
		engine     func(e *storageengine.StorageEngine) error // default: nothing applied
		log        func(s *raft.Storage) error                // nil: no Raft log
		wantState  raft.State
		wantBase   uint64
		wantTerm   uint64
		wantLen    int
		wantAppied uint64
	}{
		{name: "new node"},
		{name: "engine lost its latest writes",
			engine:    func(e *storageengine.StorageEngine) error { return e.Apply([]storageengine.Entry{{Seq: 4, Key: "a"}}) },
			log:       func(s *raft.Storage) error { return errors.Join(s.SaveState(member), s.Append(entries(1, 9, 3))) },
			wantState: member, wantLen: 9, wantAppied: 4},
		{name: "engine lost writes that the log no longer has",
			engine: func(e *storageengine.StorageEngine) error { return e.Apply([]storageengine.Entry{{Seq: 4, Key: "a"}}) },
			log: func(s *raft.Storage) error {
				return errors.Join(s.SaveState(member), s.Append(entries(1, 9, 3)), s.Compact(6, 3))
			},
			wantState: raft.State{Term: 3, Repair: true}, wantBase: 6, wantTerm: 3, wantLen: 3, wantAppied: 6},
		{name: "log lost its end",
			engine:    func(e *storageengine.StorageEngine) error { return e.Apply([]storageengine.Entry{{Seq: 9, Key: "a"}}) },
			log:       func(s *raft.Storage) error { return errors.Join(s.SaveState(member), s.Append(entries(1, 5, 2))) },
			wantState: raft.State{Term: 3}, wantBase: 9, wantTerm: 2, wantAppied: 9},
		{name: "log is gone",
			engine:    func(e *storageengine.StorageEngine) error { return e.Apply([]storageengine.Entry{{Seq: 9, Key: "a"}}) },
			wantState: raft.State{Repair: true}, wantBase: 9, wantTerm: 1, wantAppied: 9},
		{name: "crash after installing a snapshot, log too short", engine: installed(20, 7),
			log:       func(s *raft.Storage) error { return errors.Join(s.SaveState(member), s.Append(entries(1, 5, 2))) },
			wantState: member, wantBase: 20, wantTerm: 7, wantAppied: 20},
		{name: "crash after installing a snapshot, log differs", engine: installed(5, 7),
			log:       func(s *raft.Storage) error { return errors.Join(s.SaveState(member), s.Append(entries(1, 9, 2))) },
			wantState: member, wantBase: 5, wantTerm: 7, wantAppied: 5},
		{name: "snapshot was installed long ago", engine: installed(5, 7),
			log: func(s *raft.Storage) error {
				return errors.Join(s.SaveState(member), s.Reset(5, 7), s.Append(entries(6, 9, 8)), s.Compact(5, 7))
			},
			wantState: member, wantBase: 5, wantTerm: 7, wantLen: 4, wantAppied: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := ShardConfig{Engine: openEngineIn(t, dir), RaftDir: filepath.Join(dir, "raft"), LogBytes: defaultLogBytes}
			defer cfg.Engine.Close()
			if tc.engine != nil {
				if err := tc.engine(cfg.Engine); err != nil {
					t.Fatal(err)
				}
			}
			if tc.log != nil {
				s, _, err := raft.OpenStorage(cfg.RaftDir, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				if err := tc.log(s); err != nil {
					t.Fatal(err)
				}
				s.Close()
			}
			for _, when := range []string{"first start", "second start"} {
				s, got, err := openLog(cfg)
				if err != nil {
					t.Fatal(err)
				}
				s.Close()
				if got.State != tc.wantState || got.Base != tc.wantBase || got.BaseTerm != tc.wantTerm ||
					len(got.Entries) != tc.wantLen || got.Applied != tc.wantAppied {
					t.Errorf("%s: state=%+v base=%d/%d entries=%d applied=%d", when, got.State, got.Base, got.BaseTerm, len(got.Entries), got.Applied)
				}
			}
		})
	}
}

// installed gives an engine the data of a snapshot.
func installed(index, term uint64) func(e *storageengine.StorageEngine) error {
	return func(e *storageengine.StorageEngine) error {
		w, err := e.NewSnapshot()
		if err != nil {
			return err
		}
		return w.Commit(index, snapshotName(index, term))
	}
}

func TestCommand_RoundTrip(t *testing.T) {
	for _, e := range []storageengine.Entry{
		{Seq: 1, Key: "k", Value: []byte("v")}, {Seq: 2, Key: "", Value: []byte{0}}, {Seq: 3, Key: strings.Repeat("k", 300), Tombstone: true},
	} {
		op := opPut
		if e.Tombstone {
			op = opDelete
		}
		got, err := decodeCommand(e.Seq, encodeCommand(op, e.Key, e.Value))
		if err != nil || got.Key != e.Key || string(got.Value) != string(e.Value) || got.Tombstone != e.Tombstone || got.Seq != e.Seq {
			t.Errorf("got %+v, %v, want %+v", got, err, e)
		}
	}
	for _, b := range [][]byte{nil, {opPut}, {9, 0}, {opPut, 5, 'a'}, {opPut, 0xff}} {
		if _, err := decodeCommand(1, b); err == nil {
			t.Errorf("%v was accepted", b)
		}
	}
}
