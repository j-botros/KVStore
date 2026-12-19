package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// flakyFollower records the entries it accepts and can be switched off.
type flakyFollower struct {
	mockNodeClient
	mu       sync.Mutex
	down     bool
	attempts int
	got      []uint64
}

func (f *flakyFollower) ReplicateEntry(_ context.Context, e LogEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.down {
		return errors.New("follower down")
	}
	f.got = append(f.got, e.SeqNum)
	return nil
}

func (f *flakyFollower) setDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

func (f *flakyFollower) state() (got []uint64, attempts int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.got), f.attempts
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A follower that was down gets every missed entry, in order, once it returns,
// and does not hold up writes or the other follower.
func TestReplicator_RetriesInOrder(t *testing.T) {
	flaky, healthy := &flakyFollower{down: true}, &flakyFollower{}
	c, _ := newTestCoord(t, coordOpts{isLeader: true, followers: []NodeClient{flaky, healthy}})
	var want []uint64
	for i := 1; i <= 20; i++ {
		if err := c.Put(context.Background(), fmt.Sprint(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
		want = append(want, uint64(i))
	}
	waitFor(t, "the healthy follower", func() bool { got, _ := healthy.state(); return len(got) == 20 })
	waitFor(t, "a retry", func() bool { _, n := flaky.state(); return n >= 2 })
	flaky.setDown(false)
	waitFor(t, "the returning follower", func() bool { got, _ := flaky.state(); return len(got) >= 20 })
	for name, f := range map[string]*flakyFollower{"flaky": flaky, "healthy": healthy} {
		if got, _ := f.state(); !slices.Equal(got, want) {
			t.Errorf("%s follower received %v, want 1..20 in order", name, got)
		}
	}
}

// The queue for a follower that stays down is bounded, keeping the newest entries.
func TestReplicator_QueueIsBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := newReplicator(ctx, "s1", &flakyFollower{down: true})
	const extra = 100
	for i := 1; i <= maxQueuedEntries+extra; i++ {
		r.enqueue(LogEntry{SeqNum: uint64(i)})
	}
	r.mu.Lock()
	if len(r.queue) != maxQueuedEntries || r.queue[0].SeqNum != extra+1 {
		t.Errorf("queue holds %d entries from seq %d, want %d from %d", len(r.queue), r.queue[0].SeqNum, maxQueuedEntries, extra+1)
	}
	r.mu.Unlock()

	big := make([]byte, maxQueuedBytes/2+1)
	for i := 1; i <= 3; i++ {
		r.enqueue(LogEntry{SeqNum: uint64(maxQueuedEntries + extra + i), Value: big})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.queue) != 1 || r.queuedBytes != len(big) {
		t.Errorf("queue holds %d entries, %d bytes; want only the last, %d bytes", len(r.queue), r.queuedBytes, len(big))
	}
}

func TestReplicator_StopsWhenShardCloses(t *testing.T) {
	f := &flakyFollower{down: true}
	c, _ := newTestCoord(t, coordOpts{isLeader: true, followers: []NodeClient{f}})
	if err := c.Put(context.Background(), "k", nil); err != nil {
		t.Fatal(err)
	}
	s := c.shards[0]
	s.Close()
	waitFor(t, "the sender to stop", func() bool {
		s.replicators[0].mu.Lock()
		defer s.replicators[0].mu.Unlock()
		return !s.replicators[0].running
	})
}

// openEngineIn opens an engine in its own directory, for tests with several nodes.
func openEngineIn(t *testing.T, dir string) *storageengine.StorageEngine {
	t.Helper()
	e, err := storageengine.OpenStorageEngine(dir, 64<<20, 64<<20, 4096, 10)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// A follower that misses entries its leader no longer has queued, as after a
// leader restart, refuses the next one, catches up, and then accepts it.
func TestReplicateEntry_GapStartsCatchUp(t *testing.T) {
	dir, ctx := t.TempDir(), context.Background()
	before := newSingleShard(openEngineIn(t, dir), NewShardRouter(nil), nil, "", "", true, nil) // no follower: entries are lost
	for _, k := range []string{"a", "b", "c"} {
		if err := before.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatal(err)
		}
	}

	var leader *Coordinator
	follower := newSingleShard(openEngineIn(t, t.TempDir()), NewShardRouter(nil),
		&mockNodeClient{
			getSeqNumFunc: func(ctx context.Context) (uint64, error) { return coordClient{leader}.GetSeqNum(ctx) },
			replaySnapshotFunc: func(ctx context.Context, seq uint64, onChunk func(uint64, []LogEntry, bool) error) error {
				return coordClient{leader}.ReplaySnapshot(ctx, seq, onChunk)
			},
		}, "", "", false, nil)
	leader = newSingleShard(openEngineIn(t, dir), NewShardRouter(nil), nil, "", "", true, []NodeClient{coordClient{follower}})

	if err := follower.shards[0].ReplicateEntry(LogEntry{SeqNum: 3, Operation: "PUT", Key: "c"}); !errors.Is(err, ErrOutOfSync) {
		t.Errorf("entry after a gap: err = %v, want ErrOutOfSync", err)
	}
	if err := leader.Put(ctx, "d", []byte("v-d")); err != nil {
		t.Fatal(err)
	}
	if err := leader.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the follower to catch up", func() bool { return follower.shards[0].GetSeqNum() == 5 })
	for _, k := range []string{"b", "c", "d"} {
		if got := mustGet(t, follower, k); got != "v-"+k {
			t.Errorf("Get(%s) = %q, want %q", k, got, "v-"+k)
		}
	}
	if _, err := follower.Get(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get(a) err = %v, want ErrNotFound", err)
	}
}

func TestReplicateEntry_RefusesWrongRoleAndKey(t *testing.T) {
	entry := LogEntry{SeqNum: 1, Operation: "PUT", Key: "Z", Value: []byte("v")}
	leader, _ := newTestCoord(t, coordOpts{isLeader: true})
	if err := leader.shards[0].ReplicateEntry(entry); !errors.Is(err, ErrNotLeader) {
		t.Errorf("replicating to a leader: err = %v, want ErrNotLeader", err)
	}
	follower, _ := newTestCoord(t, coordOpts{minKey: "A", maxKey: "M"})
	if err := follower.shards[0].ReplicateEntry(entry); !errors.Is(err, ErrWrongShard) {
		t.Errorf("key out of range: err = %v, want ErrWrongShard", err)
	}
	for _, c := range []*Coordinator{leader, follower} {
		if got := c.shards[0].GetSeqNum(); got != 0 {
			t.Errorf("seq = %d after a refused entry, want 0", got)
		}
	}
}

// Entries that arrive while a copy is being received must not be applied: the
// copy would silently replace them.
func TestReplicateEntry_RefusedDuringRecovery(t *testing.T) {
	var follower *Coordinator
	entry := LogEntry{SeqNum: 1, Operation: "PUT", Key: "k", Value: []byte("v")}
	leader := &mockNodeClient{
		getSeqNumFunc: func(context.Context) (uint64, error) { return 7, nil },
		replaySnapshotFunc: func(_ context.Context, _ uint64, onChunk func(uint64, []LogEntry, bool) error) error {
			if err := follower.shards[0].ReplicateEntry(entry); !errors.Is(err, ErrRecovering) {
				t.Errorf("err = %v, want ErrRecovering", err)
			}
			return onChunk(7, nil, true)
		},
	}
	follower, _ = newTestCoord(t, coordOpts{leaderClient: leader})
	if err := follower.RecoverIfNeeded(context.Background()); err != nil {
		t.Fatal(err)
	}
	entry.SeqNum = 8
	if err := follower.shards[0].ReplicateEntry(entry); err != nil {
		t.Errorf("after recovery: %v", err)
	}
}
