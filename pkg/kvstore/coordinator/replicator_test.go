package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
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
