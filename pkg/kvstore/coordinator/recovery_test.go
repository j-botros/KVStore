package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// replica is one node's copy of a single-shard cluster, for recovery tests.
type replica struct {
	t      *testing.T
	dir    string
	c      *Coordinator
	deltas int // recovery streams received as a delta
	copies int // and as a full copy
}

func (r *replica) shard() *Shard { return r.c.shards[0] }

func (r *replica) put(key, value string) {
	r.t.Helper()
	if err := r.c.Put(context.Background(), key, []byte(value)); err != nil {
		r.t.Fatal(err)
	}
}

// countingPeer records which kind of recovery stream a replica received.
type countingPeer struct {
	NodeClient
	r *replica
}

func (p countingPeer) Replay(ctx context.Context, from Position, onChunk func(ReplayChunk) error) error {
	return p.NodeClient.Replay(ctx, from, func(c ReplayChunk) error {
		if c.IsLast && c.Delta {
			p.r.deltas++
		} else if c.IsLast {
			p.r.copies++
		}
		return onChunk(c)
	})
}

// start opens the replica's directory, as after a restart, and recovers it.
func (r *replica) start(isLeader bool, peers ...NodeClient) {
	r.t.Helper()
	var leader NodeClient
	var followers []NodeClient
	for i := range peers {
		peers[i] = countingPeer{peers[i], r}
	}
	if isLeader {
		followers = peers
	} else {
		leader = peers[0]
	}
	r.c = newSingleShard(openEngineIn(r.t, r.dir), NewShardRouter(nil), leader, "", "", isLeader, followers)
	if err := r.c.RecoverIfNeeded(context.Background()); err != nil {
		r.t.Fatal(err)
	}
}

func (r *replica) wipe() {
	r.t.Helper()
	if err := os.RemoveAll(r.dir); err != nil {
		r.t.Fatal(err)
	}
}

// damage marks the replica's storage as having lost entries.
func (r *replica) damage() {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, "wal", "0.log.corrupt"), nil, 0644); err != nil {
		r.t.Fatal(err)
	}
}

func assertSame(t *testing.T, name string, got, want *replica) {
	t.Helper()
	dump := func(r *replica) string {
		out := fmt.Sprintf("%+v", r.shard().Position())
		if err := r.shard().engine.Scan(func(k string, v []byte) error { out += fmt.Sprintf(" %s=%s", k, v); return nil }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if g, w := dump(got), dump(want); g != w {
		t.Errorf("%s holds\n  %s\nwant\n  %s", name, g, w)
	}
}

// newPair returns a leader and a follower that hold the same three keys. The
// leader is not connected, so later writes reach the follower only by recovery.
func newPair(t *testing.T) (leader, follower *replica) {
	t.Helper()
	leader, follower = &replica{t: t, dir: t.TempDir()}, &replica{t: t, dir: t.TempDir()}
	leader.start(true)
	for _, k := range []string{"a", "b", "c"} {
		leader.put(k, "1")
	}
	follower.start(false, coordClient{leader.c})
	assertSame(t, "new follower", follower, leader)
	follower.copies, follower.deltas = 0, 0
	return leader, follower
}

func TestRecovery_FollowerBehindGetsDelta(t *testing.T) {
	leader, follower := newPair(t)
	leader.put("a", "2")
	if err := leader.c.Delete(context.Background(), "b"); err != nil {
		t.Fatal(err)
	}
	follower.start(false, coordClient{leader.c})
	assertSame(t, "follower", follower, leader)
	if follower.deltas != 1 || follower.copies != 0 {
		t.Errorf("got %d deltas and %d copies, want one delta", follower.deltas, follower.copies)
	}

	follower.start(false, coordClient{leader.c})
	if follower.deltas != 1 || follower.copies != 0 {
		t.Error("an up-to-date follower recovered again")
	}
}

func TestRecovery_DamagedFollowerGetsFullCopy(t *testing.T) {
	leader, follower := newPair(t)
	follower.damage()
	follower.start(false, coordClient{leader.c})
	assertSame(t, "follower", follower, leader)
	if follower.copies != 1 || follower.shard().engine.Damaged() {
		t.Errorf("copies = %d, damaged = %v; want 1, false", follower.copies, follower.shard().engine.Damaged())
	}
}

// A wiped leader that copied everything from its only follower goes on with the
// same history, so the follower needs no copy.
func TestRecovery_WipedLeaderKeepsTermIfAllAnswer(t *testing.T) {
	leader, follower := newPair(t)
	term := leader.shard().Position().Term
	leader.wipe()
	leader.start(true, coordClient{follower.c})
	assertSame(t, "leader", leader, follower)
	if got := leader.shard().Position().Term; got != term {
		t.Errorf("term = %q, want %q", got, term)
	}
}

// If a follower was unreachable it may be ahead of what the leader recovered. Its
// extra writes share sequence numbers with new ones, so it must copy everything.
func TestRecovery_UnreachableFollowerThatWasAheadConverges(t *testing.T) {
	leader, behind := newPair(t)
	ahead := &replica{t: t, dir: t.TempDir()}
	leader.put("lost", "1")
	ahead.start(false, coordClient{leader.c})

	down := &mockNodeClient{getSeqNumFunc: func(context.Context) (uint64, error) { return 0, errors.New("down") }}
	leader.wipe()
	leader.start(true, coordClient{behind.c}, down)
	leader.put("other", "1") // same sequence number as "lost"

	err := ahead.shard().ReplicateEntry(LogEntry{Term: leader.shard().Position().Term, SeqNum: 4, Operation: "PUT", Key: "other", Value: []byte("1")})
	if !errors.Is(err, ErrOutOfSync) {
		t.Errorf("entry of another history: err = %v, want ErrOutOfSync", err)
	}
	ahead.start(false, coordClient{leader.c})
	behind.start(false, coordClient{leader.c})
	assertSame(t, "follower that was ahead", ahead, leader)
	assertSame(t, "follower that was behind", behind, leader)
}

func TestRecovery_DamagedLeader(t *testing.T) {
	t.Run("copies a follower that has everything", func(t *testing.T) {
		leader, follower := newPair(t)
		leader.damage()
		leader.start(true, coordClient{follower.c})
		assertSame(t, "leader", leader, follower)
		if leader.copies != 1 || leader.shard().engine.Damaged() {
			t.Errorf("copies = %d, damaged = %v; want 1, false", leader.copies, leader.shard().engine.Damaged())
		}
	})
	t.Run("keeps its data if the follower has less", func(t *testing.T) {
		leader, follower := newPair(t)
		term := leader.shard().Position().Term
		leader.put("d", "1")
		leader.damage()
		leader.start(true, coordClient{follower.c})
		if got := mustGet(t, leader.c, "d"); got != "1" {
			t.Errorf("Get(d) = %q", got)
		}
		if got := leader.shard().Position().Term; got <= term {
			t.Errorf("term = %q, want one after %q", got, term)
		}
		follower.start(false, coordClient{leader.c})
		assertSame(t, "follower", follower, leader)
	})
}

// An empty leader must not make a follower discard its data.
func TestRecovery_FollowerKeepsDataIfLeaderIsEmpty(t *testing.T) {
	leader, follower := newPair(t)
	leader.wipe()
	leader.start(true) // knows of no followers, so it starts afresh
	follower.start(false, coordClient{leader.c})
	if got := mustGet(t, follower.c, "a"); got != "1" {
		t.Errorf("Get(a) = %q, want 1", got)
	}
}
