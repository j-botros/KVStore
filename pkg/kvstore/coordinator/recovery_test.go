package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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
		out := fmt.Sprintf("%+v", r.shard().position())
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
	term := leader.shard().position().Term
	leader.wipe()
	leader.start(true, coordClient{follower.c})
	assertSame(t, "leader", leader, follower)
	if got := leader.shard().position().Term; got != term {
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

	err := ahead.shard().ReplicateEntry(LogEntry{Term: leader.shard().position().Term, SeqNum: 4, Operation: "PUT", Key: "other", Value: []byte("1")})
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
		term := leader.shard().position().Term
		leader.put("d", "1")
		leader.damage()
		leader.start(true, coordClient{follower.c})
		if got := mustGet(t, leader.c, "d"); got != "1" {
			t.Errorf("Get(d) = %q", got)
		}
		if got := leader.shard().position().Term; got <= term {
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

/* ====================================================================================
	Start
==================================================================================== */

// switchClient is a peer that can be unreachable.
type switchClient struct {
	NodeClient
	down atomic.Bool
}

func (c *switchClient) Position(ctx context.Context) (Position, error) {
	if c.down.Load() {
		return Position{}, errors.New("peer down")
	}
	return c.NodeClient.Position(ctx)
}

func (c *switchClient) ForwardGet(ctx context.Context, key string) ([]byte, bool, error) {
	if c.down.Load() {
		return nil, false, ErrUnavailable
	}
	return c.NodeClient.ForwardGet(ctx, key)
}

// boot opens a replica's directory and starts it the way a node does.
func (r *replica) boot(isLeader bool, peers ...NodeClient) {
	r.t.Helper()
	var leader NodeClient
	if !isLeader {
		leader, peers = peers[0], nil
	}
	r.c = newSingleShard(openEngineIn(r.t, r.dir), NewShardRouter(nil), leader, "", "", isLeader, peers)
	r.shard().checkDelay = 20 * time.Millisecond
	r.c.Start()
	r.t.Cleanup(r.c.Close)
}

// A new cluster whose nodes start together must come up by itself.
func TestStart_NewClusterFormsItself(t *testing.T) {
	leader, follower := &replica{t: t, dir: t.TempDir()}, &replica{t: t, dir: t.TempDir()}
	toFollower, toLeader := &switchClient{}, &switchClient{}
	toFollower.down.Store(true)
	toLeader.down.Store(true)
	leader.boot(true, toFollower)
	follower.boot(false, toLeader)
	if _, err := leader.c.Get(context.Background(), "k"); !errors.Is(err, ErrRecovering) {
		t.Errorf("empty leader that reached no follower: Get err = %v, want ErrRecovering", err)
	}
	if _, err := leader.shard().Position(); !errors.Is(err, ErrRecovering) {
		t.Errorf("empty leader offered itself as donor: err = %v, want ErrRecovering", err)
	}

	toFollower.NodeClient, toLeader.NodeClient = coordClient{follower.c}, coordClient{leader.c}
	toFollower.down.Store(false)
	toLeader.down.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, r := range []*replica{leader, follower} {
		if err := r.c.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
	}
	leader.put("k", "v")
	waitFor(t, "replication", func() bool { return follower.shard().GetSeqNum() == 1 })
	assertSame(t, "follower", follower, leader)
}

// A wiped leader must wait for a follower that is slow to start, and not begin an
// empty history that would replace the follower's data.
func TestStart_WipedLeaderWaitsForFollower(t *testing.T) {
	leader, follower := newPair(t)
	leader.wipe()
	peer := &switchClient{NodeClient: coordClient{follower.c}}
	peer.down.Store(true)
	leader.boot(true, peer)
	time.Sleep(3 * recoveryRetryDelay)
	if err := leader.c.Put(context.Background(), "x", nil); !errors.Is(err, ErrRecovering) {
		t.Errorf("Put before recovery: err = %v, want ErrRecovering", err)
	}
	peer.down.Store(false)
	waitFor(t, "the leader to recover", leader.shard().Ready)
	assertSame(t, "leader", leader, follower)
}

// A follower with intact data serves it while its leader is away. One without
// must not answer "not found" for keys that exist.
func TestStart_FollowerWithoutLeader(t *testing.T) {
	_, follower := newPair(t)
	down := &switchClient{}
	down.down.Store(true)
	follower.boot(false, down)
	waitFor(t, "the follower to serve", follower.shard().Ready)
	if got := mustGet(t, follower.c, "a"); got != "1" {
		t.Errorf("Get(a) = %q, want 1", got)
	}

	follower.c.Close()
	follower.damage()
	empty := &replica{t: t, dir: t.TempDir()}
	for name, r := range map[string]*replica{"damaged": follower, "empty": empty} {
		r.boot(false, down)
		time.Sleep(2 * recoveryRetryDelay)
		if _, err := r.c.Get(context.Background(), "a"); !errors.Is(err, ErrUnavailable) {
			t.Errorf("%s follower: Get err = %v, want ErrUnavailable", name, err)
		}
	}
}

// A running follower notices by itself that it misses writes the leader no longer
// has queued, even if no further write arrives.
func TestStart_FollowerCatchesUpWithoutNewWrites(t *testing.T) {
	leader, follower := newPair(t)
	follower.boot(false, coordClient{leader.c})
	waitFor(t, "the follower to serve", follower.shard().Ready)
	leader.put("a", "2") // this leader has no replication queue
	waitFor(t, "the follower to catch up", func() bool { return follower.shard().GetSeqNum() == 4 })
	assertSame(t, "follower", follower, leader)
}
