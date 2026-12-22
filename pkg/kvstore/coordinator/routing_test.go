package coordinator

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"
)

/* ====================================================================================
	HELPERS
==================================================================================== */

// mockNodeClient is a NodeClient whose answers a test chooses. Raft messages to it are
// lost.
type mockNodeClient struct {
	forwardGetFunc    func(ctx context.Context, key string) ([]byte, bool, error)
	forwardPutFunc    func(ctx context.Context, key string, value []byte) error
	forwardDeleteFunc func(ctx context.Context, key string) error

	mu    sync.Mutex
	calls []string
}

func (m *mockNodeClient) record(call string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, call)
}

func (m *mockNodeClient) Calls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

func (m *mockNodeClient) ForwardGet(ctx context.Context, key string) ([]byte, bool, error) {
	m.record("get:" + key)
	if m.forwardGetFunc != nil {
		return m.forwardGetFunc(ctx, key)
	}
	return nil, false, nil
}

func (m *mockNodeClient) ForwardPut(ctx context.Context, key string, value []byte) error {
	m.record("put:" + key + "=" + string(value))
	if m.forwardPutFunc != nil {
		return m.forwardPutFunc(ctx, key, value)
	}
	return nil
}

func (m *mockNodeClient) ForwardDelete(ctx context.Context, key string) error {
	m.record("delete:" + key)
	if m.forwardDeleteFunc != nil {
		return m.forwardDeleteFunc(ctx, key)
	}
	return nil
}

func (m *mockNodeClient) SendRaft(context.Context, []raft.Message) error { return ErrUnreachable }
func (m *mockNodeClient) FetchSnapshot(context.Context, func(SnapshotChunk) error) error {
	return ErrUnreachable
}

const testTick = 10 * time.Millisecond

func openEngineIn(t *testing.T, dir string) *storageengine.StorageEngine {
	t.Helper()
	e, err := storageengine.OpenStorageEngine(dir, 64<<20, 64<<20, 256<<20, 10)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// newShard starts a shard [minKey, maxKey) in a fresh directory. With peers, it is a
// follower until it is told otherwise, because no peer answers it.
func newShard(t *testing.T, minKey, maxKey string, peers map[string]NodeClient) *Shard {
	t.Helper()
	dir := t.TempDir()
	s, err := NewShard(ShardConfig{ID: "s1", MinKey: minKey, MaxKey: maxKey, NodeID: "n0", Peers: peers,
		Engine: openEngineIn(t, dir), RaftDir: filepath.Join(dir, "raft"), Tick: testTick})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	s.Start()
	return s
}

// follow makes a node look like the leader of a shard.
func follow(t *testing.T, s *Shard, leader string) {
	t.Helper()
	err := s.ReceiveRaft(context.Background(), []raft.Message{{Type: raft.MsgHeartbeat, From: leader, To: s.nodeID, Term: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the shard to follow "+leader, func() bool { return s.Status().Leader == leader })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func timeout(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

/* ====================================================================================
	LOCAL SHARDS
==================================================================================== */

func TestOwnsKey_Bounds(t *testing.T) {
	tests := []struct {
		min, max string
		key      string
		want     bool
	}{
		// ["", "I")
		{"", "I", "", true},
		{"", "I", "A", true},
		{"", "I", "H", true},
		{"", "I", "Hzzz", true},
		{"", "I", "I", false},
		{"", "I", "I0", false},
		// ["I", "Q")
		{"I", "Q", "Hzzz", false},
		{"I", "Q", "I", true},
		{"I", "Q", "I0", true},
		{"I", "Q", "Pzzz", true},
		{"I", "Q", "Q", false},
		{"I", "Q", "Q0", false},
		// ["Q", "")
		{"Q", "", "Pzzz", false},
		{"Q", "", "Q", true},
		{"Q", "", "z", true},
		{"Q", "", "\xff\xff", true},
		// ["", "") owns everything
		{"", "", "", true},
		{"", "", "anything", true},
	}
	for _, tc := range tests {
		c := &Shard{minKey: tc.min, maxKey: tc.max}
		if got := c.ownsKey(tc.key); got != tc.want {
			t.Errorf("[%q,%q).ownsKey(%q) = %v, want %v", tc.min, tc.max, tc.key, got, tc.want)
		}
	}
}

// A shard with one node works like a plain store.
func TestCoordinator_OneNode(t *testing.T) {
	c := NewCoordinator(NewShardRouter(nil), newShard(t, "", "", nil))
	ctx := timeout(t, 10*time.Second)
	if err := c.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"k": "v", "": "empty key", "empty value": "", "bin\x00\xff": "\x00\xff"} {
		if err := c.Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
		if got, err := c.Get(ctx, k); err != nil || string(got) != v {
			t.Errorf("Get(%q) = %q, %v, want %q", k, got, err, v)
		}
	}
	if err := c.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get of a deleted key = %v", err)
	}
	if err := c.Delete(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Delete of a missing key = %v", err)
	}
	if err := c.Put(ctx, "big", make([]byte, MaxEntryBytes)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("Put over the limit = %v", err)
	}
	if err := c.PutHere(ctx, "big", make([]byte, MaxEntryBytes)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("PutHere over the limit = %v", err)
	}
}

func TestCoordinator_ShardsAreSeparate(t *testing.T) {
	low, high := newShard(t, "", "m", nil), newShard(t, "m", "", nil)
	high.id = "s2"
	c := NewCoordinator(NewShardRouter(nil), low, high)
	ctx := timeout(t, 10*time.Second)
	for _, k := range []string{"a", "z"} {
		if err := c.Put(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := low.engine.Get("z"); err == nil {
		t.Error("z is in the wrong engine")
	}
	if _, err := high.engine.Get("z"); err != nil {
		t.Errorf("z is not in its engine: %v", err)
	}
	if s, err := c.Shard("s2"); err != nil || s != high {
		t.Errorf("Shard(s2) = %v, %v", s, err)
	}
	if _, err := c.Shard("nope"); !errors.Is(err, ErrUnknownShard) {
		t.Errorf("Shard(nope) = %v", err)
	}
}

func TestFollower_ForwardsWritesToLeader(t *testing.T) {
	failure := errors.New("failure")
	for _, tc := range []struct {
		name   string
		answer error
		want   error
	}{
		{"done", nil, nil},
		{"not found", ErrNotFound, ErrNotFound},
		{"failed", failure, failure},
		{"uncertain", ErrUncertain, ErrUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader := &mockNodeClient{
				forwardPutFunc:    func(context.Context, string, []byte) error { return tc.answer },
				forwardDeleteFunc: func(context.Context, string) error { return tc.answer },
			}
			other := &mockNodeClient{}
			s := newShard(t, "", "", map[string]NodeClient{"n1": leader, "n2": other})
			follow(t, s, "n1")
			c := NewCoordinator(NewShardRouter(nil), s)
			if err := c.Put(timeout(t, time.Second), "k", []byte("v")); !errors.Is(err, tc.want) {
				t.Errorf("Put = %v, want %v", err, tc.want)
			}
			follow(t, s, "n1")
			if err := c.Delete(timeout(t, time.Second), "k"); !errors.Is(err, tc.want) {
				t.Errorf("Delete = %v, want %v", err, tc.want)
			}
			if got := leader.Calls(); !slices.Equal(got, []string{"put:k=v", "delete:k"}) {
				t.Errorf("the leader got %v, want each write once", got)
			}
			if got := other.Calls(); len(got) > 0 {
				t.Errorf("a follower got %v", got)
			}
		})
	}
}

// A write that was certainly not done is tried again, on the new leader if there is
// one by then.
func TestFollower_RetriesOnNewLeader(t *testing.T) {
	var s *Shard
	old, next := &mockNodeClient{}, &mockNodeClient{}
	old.forwardPutFunc = func(context.Context, string, []byte) error {
		_ = s.ReceiveRaft(context.Background(), []raft.Message{{Type: raft.MsgHeartbeat, From: "n2", To: "n0", Term: 2000}})
		return ErrNotLeader
	}
	s = newShard(t, "", "", map[string]NodeClient{"n1": old, "n2": next})
	follow(t, s, "n1")
	if err := NewCoordinator(nil, s).Put(timeout(t, 5*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := next.Calls(); !slices.Equal(got, []string{"put:k=v"}) {
		t.Errorf("the new leader got %v", got)
	}
}

// A node never passes on what another node forwarded to it, or two nodes that disagree
// about the leader would send it back and forth.
func TestForwardedRequestsStayHere(t *testing.T) {
	leader := &mockNodeClient{}
	s := newShard(t, "", "m", map[string]NodeClient{"n1": leader, "n2": &mockNodeClient{}})
	follow(t, s, "n1")
	remote := &mockNodeClient{}
	c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{MinKey: "m", Leader: remote}}), s)
	ctx := timeout(t, time.Second)
	if err := c.PutHere(ctx, "a", nil); !errors.Is(err, ErrNotLeader) {
		t.Errorf("PutHere = %v, want ErrNotLeader", err)
	}
	if err := c.DeleteHere(ctx, "a"); !errors.Is(err, ErrNotLeader) {
		t.Errorf("DeleteHere = %v, want ErrNotLeader", err)
	}
	if _, err := c.GetHere("a"); !errors.Is(err, ErrRecovering) {
		t.Errorf("GetHere = %v, want ErrRecovering", err)
	}
	if err := c.PutHere(ctx, "z", nil); !errors.Is(err, ErrUnknownShard) {
		t.Errorf("PutHere for another shard = %v, want ErrUnknownShard", err)
	}
	if _, err := c.GetHere("z"); !errors.Is(err, ErrUnknownShard) {
		t.Errorf("GetHere for another shard = %v, want ErrUnknownShard", err)
	}
	if len(leader.Calls())+len(remote.Calls()) > 0 {
		t.Errorf("passed on %v and %v", leader.Calls(), remote.Calls())
	}
}

func TestWrite_WithoutLeader(t *testing.T) {
	s := newShard(t, "", "", map[string]NodeClient{"n1": &mockNodeClient{}, "n2": &mockNodeClient{}})
	c := NewCoordinator(nil, s)
	if err := c.Put(timeout(t, 50*time.Millisecond), "k", nil); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Put with little time = %v, want ErrUnavailable", err)
	}
	start := time.Now()
	if err := c.Put(context.Background(), "k", nil); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Put = %v, want ErrUnavailable", err)
	}
	if d := time.Since(start); d < writePatience || d > writePatience+2*time.Second {
		t.Errorf("gave up after %v, want %v", d, writePatience)
	}
}

// A node that has no usable data yet asks another one, the leader first.
func TestGet_NotReadyAsksOthers(t *testing.T) {
	found := func(context.Context, string) ([]byte, bool, error) { return []byte("v"), true, nil }
	leader, other := &mockNodeClient{forwardGetFunc: found}, &mockNodeClient{forwardGetFunc: found}
	s := newShard(t, "", "", map[string]NodeClient{"n1": other, "n2": leader})
	follow(t, s, "n2")
	if v, err := NewCoordinator(nil, s).Get(timeout(t, time.Second), "k"); err != nil || string(v) != "v" {
		t.Errorf("Get = %q, %v", v, err)
	}
	if len(leader.Calls()) != 1 || len(other.Calls()) != 0 {
		t.Errorf("leader got %v, the other node %v", leader.Calls(), other.Calls())
	}
}

/* ====================================================================================
	SHARDS ON OTHER NODES
==================================================================================== */

func TestCoordinator_Remote_Get(t *testing.T) {
	sentinel := errors.New("remote failure")
	tests := []struct {
		name    string
		fn      func(context.Context, string) ([]byte, bool, error)
		want    string
		wantErr error
	}{
		{"found", func(context.Context, string) ([]byte, bool, error) { return []byte("rv"), true, nil }, "rv", nil},
		{"not found", func(context.Context, string) ([]byte, bool, error) { return nil, false, nil }, "", ErrNotFound},
		{"error", func(context.Context, string) ([]byte, bool, error) { return nil, false, sentinel }, "", sentinel},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			remote := &mockNodeClient{forwardGetFunc: tc.fn}
			c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{MinKey: "I", Leader: remote}}))
			v, err := c.Get(context.Background(), "K")
			if !errors.Is(err, tc.wantErr) || string(v) != tc.want {
				t.Fatalf("Get = (%q, %v), want (%q, %v)", v, err, tc.want, tc.wantErr)
			}
			if got := remote.Calls(); !slices.Equal(got, []string{"get:K"}) {
				t.Fatalf("remote calls = %v, want [get:K]", got)
			}
		})
	}
}

func TestGet_RemoteReadFailsOver(t *testing.T) {
	ok := &mockNodeClient{forwardGetFunc: func(context.Context, string) ([]byte, bool, error) { return []byte("v"), true, nil }}
	missing := &mockNodeClient{}
	down := &mockNodeClient{forwardGetFunc: func(context.Context, string) ([]byte, bool, error) { return nil, false, ErrUnavailable }}
	frozen := &mockNodeClient{forwardGetFunc: func(ctx context.Context, _ string) ([]byte, bool, error) {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}}
	for _, tc := range []struct {
		name  string
		nodes []NodeClient
		want  error
	}{
		{"first node down", []NodeClient{down, ok}, nil},
		{"first node frozen", []NodeClient{frozen, ok}, nil},
		{"two nodes bad", []NodeClient{down, frozen, ok}, nil},
		{"a missing key is an answer", []NodeClient{missing, ok}, ErrNotFound},
		{"all down", []NodeClient{down, down}, ErrUnavailable},
		{"all frozen", []NodeClient{frozen, frozen}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := NewShardRouter([]ShardNodeConfig{{Leader: tc.nodes[0], Followers: tc.nodes[1:]}})
			v, err := NewCoordinator(router).Get(timeout(t, 300*time.Millisecond), "k")
			if !errors.Is(err, tc.want) || (tc.want == nil && string(v) != "v") {
				t.Errorf("Get = (%q, %v), want err %v", v, err, tc.want)
			}
		})
	}
}

// Writes find the leader among the shard's nodes, and then stay with it.
func TestRemote_WritesFindTheLeader(t *testing.T) {
	refuse := func(err error) func(context.Context, string, []byte) error {
		return func(context.Context, string, []byte) error { return err }
	}
	down, follower, leader := &mockNodeClient{forwardPutFunc: refuse(ErrUnreachable)}, &mockNodeClient{forwardPutFunc: refuse(ErrNotLeader)}, &mockNodeClient{}
	c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{Leader: down, Followers: []NodeClient{follower, leader}}}))
	for range 3 {
		if err := c.Put(timeout(t, time.Second), "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	for name, n := range map[string]*mockNodeClient{"unreachable node": down, "follower": follower} {
		if got := len(n.Calls()); got != 1 {
			t.Errorf("the %s was asked %d times, want once", name, got)
		}
	}
	if got := len(leader.Calls()); got != 3 {
		t.Errorf("the leader got %d writes, want 3", got)
	}
}

// If a write may have been done, doing it again could undo a newer one.
func TestRemote_UncertainWriteIsNotRepeated(t *testing.T) {
	for _, answer := range []error{ErrUncertain, ErrBusy, errors.New("other")} {
		first, second := &mockNodeClient{forwardPutFunc: func(context.Context, string, []byte) error { return answer }}, &mockNodeClient{}
		c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{Leader: first, Followers: []NodeClient{second}}}))
		if err := c.Put(timeout(t, time.Second), "k", nil); !errors.Is(err, answer) {
			t.Errorf("Put = %v, want %v", err, answer)
		}
		if n := len(first.Calls()) + len(second.Calls()); n != 1 {
			t.Errorf("%v: the write was sent %d times", answer, n)
		}
	}
}

func TestRemote_NoNodes(t *testing.T) {
	c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{}}))
	if err := c.Put(timeout(t, time.Second), "k", nil); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Put = %v, want ErrUnavailable", err)
	}
}

func TestCoordinator_Remote_NoShardForKey(t *testing.T) {
	c := NewCoordinator(NewShardRouter(nil))
	ctx := context.Background()
	if _, err := c.Get(ctx, "K"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("Get err = %v, want a routing error (not ErrNotFound)", err)
	}
	if err := c.Put(ctx, "K", nil); err == nil {
		t.Errorf("Put err = nil, want routing error")
	}
	if err := c.Delete(ctx, "K"); err == nil {
		t.Errorf("Delete err = nil, want routing error")
	}
}

func TestCoordinator_Remote_ContextPassedThrough(t *testing.T) {
	remote := &mockNodeClient{forwardGetFunc: func(ctx context.Context, _ string) ([]byte, bool, error) {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}}
	c := NewCoordinator(NewShardRouter([]ShardNodeConfig{{MinKey: "I", Leader: remote}}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Get(ctx, "K"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Get err = %v, want context.DeadlineExceeded", err)
	}
}
