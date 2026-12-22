package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	coordinator "kvstore/pkg/kvstore/coordinator"
	"kvstore/pkg/kvstore/raft"
	storageengine "kvstore/pkg/kvstore/storageEngine"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

/* ====================================================================================
	HELPERS
==================================================================================== */

// stubServer is a node whose answers a test chooses.
type stubServer struct {
	UnimplementedKVStoreServer
	get   func(ctx context.Context, key string) (*ForwardGetResponse, error)
	write func(ctx context.Context) error
	calls int
}

func (s *stubServer) ForwardGet(ctx context.Context, r *ForwardGetRequest) (*ForwardGetResponse, error) {
	if s.get == nil {
		return &ForwardGetResponse{}, nil
	}
	return s.get(ctx, r.Key)
}

func (s *stubServer) ForwardPut(ctx context.Context, _ *ForwardPutRequest) (*ForwardPutResponse, error) {
	s.calls++
	return &ForwardPutResponse{Success: true}, s.write(ctx)
}

func (s *stubServer) ForwardDelete(ctx context.Context, _ *ForwardDeleteRequest) (*ForwardDeleteResponse, error) {
	s.calls++
	return &ForwardDeleteResponse{Success: true}, s.write(ctx)
}

// serve starts a gRPC server over an in-memory connection and returns an adapter
// connected to it.
func serve(t *testing.T, register func(s *ggrpc.Server)) *NodeClientAdapter {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := ggrpc.NewServer(ServerOptions()...)
	register(s)
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	conn, err := ggrpc.NewClient("passthrough:///bufnet",
		append(DialOptions(), ggrpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &NodeClientAdapter{conn: conn, client: NewKVStoreClient(conn), shardID: "s1"}
}

func serveStub(t *testing.T, stub *stubServer) *NodeClientAdapter {
	t.Helper()
	return serve(t, func(s *ggrpc.Server) { RegisterKVStoreServer(s, stub) })
}

// newNode opens a node with one shard in dir. The caller starts it.
func newNode(t *testing.T, id, dir string, peers map[string]coordinator.NodeClient) (*coordinator.Coordinator, *storageengine.StorageEngine) {
	t.Helper()
	e, err := storageengine.OpenStorageEngine(filepath.Join(dir, "s1"), 64<<20, 64<<20, 256<<20, 10)
	if err != nil {
		t.Fatal(err)
	}
	s, err := coordinator.NewShard(coordinator.ShardConfig{ID: "s1", NodeID: id, Peers: peers, Preferred: "n0",
		Engine: e, RaftDir: filepath.Join(dir, "s1", "raft"), Tick: 20 * time.Millisecond, LogBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return coordinator.NewCoordinator(coordinator.NewShardRouter(nil), s), e
}

// oneNode runs a cluster of a single node.
func oneNode(t *testing.T) (*NodeClientAdapter, *storageengine.StorageEngine) {
	t.Helper()
	c, e := newNode(t, "n0", t.TempDir(), nil)
	c.Start()
	t.Cleanup(c.Close)
	if err := c.WaitReady(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	return serve(t, func(s *ggrpc.Server) { NewGRPCServer("n0", c).Register(s) }), e
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

/* ====================================================================================
	FORWARDED REQUESTS
==================================================================================== */

func TestGRPC_ForwardPutGetDelete(t *testing.T) {
	a, engine := oneNode(t)
	ctx := ctxT(t)
	for key, val := range map[string][]byte{
		"text": []byte("v"), "empty": {}, "binary": {0, 1, 0xff, 0xfe, 0}, "": []byte("empty key"),
		// The largest accepted entry must pass through every RPC that carries one.
		"large": make([]byte, coordinator.MaxEntryBytes-5),
	} {
		if err := a.ForwardPut(ctx, key, val); err != nil {
			t.Fatalf("ForwardPut(%q): %v", key, err)
		}
		got, found, err := a.ForwardGet(ctx, key)
		if err != nil || !found || !bytes.Equal(got, val) {
			t.Fatalf("ForwardGet(%q) = (len %d, %v, %v), want len %d", key, len(got), found, err, len(val))
		}
	}
	if v, err := engine.Get("text"); err != nil || string(v) != "v" {
		t.Fatalf("server engine Get = (%q, %v), want v", v, err)
	}
	if err := a.ForwardDelete(ctx, "text"); err != nil {
		t.Fatalf("ForwardDelete: %v", err)
	}
	if v, found, err := a.ForwardGet(ctx, "text"); err != nil || found {
		t.Fatalf("ForwardGet after delete = (%q, %v, %v), want (nil, false, nil)", v, found, err)
	}
	if err := a.ForwardDelete(ctx, "text"); !errors.Is(err, coordinator.ErrNotFound) {
		t.Fatalf("ForwardDelete of a missing key = %v, want ErrNotFound", err)
	}
	if err := a.ForwardPut(ctx, "large", make([]byte, coordinator.MaxEntryBytes)); !errors.Is(err, coordinator.ErrTooLarge) {
		t.Errorf("ForwardPut over the limit = %v, want ErrTooLarge", err)
	}
}

// The deadline set by the original caller must reach the node that does the work.
func TestGRPC_DeadlinePropagatesToServer(t *testing.T) {
	seen := make(chan error, 1)
	a := serveStub(t, &stubServer{write: func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			seen <- ctx.Err()
			return ctx.Err()
		case <-time.After(5 * time.Second):
			seen <- errors.New("server context never ended")
			return nil
		}
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := a.ForwardPut(ctx, "k", []byte("v")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("client err = %v, want DeadlineExceeded", err)
	}
	if err := <-seen; !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("server-side ctx ended with %v, want deadline/cancel", err)
	}
}

// A node that does not lead the shard must say so, and must not do anything else.
func TestGRPC_FollowerRefusesForwardedWrites(t *testing.T) {
	never := map[string]coordinator.NodeClient{"n1": nowhere{}, "n2": nowhere{}}
	c, _ := newNode(t, "n0", t.TempDir(), never)
	c.Start()
	t.Cleanup(c.Close)
	a := serve(t, func(s *ggrpc.Server) { NewGRPCServer("n0", c).Register(s) })
	if err := a.ForwardPut(ctxT(t), "k", nil); !errors.Is(err, coordinator.ErrNotLeader) {
		t.Errorf("ForwardPut = %v, want ErrNotLeader", err)
	}
	if _, _, err := a.ForwardGet(ctxT(t), "k"); !errors.Is(err, coordinator.ErrUnavailable) {
		t.Errorf("ForwardGet from a node without data = %v, want ErrUnavailable", err)
	}
}

// nowhere is a node that cannot be reached.
type nowhere struct{}

func (nowhere) ForwardGet(context.Context, string) ([]byte, bool, error) {
	return nil, false, coordinator.ErrUnreachable
}
func (nowhere) ForwardPut(context.Context, string, []byte) error { return coordinator.ErrUnreachable }
func (nowhere) ForwardDelete(context.Context, string) error      { return coordinator.ErrUnreachable }
func (nowhere) SendRaft(context.Context, []raft.Message) error   { return coordinator.ErrUnreachable }
func (nowhere) FetchSnapshot(context.Context, func(coordinator.SnapshotChunk) error) error {
	return coordinator.ErrUnreachable
}

func TestGRPC_GetSeqNum(t *testing.T) {
	a, _ := oneNode(t)
	ask := func(shard string) (uint64, error) {
		resp, err := a.client.GetSeqNum(metadata.AppendToOutgoingContext(ctxT(t), shardIDKey, shard), &GetSeqNumRequest{})
		return resp.GetSeqNum(), err
	}
	before, err := ask("s1")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ForwardPut(ctxT(t), "k", nil); err != nil {
		t.Fatal(err)
	}
	if after, err := ask("s1"); err != nil || after <= before {
		t.Errorf("GetSeqNum = %d, %v after a write, want more than %d", after, err, before)
	}
	if _, err := ask("s2"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("GetSeqNum for a shard the node does not hold = %v", err)
	}
}

/* ====================================================================================
	CLUSTER
==================================================================================== */

// Three nodes that talk over gRPC must elect a leader and replicate, and give a wiped
// node a full copy once the log no longer reaches back far enough.
func TestGRPC_Cluster(t *testing.T) {
	ids := []string{"n0", "n1", "n2"}
	dirs, nodes, engines := map[string]string{}, map[string]*coordinator.Coordinator{}, map[string]*storageengine.StorageEngine{}
	addrs, servers := map[string]string{}, map[string]*ggrpc.Server{}
	for _, id := range ids {
		dirs[id] = t.TempDir()
	}
	start := func(id string) {
		addr := addrs[id]
		if addr == "" {
			addr = "127.0.0.1:0"
		}
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		addrs[id] = lis.Addr().String()
		s := ggrpc.NewServer(ServerOptions()...)
		servers[id] = s
		peers := map[string]coordinator.NodeClient{}
		for _, other := range ids {
			if other != id {
				peers[other] = &lateAdapter{addr: func() string { return addrs[other] }}
			}
		}
		nodes[id], engines[id] = newNode(t, id, dirs[id], peers)
		NewGRPCServer(id, nodes[id]).Register(s)
		go s.Serve(lis)
	}
	stop := func(id string) {
		servers[id].Stop()
		nodes[id].Close()
	}
	for _, id := range ids {
		start(id)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			stop(id)
		}
	})
	for _, id := range ids {
		nodes[id].Start()
	}
	for _, id := range ids {
		if err := nodes[id].WaitReady(ctxT(t)); err != nil {
			t.Fatal(err)
		}
	}

	stop("n2")
	dirs["n2"] = t.TempDir()
	want := map[string]int{}
	for i := range 60 { // more than the log keeps
		key, size := fmt.Sprintf("k%02d", i%20), 1<<20+i
		if err := nodes["n1"].Put(ctxT(t), key, bytes.Repeat([]byte{byte(i)}, size)); err != nil {
			t.Fatal(err)
		}
		want[key] = size
	}
	start("n2")
	nodes["n2"].Start()
	if err := nodes["n2"].WaitReady(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	for key, size := range want {
		if v, err := engines["n2"].Get(key); err != nil || len(v) != size {
			t.Errorf("n2 has %d bytes for %s, %v; want %d", len(v), key, err, size)
		}
	}
}

// lateAdapter dials when it is first used, because the nodes' ports are not known
// before all of them listen.
type lateAdapter struct {
	addr func() string
	a    *NodeClientAdapter
	once sync.Once
}

func (l *lateAdapter) get() *NodeClientAdapter {
	l.once.Do(func() {
		a, err := NewNodeClientAdapter(l.addr())
		if err != nil {
			panic(err)
		}
		l.a = a.ForShard("s1")
	})
	return l.a
}

func (l *lateAdapter) ForwardGet(ctx context.Context, key string) ([]byte, bool, error) {
	return l.get().ForwardGet(ctx, key)
}
func (l *lateAdapter) ForwardPut(ctx context.Context, key string, value []byte) error {
	return l.get().ForwardPut(ctx, key, value)
}
func (l *lateAdapter) ForwardDelete(ctx context.Context, key string) error {
	return l.get().ForwardDelete(ctx, key)
}
func (l *lateAdapter) SendRaft(ctx context.Context, ms []raft.Message) error {
	return l.get().SendRaft(ctx, ms)
}
func (l *lateAdapter) FetchSnapshot(ctx context.Context, f func(coordinator.SnapshotChunk) error) error {
	return l.get().FetchSnapshot(ctx, f)
}
