package grpc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	coordinator "kvstore/pkg/kvstore/coordinator"

	ggrpc "google.golang.org/grpc"
)

// A peer that was down for a while must be usable soon after it returns.
func TestGRPC_ReconnectsQuickly(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	a, err := NewNodeClientAdapter("self", addr)
	if err != nil {
		t.Fatal(err)
	}
	for start := time.Now(); time.Since(start) < 4*time.Second; time.Sleep(50 * time.Millisecond) { // let the backoff grow
		if _, _, err := a.ForwardGet(ctxT(t), "k"); !errors.Is(err, coordinator.ErrUnavailable) {
			t.Fatalf("peer down: err = %v, want ErrUnavailable", err)
		}
	}

	if lis, err = net.Listen("tcp", addr); err != nil {
		t.Skipf("the port was taken meanwhile: %v", err)
	}
	s := ggrpc.NewServer(ServerOptions()...)
	RegisterKVStoreServer(s, NewGRPCServer("peer", coordinator.NewCoordinator(coordinator.NewShardRouter(
		[]coordinator.ShardNodeConfig{{Leader: &fakeNode{}}}))))
	go s.Serve(lis)
	defer s.Stop()
	start := time.Now()
	for {
		if _, _, err = a.ForwardGet(ctxT(t), "k"); err == nil {
			break
		}
		if time.Since(start) > 4*time.Second {
			t.Fatalf("not reconnected %v after the peer returned: %v", time.Since(start), err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A call without a short deadline, such as a recovery stream, must not hang on a
// peer that accepted the connection and then went silent.
func TestGRPC_SilentPeerIsNoticed(t *testing.T) {
	t.Parallel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := ggrpc.NewServer(ServerOptions()...)
	blocked := &fakeNode{get: func(ctx context.Context, _ string) ([]byte, bool, error) {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}}
	RegisterKVStoreServer(s, NewGRPCServer("peer", coordinator.NewCoordinator(coordinator.NewShardRouter(
		[]coordinator.ShardNodeConfig{{Leader: blocked}}))))
	go s.Serve(&freezingListener{lis, time.Second})
	defer s.Stop()

	a, err := NewNodeClientAdapter("self", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*(pingInterval+pingTimeout))
	defer cancel()
	if _, _, err := a.ForwardGet(ctx, "k"); !errors.Is(err, coordinator.ErrUnavailable) {
		t.Errorf("err = %v, want ErrUnavailable", err)
	}
}

// freezingListener's connections stop delivering data some time after they open,
// like those of a suspended process.
type freezingListener struct {
	net.Listener
	after time.Duration
}

func (l *freezingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &freezingConn{Conn: c, at: time.Now().Add(l.after)}, nil
}

type freezingConn struct {
	net.Conn
	at time.Time
}

func (c *freezingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	for err == nil && time.Now().After(c.at) {
		_, err = c.Conn.Read(make([]byte, 1024)) // swallow everything
	}
	return n, err
}
