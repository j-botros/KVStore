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

// Errors must mean the same on both sides of a forwarded request.
func TestGRPC_ErrorsKeepTheirMeaning(t *testing.T) {
	all := []error{coordinator.ErrNotFound, coordinator.ErrNotLeader, coordinator.ErrTooLarge, coordinator.ErrBusy,
		coordinator.ErrUncertain, coordinator.ErrUnavailable, coordinator.ErrUnreachable, context.DeadlineExceeded}
	for _, tc := range []struct {
		sent, want error // want is the only one of the errors above that must match; nil if none
	}{
		{coordinator.ErrNotFound, coordinator.ErrNotFound},
		{coordinator.ErrNotLeader, coordinator.ErrNotLeader},
		{coordinator.ErrTooLarge, coordinator.ErrTooLarge},
		{coordinator.ErrBusy, coordinator.ErrBusy},
		{coordinator.ErrUncertain, coordinator.ErrUncertain},
		{context.DeadlineExceeded, context.DeadlineExceeded},
		{errors.New("boom"), nil},
	} {
		a := serveStub(t, &stubServer{write: func(context.Context) error { return toStatus(tc.sent) }})
		for op, err := range map[string]error{
			"put":    a.ForwardPut(ctxT(t), "k", nil),
			"delete": a.ForwardDelete(ctxT(t), "k"),
		} {
			if err == nil {
				t.Errorf("%s: %v was lost", op, tc.sent)
			}
			for _, e := range all {
				if errors.Is(err, e) != (e == tc.want) {
					t.Errorf("%s: %v arrived as %v", op, tc.sent, err)
				}
			}
		}
	}

	a := serveStub(t, &stubServer{get: func(context.Context, string) (*ForwardGetResponse, error) {
		return nil, toStatus(coordinator.ErrRecovering)
	}})
	if _, _, err := a.ForwardGet(ctxT(t), "k"); !errors.Is(err, coordinator.ErrUnavailable) {
		t.Errorf("get: ErrRecovering arrived as %v, want ErrUnavailable", err)
	}
}

// A write to a node that is down was certainly not done. If the connection breaks while
// the node works on it, that is not known.
func TestGRPC_WriteErrorsTellWhatHappened(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := ggrpc.NewServer(ServerOptions()...)
	arrived := make(chan struct{})
	RegisterKVStoreServer(s, &stubServer{write: func(ctx context.Context) error {
		close(arrived)
		<-ctx.Done()
		return ctx.Err()
	}})
	go s.Serve(lis)
	defer s.Stop()
	a, err := NewNodeClientAdapter(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-arrived
		s.Stop()
	}()
	if err := a.ForwardPut(ctxT(t), "k", nil); !errors.Is(err, coordinator.ErrUncertain) {
		t.Errorf("connection broke during the write: %v, want ErrUncertain", err)
	}
	for start := time.Now(); time.Since(start) < time.Second; time.Sleep(20 * time.Millisecond) {
		if err := a.ForwardPut(ctxT(t), "k", nil); !errors.Is(err, coordinator.ErrUnreachable) {
			t.Fatalf("node is down: %v, want ErrUnreachable", err)
		}
	}
}
