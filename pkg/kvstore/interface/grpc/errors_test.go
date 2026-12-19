package grpc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	coordinator "kvstore/pkg/kvstore/coordinator"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Errors must mean the same on both sides of a forwarded request.
func TestGRPC_ErrorsKeepTheirMeaning(t *testing.T) {
	for _, tc := range []struct {
		sent, want error
		code       codes.Code
	}{
		{coordinator.ErrNotFound, coordinator.ErrNotFound, codes.NotFound},
		{coordinator.ErrReadOnly, coordinator.ErrReadOnly, codes.FailedPrecondition},
		{coordinator.ErrTooLarge, coordinator.ErrTooLarge, codes.InvalidArgument},
		{coordinator.ErrRecovering, coordinator.ErrUnavailable, codes.Unavailable},
		{context.DeadlineExceeded, context.DeadlineExceeded, codes.DeadlineExceeded},
		{errors.New("boom"), nil, codes.Internal},
	} {
		leader := &fakeNode{
			put:    func(context.Context, string, []byte) error { return tc.sent },
			delete: func(context.Context, string) error { return tc.sent },
		}
		a, _, _, _ := newNode(t, nodeOpts{leaderClient: leader})
		for op, err := range map[string]error{
			"put":    a.ForwardPut(ctxT(t), "k", nil),
			"delete": a.ForwardDelete(ctxT(t), "k"),
		} {
			if (tc.want != nil && !errors.Is(err, tc.want)) || status.Code(err) != tc.code {
				t.Errorf("%s: %v arrived as %v (code %v), want %v (code %v)", op, tc.sent, err, status.Code(err), tc.want, tc.code)
			}
		}
	}
}

// Two nodes that each think the other leads must not bounce a request forever.
func TestGRPC_ForwardingLoopEnds(t *testing.T) {
	toB := &lateNode{}
	a, _, _, _ := newNode(t, nodeOpts{leaderClient: toB})
	b, _, _, _ := newNode(t, nodeOpts{leaderClient: a})
	toB.NodeClient = b
	err := a.ForwardPut(ctxT(t), "k", []byte("v"))
	if status.Code(err) != codes.Internal && status.Code(err) != codes.Aborted {
		t.Errorf("err = %v, want the loop to be reported, not a timeout", err)
	}
	if n := toB.puts.Load(); n > maxHops {
		t.Errorf("the request went round %d times", n)
	}
}

// lateNode is a peer whose target is set later, so two nodes can be each other's.
type lateNode struct {
	coordinator.NodeClient
	puts atomic.Int32
}

func (n *lateNode) ForwardPut(ctx context.Context, key string, value []byte) error {
	n.puts.Add(1)
	return n.NodeClient.ForwardPut(ctx, key, value)
}
