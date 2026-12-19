package grpc

import (
	"context"
	"errors"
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
