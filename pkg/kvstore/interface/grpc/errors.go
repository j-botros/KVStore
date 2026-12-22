package grpc

import (
	"context"
	"errors"
	"fmt"

	coordinator "kvstore/pkg/kvstore/coordinator"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errorCodes lists the errors that keep their meaning between nodes. Several
// errors may share a code; the receiver then gets the first of them.
var errorCodes = []struct {
	err  error
	code codes.Code
}{
	{coordinator.ErrNotFound, codes.NotFound},
	{coordinator.ErrNotLeader, codes.FailedPrecondition},
	{coordinator.ErrBusy, codes.ResourceExhausted},
	{coordinator.ErrUncertain, codes.Aborted},
	{coordinator.ErrTooLarge, codes.InvalidArgument},
	{coordinator.ErrUnavailable, codes.Unavailable},
	{coordinator.ErrRecovering, codes.Unavailable},
	{context.DeadlineExceeded, codes.DeadlineExceeded},
	{context.Canceled, codes.Canceled},
}

// toStatus turns a coordinator error into the gRPC error sent to the caller.
func toStatus(err error) error {
	for _, m := range errorCodes {
		if errors.Is(err, m.err) {
			return status.Error(m.code, err.Error())
		}
	}
	return status.Error(codes.Internal, err.Error())
}

// fromStatus turns a gRPC error from a peer back into a coordinator error. The
// gRPC status stays available through status.Code.
func fromStatus(err error) error {
	for _, m := range errorCodes {
		if status.Code(err) == m.code {
			return fmt.Errorf("%w: %w", m.err, err)
		}
	}
	return err
}
