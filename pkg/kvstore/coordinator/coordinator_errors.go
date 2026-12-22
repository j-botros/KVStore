package coordinator

import (
	"errors"
)

var (
	ErrNotFound     = errors.New("key not found")
	ErrUnknownShard = errors.New("this node does not hold the shard")
	ErrTooLarge     = errors.New("the key and value are too large")
	ErrRecovering   = errors.New("the shard is being recovered")
	ErrBusy         = errors.New("too many writes are waiting for a majority of the nodes")

	// ErrUnavailable means that no node could serve the request. A write was not done.
	ErrUnavailable = errors.New("no node that can serve the key is available")
	// ErrUncertain means that contact was lost while a write was on its way.
	ErrUncertain = errors.New("the write may or may not have been saved")

	// Between nodes: the write was certainly not done, and another node may do it.
	ErrNotLeader   = errors.New("this node does not lead the shard")
	ErrUnreachable = errors.New("the node cannot be reached")
)

// notDone reports whether err rules out that the write happened, so that it can be
// tried again. Trying again after any other error could do it twice.
func notDone(err error) bool {
	return errors.Is(err, ErrNotLeader) || errors.Is(err, ErrUnreachable)
}
