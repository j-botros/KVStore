package coordinator

import (
	"errors"
)

var (
	ErrNotFound     = errors.New("key not found")
	ErrUnknownShard = errors.New("this node does not hold the shard")
	ErrReadOnly     = errors.New("this node is a follower and does not accept writes for this shard")

	ErrUnavailable = errors.New("the node responsible for the key cannot be reached")
	ErrTooLarge    = errors.New("the key and value are too large")

	// Reasons to refuse a replicated entry.
	ErrNotLeader  = errors.New("the sender does not lead this shard")
	ErrWrongShard = errors.New("the key is outside this shard's range")
	ErrOutOfSync  = errors.New("entries before this one are missing")
	ErrRecovering = errors.New("the shard is being recovered")
)
