package coordinator

import (
	"errors"
)

var (
	ErrNotFound     = errors.New("key not found")
	ErrUnknownShard = errors.New("this node does not hold the shard")
	ErrReadOnly     = errors.New("this node is a follower and does not accept writes for this shard")
)
