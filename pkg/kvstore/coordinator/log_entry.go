package coordinator

import (
	"fmt"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// LogEntry represents a single write operation in the replication log.
// NodeClientAdapter translates it to the wire format when sending to followers.
type LogEntry struct {
	Term      string // history the entry belongs to; see Position
	SeqNum    uint64 // monotonically increasing log index
	Operation string // "PUT" | "DELETE"
	Key       string
	Value     []byte // empty for DELETE
}

// toEngine converts an entry received from a peer for the storage engine.
func (e LogEntry) toEngine() (storageengine.Entry, error) {
	switch e.Operation {
	case "PUT":
		return storageengine.Entry{Seq: e.SeqNum, Key: e.Key, Value: e.Value}, nil
	case "DELETE":
		return storageengine.Entry{Seq: e.SeqNum, Key: e.Key, Tombstone: true}, nil
	default:
		return storageengine.Entry{}, fmt.Errorf("unknown replication operation %q", e.Operation)
	}
}
