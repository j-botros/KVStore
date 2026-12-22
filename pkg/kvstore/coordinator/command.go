package coordinator

import (
	"encoding/binary"
	"fmt"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// MaxEntryBytes is the largest key and value, together, that a node accepts. It
// must fit in one message between nodes: an entry that cannot be sent would block
// replication of everything after it.
const MaxEntryBytes = 16 << 20

const (
	opPut byte = iota + 1
	opDelete
)

// A command is a write as it is stored in the Raft log: the operation, the length of
// the key, the key and the value.
func encodeCommand(op byte, key string, value []byte) []byte {
	b := make([]byte, 0, 1+binary.MaxVarintLen64+len(key)+len(value))
	b = append(b, op)
	b = binary.AppendUvarint(b, uint64(len(key)))
	b = append(b, key...)
	return append(b, value...)
}

// decodeCommand returns the command at a log index as an entry for the engine.
func decodeCommand(index uint64, b []byte) (storageengine.Entry, error) {
	if len(b) > 1 {
		n, size := binary.Uvarint(b[1:])
		if rest := b[1+max(size, 0):]; size > 0 && n <= uint64(len(rest)) {
			switch e := (storageengine.Entry{Seq: index, Key: string(rest[:n])}); b[0] {
			case opPut:
				e.Value = rest[n:]
				return e, nil
			case opDelete:
				e.Tombstone = true
				return e, nil
			}
		}
	}
	return storageengine.Entry{}, fmt.Errorf("entry %d of the Raft log is not a known command", index)
}
