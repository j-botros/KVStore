package storageengine

import (
	"errors"
	"fmt"
	"log/slog"
)

// Entry is one write in an engine's log.
type Entry struct {
	Seq       uint64
	Key       string
	Value     []byte // empty for a tombstone
	Tombstone bool   // the write deletes Key
}

// LastSeq returns the sequence number of the newest write, or 0 if there is none.
// It survives restarts.
func (e *StorageEngine) LastSeq() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.nextSeq - 1
}

// Apply writes entries that already have sequence numbers, such as those
// replicated from another node. The numbers must increase, starting above
// LastSeq; gaps are allowed. Deleting an absent key is not an error here, because
// the entry still takes up its place in the log.
//
// The entries become durable together: after an error, none were written.
//
// Errors:
//   - ErrBadSeq: Thrown if the sequence numbers do not increase.
//   - Throws errors if writing to the WAL fails.
func (e *StorageEngine) Apply(entries []Entry) error { return e.apply(entries, true) }

// ApplyUnsynced is Apply without waiting for the disk. A crash can undo the latest
// entries, but only from some point on, so LastSeq then tells which are gone. It is
// for callers that can apply those again. See Sync.
func (e *StorageEngine) ApplyUnsynced(entries []Entry) error { return e.apply(entries, false) }

// Sync makes everything applied so far durable and returns the last sequence number
// that covers.
func (e *StorageEngine) Sync() (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.nextSeq - 1, e.active.wal.sync() // older WALs were synced by rotateLocked
}

func (e *StorageEngine) apply(entries []Entry, sync bool) error {
	if len(entries) == 0 {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	last := e.nextSeq - 1
	for _, en := range entries {
		if en.Seq <= last {
			return fmt.Errorf("%w: got %d after %d", ErrBadSeq, en.Seq, last)
		}
		last = en.Seq
	}
	if err := e.active.wal.writeEntries(entries, sync); err != nil {
		return err
	}
	for _, en := range entries {
		e.insertLocked(en)
	}
	e.nextSeq = last + 1
	e.flushIfFullLocked()
	return nil
}

// insertLocked puts an entry that is already in the WAL into the active memtable
// and updates the live key counts. Callers hold e.mu.
func (e *StorageEngine) insertLocked(en Entry) {
	old, err := e.getLocked(en.Key)
	if !errors.Is(err, ErrKeyNotFound) { // an unreadable old value still counts as a key
		e.keysTotal.Add(-1)
		e.dataBytes.Add(-int64(len(en.Key) + len(old)))
	}
	if en.Tombstone {
		e.active.memtable.delete(en.Key, en.Seq)
		return
	}
	e.active.memtable.insert(en.Key, en.Value, en.Seq)
	e.keysTotal.Add(1)
	e.dataBytes.Add(int64(len(en.Key) + len(en.Value)))
}

// flushIfFullLocked starts a background flush if the active memtable has reached
// its capacity. Callers hold e.mu.
func (e *StorageEngine) flushIfFullLocked() {
	if e.active.memtable.sizeBytes >= e.memCapacity {
		if err := e.rotateLocked(); err != nil {
			slog.Error("cannot start a new memtable; keeping the full one", "dir", e.dir, "error", err)
			return
		}
		e.background(func() { _ = e.flushImmutables() })
	}
}

// Term names the history this engine's log belongs to. Two engines with the same
// term hold the same write at every sequence number both have reached. It is ""
// until SetTerm or a snapshot sets it.
func (e *StorageEngine) Term() string {
	t, _ := e.term.Load().(string)
	return t
}

// SetTerm durably starts a new history for the engine's log.
func (e *StorageEngine) SetTerm(term string) error {
	old := e.Term()
	e.term.Store(term)
	if err := e.saveManifest(); err != nil {
		e.term.Store(old)
		return fmt.Errorf("SetTerm: %w", err)
	}
	return nil
}

func (e *StorageEngine) raisePrunedSeq(seq uint64) {
	for {
		old := e.prunedSeq.Load()
		if seq <= old || e.prunedSeq.CompareAndSwap(old, seq) {
			return
		}
	}
}
