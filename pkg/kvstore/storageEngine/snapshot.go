package storageengine

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const (
	snapshotTmp   = "snapshot.tmp" // a snapshot being received
	snapshotReady = "snapshot"     // a complete snapshot being installed
)

// SnapshotWriter receives a full copy of another engine's data next to the
// current data, then replaces the current data with it in one step. Until Commit
// the engine keeps serving its old data.
type SnapshotWriter struct {
	e       *StorageEngine
	dir     string
	mem     *memtable
	files   []manifestFile
	maxSeq  uint64
	filenum uint64
}

// NewSnapshot starts receiving a snapshot and discards any unfinished one. Only
// one may be open at a time.
func (e *StorageEngine) NewSnapshot() (*SnapshotWriter, error) {
	dir := filepath.Join(e.dir, snapshotTmp)
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("NewSnapshot: %w", err)
	}
	for _, sub := range []string{"wal", "sstables"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0755); err != nil {
			return nil, fmt.Errorf("NewSnapshot: %w", err)
		}
	}
	return &SnapshotWriter{e: e, dir: dir, mem: newMemtable()}, nil
}

// Add appends entries to the snapshot. Each key may appear only once.
func (w *SnapshotWriter) Add(entries []Entry) error {
	for _, en := range entries {
		if en.Tombstone {
			w.mem.delete(en.Key, en.Seq)
		} else {
			w.mem.insert(en.Key, en.Value, en.Seq)
		}
		w.maxSeq = max(w.maxSeq, en.Seq)
		if w.mem.sizeBytes >= w.e.sstCapacity {
			if err := w.writeSst(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *SnapshotWriter) writeSst() error {
	if w.mem.numKeys == 0 {
		return nil
	}
	w.filenum++
	if _, err := newSstFromMemtable(w.dir, w.filenum, w.mem, w.e.crcTable); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	w.files = append(w.files, manifestFile{Level: 0, Filenum: w.filenum})
	w.mem = newMemtable()
	return nil
}

// Commit replaces all of the engine's data with the snapshot and sets its last
// sequence number and term. If the process dies midway, the next start finds either the
// old data or the complete snapshot.
func (w *SnapshotWriter) Commit(lastSeq uint64, term string) error {
	if w.maxSeq > lastSeq {
		return fmt.Errorf("snapshot: %w: entry %d is newer than the snapshot, %d", ErrBadSeq, w.maxSeq, lastSeq)
	}
	if err := w.writeSst(); err != nil {
		return err
	}
	// A snapshot holds no tombstones, so as far as this engine knows, any up to
	// lastSeq may be missing.
	m := manifest{Files: w.files, FlushedSeq: lastSeq, PrunedSeq: lastSeq, Term: term}
	if err := writeManifest(w.dir, m); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}

	// Stop flushes, compactions, reads and writes while the files change.
	e := w.e
	e.flushMu.Lock()
	defer e.flushMu.Unlock()
	for !e.compacting.CompareAndSwap(false, true) {
		time.Sleep(time.Millisecond)
	}
	defer e.compacting.Store(false)
	e.mu.Lock()
	defer e.mu.Unlock()

	// This rename is the point of no return.
	if err := os.Rename(w.dir, filepath.Join(e.dir, snapshotReady)); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	if err := syncDir(e.dir); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}

	// rebuildEngine installs the snapshot, then loads it like any other start.
	fresh, err := rebuildEngine(e.dir, e.memCapacity, e.sstCapacity, e.sstables.l0Capacity, e.sstables.growthFactor)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	e.active, e.immutables = fresh.active, fresh.immutables
	e.nextSeq, e.nextFileNumber = fresh.nextSeq, fresh.nextFileNumber
	e.flushedSeq.Store(fresh.flushedSeq.Load())
	e.prunedSeq.Store(fresh.prunedSeq.Load())
	e.term.Store(fresh.Term())
	e.keysTotal.Store(fresh.keysTotal.Load())
	e.dataBytes.Store(fresh.dataBytes.Load())
	e.sstables.mu.Lock()
	e.sstables.levels = fresh.sstables.levels
	e.sstables.mu.Unlock()
	return nil
}

// Abort discards the snapshot. It does nothing after a successful Commit.
func (w *SnapshotWriter) Abort() {
	_ = os.RemoveAll(w.dir)
}

// installSnapshot finishes replacing the data in dir if a complete snapshot is
// waiting there, and deletes an incomplete one. It can be interrupted and run
// again at any point.
func installSnapshot(dir string) error {
	if err := os.RemoveAll(filepath.Join(dir, snapshotTmp)); err != nil {
		return err
	}
	ready := filepath.Join(dir, snapshotReady)
	if _, err := os.Stat(ready); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	for _, name := range []string{"wal", "sstables", manifestName} {
		src, dst := filepath.Join(ready, name), filepath.Join(dir, name)
		if _, err := os.Stat(src); os.IsNotExist(err) {
			continue // moved before an interruption
		} else if err != nil {
			return err
		}
		if err := os.RemoveAll(dst); err != nil {
			return err
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(filepath.Join(dir, manifestName+corruptSuffix)); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return os.RemoveAll(ready)
}
