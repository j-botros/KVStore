package coordinator

import (
	"context"
	"errors"
	"fmt"
	"time"

	storageengine "kvstore/pkg/kvstore/storageEngine"
)

// SnapshotChunk is one part of a full copy of a shard.
type SnapshotChunk struct {
	// The copy holds every write up to the log entry with this index and term.
	Index, Term uint64
	Entries     []storageengine.Entry // in key order
	IsLast      bool
}

const (
	// A chunk is sent once it reaches either limit. The size limit keeps chunks well
	// below the largest message gRPC accepts.
	maxChunkEntries = 500
	maxChunkBytes   = 1 << 20

	// snapshotTimeout bounds one transfer, in case the sender hangs.
	snapshotTimeout = 10 * time.Minute
)

// SendSnapshot sends a full copy of the shard as of now. Writes continue meanwhile.
// The final chunk may be empty.
func (s *Shard) SendSnapshot(send func(SnapshotChunk) error) error {
	view, chunk, err := s.snapshotView()
	if err != nil {
		return err
	}
	defer view.Close()
	size := 0
	err = view.Live(func(en storageengine.Entry) error {
		chunk.Entries = append(chunk.Entries, en)
		size += len(en.Key) + len(en.Value)
		if len(chunk.Entries) < maxChunkEntries && size < maxChunkBytes {
			return nil
		}
		err := send(chunk)
		chunk.Entries, size = nil, 0
		return err
	})
	if err != nil {
		return err
	}
	chunk.IsLast = true
	return send(chunk)
}

// snapshotView returns a view of the engine and the log position it stands for.
func (s *Shard) snapshotView() (*storageengine.View, SnapshotChunk, error) {
	for range 10 {
		view, err := s.engine.NewView()
		if err != nil {
			return nil, SnapshotChunk{}, err
		}
		c := SnapshotChunk{Index: view.LastSeq()}
		known, broken := false, false
		open := s.group.call(func() {
			c.Term, known = s.group.raft.EntryTerm(c.Index)
			broken = s.group.raft.Repairing()
		})
		if known && !broken {
			return view, c, nil
		}
		view.Close()
		if !open || broken {
			break
		}
		// The log was compacted past the view in between. Take a newer one.
	}
	return nil, SnapshotChunk{}, ErrRecovering
}

// fetchSnapshot replaces this node's copy of the shard with that of another node, in
// the background.
func (g *group) fetchSnapshot(from string) {
	s := g.shard
	g.fetching = true
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		s.log.Info("fetching a full copy of the shard", "from", from)
		if err := g.receiveSnapshot(from); err != nil && s.ctx.Err() == nil {
			s.log.Warn("fetching a full copy failed", "from", from, "error", err)
		}
		g.call(func() { g.fetching = false })
	}()
}

func (g *group) receiveSnapshot(from string) error {
	w, err := g.engine.NewSnapshot()
	if err != nil {
		return err
	}
	defer w.Abort()

	ctx, cancel := context.WithTimeout(g.shard.ctx, snapshotTimeout)
	defer cancel()
	var last SnapshotChunk
	err = g.shard.peers[from].FetchSnapshot(ctx, func(c SnapshotChunk) error {
		last = c
		return w.Add(c.Entries)
	})
	if err == nil && !last.IsLast {
		err = errors.New("the copy ended before its final part")
	}
	if err != nil {
		return err
	}
	g.call(func() { err = g.install(w, last.Index, last.Term) })
	return err
}

// install makes a received snapshot this node's data.
func (g *group) install(w *storageengine.SnapshotWriter, index, term uint64) error {
	if !g.raft.NeedsSnapshot(index) {
		return nil // caught up in the meantime
	}
	if err := w.Commit(index, snapshotName(index, term)); err != nil {
		return err
	}
	// If the process dies here, openLog does the rest.
	restore := g.storage.Reset
	if t, ok := g.raft.EntryTerm(index); ok && t == term {
		restore = g.storage.Compact
	}
	if !g.retry("restart the Raft log", func() error { return restore(index, term) }) {
		return g.shard.ctx.Err()
	}
	if !g.raft.Restored(index, term) {
		return fmt.Errorf("snapshot at %d was not accepted", index)
	}
	for i, wt := range g.waiters {
		if i <= index {
			wt.done <- ErrUncertain // the snapshot does not tell what became of it
			delete(g.waiters, i)
		}
	}
	g.shard.log.Info("installed a full copy of the shard", "seq", index)
	return nil
}
