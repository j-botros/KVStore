package storageengine

import (
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
)

// View is an engine's data as it was at one moment. Reading it does not block
// writes, flushes or compactions, and none of them change what it returns.
type View struct {
	lastSeq   uint64
	prunedSeq uint64
	term      string
	sources   []viewSource
}

// LastSeq returns the engine's last sequence number when the view was taken.
func (v *View) LastSeq() uint64 { return v.lastSeq }

// Term returns the engine's term when the view was taken.
func (v *View) Term() string { return v.term }

// NewView takes a view of the engine's current data. The caller must close it.
func (e *StorageEngine) NewView() (*View, error) {
	e.mu.Lock()
	// Freeze the active memtable, because only frozen ones can be read without
	// the lock.
	rotated := e.active.memtable.numKeys > 0
	if rotated {
		if err := e.rotateLocked(); err != nil {
			e.mu.Unlock()
			return nil, err
		}
	}
	v, err := e.viewLocked()
	e.mu.Unlock()

	if rotated {
		e.background(func() { _ = e.flushImmutables() })
	}
	return v, err
}

// viewLocked takes a view that includes the active memtable, so it is only valid
// while the caller holds e.mu.
func (e *StorageEngine) viewLocked() (*View, error) {
	v := &View{lastSeq: e.nextSeq - 1, term: e.Term()}
	for _, ml := range append([]*memlog{e.active}, e.immutables...) {
		v.sources = append(v.sources, &memSource{next: ml.memtable.head.next[0]})
	}

	// Open the files under the sstables lock, so a compaction cannot delete one
	// first. An open file stays readable after it is deleted.
	e.sstables.mu.RLock()
	defer e.sstables.mu.RUnlock()
	for _, lvl := range e.sstables.levels {
		for _, s := range lvl.sstList {
			f, err := os.Open(s.path())
			if err != nil {
				v.Close()
				return nil, fmt.Errorf("open SST level-%d/%d: %w", s.level, s.filenum, err)
			}
			v.sources = append(v.sources, &sstSource{f: f, lastSeq: s.lastSeq, blocks: *s.index, crcTable: e.crcTable})
		}
	}
	v.prunedSeq = e.prunedSeq.Load() // read last, so it covers the files above
	return v, nil
}

// Close releases the view's files.
func (v *View) Close() {
	for _, s := range v.sources {
		s.close()
	}
}

// Live calls yield for every key that has a value, in key order. It stops at the
// first error and returns it. A view can be read only once.
func (v *View) Live(yield func(Entry) error) error {
	return merge(v.sources, func(en Entry) error {
		if en.Tombstone {
			return nil
		}
		return yield(en)
	})
}

// Since returns the writes after seq, tombstones included, in sequence order. Of
// several writes to one key only the newest is returned, so applying all of them
// to a copy of the data at seq gives the data in this view.
//
// It returns false if the writes are not all known, because compaction dropped
// tombstones among them, or if they hold more than maxBytes. A view can be read
// only once, even then.
func (v *View) Since(seq uint64, maxBytes int) ([]Entry, bool, error) {
	if seq < v.prunedSeq {
		return nil, false, nil
	}
	var sources []viewSource
	for _, s := range v.sources {
		if f, ok := s.(*sstSource); ok && f.lastSeq <= seq {
			continue // nothing new in it
		}
		sources = append(sources, s)
	}

	var out []Entry
	size := 0
	errTooBig := errors.New("too big")
	err := merge(sources, func(en Entry) error {
		if en.Seq <= seq {
			return nil
		}
		out = append(out, en)
		if size += len(en.Key) + len(en.Value); size > maxBytes {
			return errTooBig
		}
		return nil
	})
	if err == errTooBig {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	slices.SortFunc(out, func(a, b Entry) int { return cmp.Compare(a.Seq, b.Seq) })
	return out, true, nil
}

// viewSource is a memtable or SSTable being read in key order.
type viewSource interface {
	advance() (*Entry, error) // returns nil at the end
	close()
}

type memSource struct{ next *node }

func (m *memSource) advance() (*Entry, error) {
	n := m.next
	if n == nil {
		return nil, nil
	}
	m.next = n.next[0]
	return &Entry{Seq: n.seq, Key: n.key, Value: n.value, Tombstone: n.tombstone}, nil
}

func (m *memSource) close() {}

type sstSource struct {
	f        *os.File
	lastSeq  uint64
	blocks   index             // blocks not yet started
	block    *io.SectionReader // the current one
	crcTable *crc32.Table
}

func (s *sstSource) advance() (*Entry, error) {
	for {
		if s.block != nil {
			en, err := readEntry(s.block, s.crcTable)
			if err == nil {
				return &Entry{Seq: en.seq, Key: en.key, Value: en.value, Tombstone: en.tombstone}, nil
			}
			if err != ErrEntryNotFound { // ErrEntryNotFound marks the end of the block
				return nil, fmt.Errorf("read %s: %w", s.f.Name(), err)
			}
		}
		if len(s.blocks) == 0 {
			s.close() // release the file early
			return nil, nil
		}
		b := s.blocks[0]
		s.blocks = s.blocks[1:]
		s.block = io.NewSectionReader(s.f, int64(b.offset), int64(b.length))
	}
}

func (s *sstSource) close() { _ = s.f.Close() } // closing twice is harmless

// merge reads all sources together in key order and calls yield with the newest
// entry of each key, tombstones included.
func merge(sources []viewSource, yield func(Entry) error) error {
	heads := make([]*Entry, len(sources))
	for i, s := range sources {
		var err error
		if heads[i], err = s.advance(); err != nil {
			return err
		}
	}
	for {
		var newest *Entry
		for _, h := range heads {
			if h == nil {
				continue
			}
			if newest == nil || h.Key < newest.Key || (h.Key == newest.Key && h.Seq > newest.Seq) {
				newest = h
			}
		}
		if newest == nil {
			return nil
		}
		for i, h := range heads {
			if h != nil && h.Key == newest.Key {
				var err error
				if heads[i], err = sources[i].advance(); err != nil {
					return err
				}
			}
		}
		if err := yield(*newest); err != nil {
			return err
		}
	}
}
