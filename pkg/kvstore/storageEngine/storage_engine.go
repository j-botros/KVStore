package storageengine

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// StorageEngine represents the main database engine handling all key-value operations.
// It is the primary structure used to coordinate writes to the WAL and memtable, reads from memtables and SSTables, and background compactions.
type StorageEngine struct {
	dir         string // holds this engine's wal/ and sstables/
	memCapacity uint64
	sstCapacity uint64 // fixed max data bytes per output SST
	crcTable    *crc32.Table

	nextFileNumber uint64
	nextSeq        uint64

	active     *memlog
	immutables []*memlog
	sstables   *sstables

	mu         sync.RWMutex // guards active, immutables, nextSeq, nextFileNumber
	flushMu    sync.Mutex   // serializes flushes, so SSTables reach L0 oldest first
	compacting atomic.Bool  // serializes Compact; allows concurrent Flush calls

	compactQueued atomic.Bool // a goroutine is waiting to check the levels again

	manifestMu sync.Mutex    // serializes manifest updates
	flushedSeq atomic.Uint64 // highest seq written to an SSTable

	compactionRuns atomic.Uint64
	flushRuns      atomic.Uint64
	keysTotal      atomic.Int64 // live keys
	dataBytes      atomic.Int64 // total size of live keys and values
}

// newStorageEngine creates a fresh storage engine with empty data directories.
//
// Parameters:
//   - dir (string): The directory holding this engine's files.
//   - memCapacity (uint64): Maximum size of the memtable before flushing.
//   - sstCapacity (uint64): Maximum size of each SSTable.
//   - l0Capacity (uint64): Maximum capacity of Level 0 SSTables.
//   - growthFactor (int): The capacity multiplier for subsequent SSTable levels.
//
// Returns:
//   - *StorageEngine: A pointer to the newly initialized storage engine.
//
// Errors:
//   - None
func newStorageEngine(dir string, memCapacity uint64, sstCapacity uint64, l0Capacity uint64, growthFactor int) *StorageEngine {
	// Ensure data directories exist for a completely fresh start
	os.MkdirAll(filepath.Join(dir, "wal"), 0755)
	os.MkdirAll(filepath.Join(dir, "sstables"), 0755)

	crcTable := crc32.MakeTable(crc32.Castagnoli)

	nextFileNumber := uint64(0)
	ml := newMemlog(dir, nextFileNumber, crcTable)
	nextFileNumber++

	return &StorageEngine{
		dir:         dir,
		memCapacity: memCapacity,
		sstCapacity: sstCapacity,
		crcTable:    crcTable,

		nextFileNumber: nextFileNumber,
		nextSeq:        1, // 0 means "nothing written yet"

		active:     ml,
		immutables: make([]*memlog, 0),
		sstables:   newSstables(dir, l0Capacity, growthFactor, crcTable),

		// mu and compacting are ready to use with their zero values (unlocked and false)
	}
}

// OpenStorageEngine is the primary entry point for server startup. If the data
// directory already exists on disk it calls rebuildEngine to recover prior
// state; otherwise it calls newStorageEngine for a clean start. The caller
// should always use this instead of newStorageEngine directly.
//
// Parameters:
//   - dir (string): The directory holding this engine's files.
//   - memCapacity (uint64): Maximum size of the memtable.
//   - sstCapacity (uint64): Maximum size of each SSTable.
//   - l0Capacity (uint64): Maximum capacity of Level 0.
//   - growthFactor (int): Level capacity multiplier.
//
// Returns:
//   - *StorageEngine: A pointer to the opened storage engine.
//   - error: An error if opening or recovering the engine fails.
//
// Errors:
//   - Throws errors if stating the data directory fails or if rebuilding the engine encounters an error.
func OpenStorageEngine(dir string, memCapacity uint64, sstCapacity uint64, l0Capacity uint64, growthFactor int) (*StorageEngine, error) {
	_, err := os.Stat(dir)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("OpenStorageEngine: stat data dir: %w", err)
	}

	fresh := os.IsNotExist(err)
	for _, sub := range []string{"wal", "sstables"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0755); err != nil {
			return nil, fmt.Errorf("OpenStorageEngine: create data dir: %w", err)
		}
	}

	if fresh {
		// First run — no prior state.
		return newStorageEngine(dir, memCapacity, sstCapacity, l0Capacity, growthFactor), nil
	}

	// Existing data directory found — attempt recovery.
	e, err := rebuildEngine(dir, memCapacity, sstCapacity, l0Capacity, growthFactor)
	if err != nil {
		return nil, err
	}

	// Finish flushes that were pending when the process stopped.
	if len(e.immutables) > 0 {
		go func() { _ = e.flushImmutables() }()
	}
	return e, nil
}

// rebuildEngine recovers the state of the storage engine from existing SSTables and WAL files.
//
// Parameters:
//   - dir (string): The directory holding this engine's files.
//   - memCapacity (uint64): Maximum size of the memtable.
//   - sstCapacity (uint64): Maximum size of each SSTable.
//   - l0Capacity (uint64): Maximum capacity of Level 0.
//   - growthFactor (int): Level capacity multiplier.
//
// Returns:
//   - *StorageEngine: A pointer to the rebuilt storage engine.
//   - error: An error if reconstruction fails at any step.
//
// Errors:
//   - Throws errors if reading the WAL directory fails, rebuilding SSTables fails, or replaying WALs fails.
func rebuildEngine(dir string, memCapacity uint64, sstCapacity uint64, l0Capacity uint64, growthFactor int) (*StorageEngine, error) {
	crcTable := crc32.MakeTable(crc32.Castagnoli)

	// Step 1: Recover SSTable state.
	ssts, maxSstSeq, maxSstFilenum, err := rebuildSstables(dir, l0Capacity, growthFactor, crcTable)
	if err != nil {
		return nil, fmt.Errorf("rebuildEngine: rebuildSstables: %w", err)
	}

	// Step 2: Scan WAL directory for *.log files.
	walDir := filepath.Join(dir, "wal")
	des, err := os.ReadDir(walDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("rebuildEngine: reading %s: %w", walDir, err)
	}

	var logNums []uint64
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".log") {
			continue
		}
		logNum, err := strconv.ParseUint(strings.TrimSuffix(de.Name(), ".log"), 10, 64)
		if err != nil {
			continue // skip files that don't match <N>.log
		}
		logNums = append(logNums, logNum)
	}

	// Sort from oldest to newest so immutables end up in the right order.
	sort.Slice(logNums, func(i, j int) bool { return logNums[i] < logNums[j] })

	// Step 3: Replay each WAL file.
	var memlogs []*memlog
	for _, logNum := range logNums {
		ml, err := replayWal(dir, logNum, maxSstSeq, crcTable)
		if err != nil {
			return nil, fmt.Errorf("rebuildEngine: replayWal(%d): %w", logNum, err)
		}
		if ml.memtable.numKeys == 0 && logNum != logNums[len(logNums)-1] {
			// Already flushed; the crash came just before the WAL was deleted.
			_ = os.Remove(ml.wal.path())
			continue
		}
		memlogs = append(memlogs, ml)
	}

	// Step 4: Assign active and immutables.
	//
	// If no WAL files exist (e.g. first run after SST-only state), create a
	// fresh active memlog whose logNumber is one past the highest seen filenum.
	var active *memlog
	var immutables []*memlog
	maxWalLogNum := uint64(0)
	maxWalSeq := uint64(0)

	if len(memlogs) == 0 {
		// No WALs on disk; start a brand-new active memlog.
		newLogNum := maxSstFilenum + 1
		active = newMemlog(dir, newLogNum, crcTable)
		maxWalLogNum = newLogNum
	} else {
		// All but the last WAL are immutable; the last (newest) is active.
		immutables = memlogs[:len(memlogs)-1]
		active = memlogs[len(memlogs)-1]
		maxWalLogNum = logNums[len(logNums)-1]
		for _, ml := range memlogs {
			if ml.wal.lastSeq > maxWalSeq {
				maxWalSeq = ml.wal.lastSeq
			}
		}
	}

	// Step 5: Derive counters.
	//
	// nextSeq must be strictly greater than every seq seen on disk.
	// nextFileNumber must be strictly greater than every filenum seen on disk.
	nextSeq := max(maxSstSeq, maxWalSeq) + 1
	nextFileNumber := max(maxSstFilenum, maxWalLogNum) + 1

	if immutables == nil {
		immutables = make([]*memlog, 0)
	}

	e := &StorageEngine{
		dir:         dir,
		memCapacity: memCapacity,
		sstCapacity: sstCapacity,
		crcTable:    crcTable,

		nextFileNumber: nextFileNumber,
		nextSeq:        nextSeq,

		active:     active,
		immutables: immutables,
		sstables:   ssts,

		// mu and compacting are ready to use with their zero values
	}
	e.flushedSeq.Store(maxSstSeq)

	// The counts are not stored, so take them from the data.
	err = e.Scan(func(key string, value []byte) error {
		e.keysTotal.Add(1)
		e.dataBytes.Add(int64(len(key) + len(value)))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("rebuildEngine: count keys: %w", err)
	}
	return e, nil
}

// memlog represents a paired in-memory store (memtable) and its corresponding Write-Ahead Log (WAL).
// It is used in the storage engine to manage the active mutable data and immutable data before it is flushed to disk.
type memlog struct {
	memtable *memtable
	wal      *wal
}

// newMemlog creates a pair containing a new memtable and its associated WAL.
//
// Parameters:
//   - dir (string): The engine data directory.
//   - logNumber (uint64): The log number assigned to the WAL file.
//   - crcTable (*crc32.Table): The CRC table used for WAL checksums.
//
// Returns:
//   - *memlog: A pointer to the newly created memlog struct.
//
// Errors:
//   - None
func newMemlog(dir string, logNumber uint64, crcTable *crc32.Table) *memlog {
	return &memlog{
		memtable: newMemtable(),
		wal:      newWal(dir, logNumber, crcTable),
	}
}

/* ====================================================================================
	STORAGE (CRUD) METHODS
==================================================================================== */

// Get retrieves the value associated with a key from the storage engine.
//
// Parameters:
//   - key (string): The key to fetch.
//
// Returns:
//   - value ([]byte): The value associated with the key if found.
//   - err (error): An error if the key does not exist or a read failure occurs.
//
// Errors:
//   - ErrKeyNotFound: Thrown if the key is not in the active memtable, immutables, or SSTables.
//   - Throws other errors from underlying I/O reads.
func (e *StorageEngine) Get(key string) (value []byte, err error) {
	// Concurrent Reads allowed; No Writes during Reads
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.getLocked(key)
}

// getLocked is Get for callers that hold e.mu.
func (e *StorageEngine) getLocked(key string) (value []byte, err error) {
	// Search the memtables from newest to oldest. The first entry found decides,
	// even if it is a tombstone.
	n := e.active.memtable.find(key)
	for i := len(e.immutables) - 1; n == nil && i >= 0; i-- {
		n = e.immutables[i].memtable.find(key)
	}
	if n != nil {
		if n.tombstone {
			return nil, ErrKeyNotFound
		}
		return n.value, nil
	}

	// Search SSTables for key-value
	value, err = e.sstables.get(key)
	return value, err
}

// Put inserts or updates a key-value pair in the storage engine.
//
// Parameters:
//   - key (string): The key to insert.
//   - value ([]byte): The data to associate with the key.
//
// Returns:
//   - error: An error if the write operation fails.
//
// Errors:
//   - Throws errors if writing to the WAL fails.
func (e *StorageEngine) Put(key string, value []byte) error {
	// No concurrent Writes allowed; No Reads during Writes
	e.mu.Lock()
	defer e.mu.Unlock()

	old, err := e.getLocked(key)
	isNew := errors.Is(err, ErrKeyNotFound) // an unreadable old value can still be replaced

	seq := e.nextSeq
	// Update WAL
	err = e.active.wal.writeLog(key, value, false, seq)
	if err != nil {
		return err
	}
	e.nextSeq++

	// Push to Memtable
	e.active.memtable.insert(key, value, seq)
	if isNew {
		e.keysTotal.Add(1)
		e.dataBytes.Add(int64(len(key) + len(value)))
	} else {
		e.dataBytes.Add(int64(len(value) - len(old)))
	}

	// Flush if Memtable is full
	if e.active.memtable.sizeBytes >= e.memCapacity {
		e.rotateLocked()
		go func() { _ = e.flushImmutables() }()
	}

	return nil
}

// Delete removes a key from the storage engine by inserting a tombstone marker.
//
// Parameters:
//   - key (string): The key to delete.
//
// Returns:
//   - error: An error if the deletion operation fails.
//
// Errors:
//   - ErrKeyNotFound: Thrown if the key does not exist. Nothing is written.
//   - Throws errors if writing the tombstone to the WAL fails.
func (e *StorageEngine) Delete(key string) error {
	// No concurrent Writes allowed; No Reads during Writes
	e.mu.Lock()
	defer e.mu.Unlock()

	old, err := e.getLocked(key)
	if err != nil {
		return err
	}

	seq := e.nextSeq
	// Update WAL
	err = e.active.wal.writeLog(key, []byte{}, true, seq)
	if err != nil {
		return err
	}
	e.nextSeq++

	// Delete from Memtable
	e.active.memtable.delete(key, seq)
	e.keysTotal.Add(-1)
	e.dataBytes.Add(-int64(len(key) + len(old)))

	// Flush if Memtable is full
	if e.active.memtable.sizeBytes >= e.memCapacity {
		e.rotateLocked()
		go func() { _ = e.flushImmutables() }()
	}

	return nil
}

/* ====================================================================================
	SCAN METHOD
==================================================================================== */

// Scan iterates every live key-value pair in sorted key order.
// yield is called once per live entry. If yield returns a non-nil error,
// Scan stops immediately and returns that error.
//
// Scan acquires a read lock for its entire duration, which blocks concurrent
// writes and flushes. See the storage engine README for the tradeoffs.
//
// Parameters:
//   - yield (func(key string, value []byte) error): Callback invoked once per live entry.
//
// Returns:
//   - error: The first error returned by yield, or nil if the scan completed.
//
// Errors:
//   - Propagates any error returned by yield.
//   - Propagates I/O errors from reading SSTable files.
func (e *StorageEngine) Scan(yield func(key string, value []byte) error) error {
	// Hold a single read lock for the full snapshot to prevent flushes from
	// rotating memtables mid-scan.
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Collect 1 iterator head per memtable

	type memIter struct{ curr *node }

	allMems := make([]memIter, 0, 1+len(e.immutables))
	if e.active.memtable.head.next[0] != nil {
		allMems = append(allMems, memIter{e.active.memtable.head.next[0]})
	}
	for _, imm := range e.immutables {
		if imm.memtable.head.next[0] != nil {
			allMems = append(allMems, memIter{imm.memtable.head.next[0]})
		}
	}

	// Collect 1 iterator head per SST across all levels
	// Each sstIter keeps a file open and advances block-by-block via readEntry

	type sstIter struct {
		s    *sst
		f    *os.File
		rdr  *io.SectionReader
		blkI int    // index into *s.index for the current block
		head *entry // nil = exhausted
	}

	closeIter := func(it *sstIter) {
		if it != nil && it.f != nil {
			it.f.Close()
			it.f = nil
		}
	}

	openSstIter := func(s *sst) (*sstIter, error) {
		f, err := os.Open(s.path())
		if err != nil {
			return nil, err
		}
		iter := &sstIter{s: s, f: f, blkI: 0}
		if len(*s.index) == 0 {
			f.Close()
			return nil, nil // empty SST; skip it
		}
		blk := (*s.index)[0]
		iter.rdr = io.NewSectionReader(f, int64(blk.offset), int64(blk.length))
		e, err := readEntry(iter.rdr, e.crcTable)
		if err == ErrEntryNotFound {
			f.Close()
			return nil, nil // empty SST; skip it
		} else if err != nil {
			f.Close()
			return nil, err
		} else {
			iter.head = e
		}
		return iter, nil
	}

	// advanceSst reads the next entry from an sstIter, advancing blocks as needed.
	// When an SST is exhausted, it closes the underlying file immediately.
	advanceSst := func(it *sstIter) error {
		e2, err := readEntry(it.rdr, e.crcTable)
		if err == nil {
			it.head = e2
			return nil
		}
		if err != ErrEntryNotFound {
			closeIter(it)
			return err
		}
		// Current block exhausted; move to the next block.
		for {
			it.blkI++
			if it.blkI >= len(*it.s.index) {
				it.head = nil // SST fully exhausted
				closeIter(it) // release file descriptor immediately
				return nil
			}
			blk := (*it.s.index)[it.blkI]
			it.rdr = io.NewSectionReader(it.f, int64(blk.offset), int64(blk.length))
			e2, err = readEntry(it.rdr, e.crcTable)
			if err == nil {
				it.head = e2
				return nil
			} else if err == ErrEntryNotFound {
				continue // empty block; try next
			}
			closeIter(it)
			return err
		}
	}

	// Open the files under the sstables read lock, so a compaction cannot delete
	// one first. Once open, a file stays readable even after it is deleted.
	e.sstables.mu.RLock()
	defer e.sstables.mu.RUnlock()
	var sstPtrs []*sst
	for _, lvl := range e.sstables.levels {
		for _, s := range lvl.sstList {
			sstPtrs = append(sstPtrs, s)
		}
	}

	allSsts := make([]*sstIter, 0, len(sstPtrs))
	for _, s := range sstPtrs {
		it, err := openSstIter(s)
		if err != nil {
			// Close any already-opened iters before returning.
			for _, open := range allSsts {
				closeIter(open)
			}
			return fmt.Errorf("Scan: open SST level-%d/%d: %w", s.level, s.filenum, err)
		}
		if it != nil {
			allSsts = append(allSsts, it)
		}
	}

	// Ensure all SST files are closed when Scan returns (e.g. on early abort or error).
	defer func() {
		for _, it := range allSsts {
			closeIter(it)
		}
	}()

	// k-way merge — pick the smallest key across all sources at each
	// step, resolve duplicate keys by highest seq, skip tombstones.

	for {
		// Find the minimum key among all non-exhausted sources.
		minKey := ""
		found := false
		for _, mi := range allMems {
			if mi.curr == nil {
				continue
			}
			if !found || mi.curr.key < minKey {
				minKey = mi.curr.key
				found = true
			}
		}
		for _, it := range allSsts {
			if it.head == nil {
				continue
			}
			if !found || it.head.key < minKey {
				minKey = it.head.key
				found = true
			}
		}
		if !found {
			break // all sources exhausted
		}

		// Among all sources at minKey, pick the one with the highest seq.
		winnerSeq := uint64(0)
		winnerTombstone := false
		var winnerValue []byte

		for i := range allMems {
			if allMems[i].curr == nil || allMems[i].curr.key != minKey {
				continue
			}
			if allMems[i].curr.seq >= winnerSeq {
				winnerSeq = allMems[i].curr.seq
				winnerTombstone = allMems[i].curr.tombstone
				winnerValue = allMems[i].curr.value
			}
		}
		for _, it := range allSsts {
			if it.head == nil || it.head.key != minKey {
				continue
			}
			if it.head.seq >= winnerSeq {
				winnerSeq = it.head.seq
				winnerTombstone = it.head.tombstone
				winnerValue = it.head.value
			}
		}

		// Advance every source that was at minKey (discard stale duplicates).
		for i := range allMems {
			if allMems[i].curr != nil && allMems[i].curr.key == minKey {
				allMems[i].curr = allMems[i].curr.next[0]
			}
		}
		for _, it := range allSsts {
			if it.head != nil && it.head.key == minKey {
				if err := advanceSst(it); err != nil {
					return fmt.Errorf("Scan: advance SST: %w", err)
				}
			}
		}

		// Skip tombstones — the key was deleted.
		if winnerTombstone {
			continue
		}

		if err := yield(minKey, winnerValue); err != nil {
			return err
		}
	}

	return nil
}

/* ====================================================================================
	BACKGROUND METHODS
==================================================================================== */

// rotateLocked freezes the active memlog and starts a new one. Callers hold e.mu.
func (e *StorageEngine) rotateLocked() {
	e.immutables = append(e.immutables, e.active)
	e.active = newMemlog(e.dir, e.nextFileNumber, e.crcTable)
	e.nextFileNumber++
}

// flush writes all in-memory data to SSTables. An empty memtable is a no-op.
//
// Parameters:
//   - None
//
// Returns:
//   - error: An error if flushing the SSTable to disk fails.
//
// Errors:
//   - Throws errors if the SSTable file write fails during flush.
func (e *StorageEngine) flush() error {
	e.mu.Lock()
	if e.active.memtable.numKeys > 0 {
		e.rotateLocked()
	}
	e.mu.Unlock()
	return e.flushImmutables()
}

// flushImmutables writes every frozen memtable to L0, oldest first. If one fails
// it stays in memory and in its WAL, and the next flush tries it again.
func (e *StorageEngine) flushImmutables() error {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()
	for {
		e.mu.Lock()
		if len(e.immutables) == 0 {
			e.mu.Unlock()
			return nil
		}
		ml := e.immutables[0]
		fileNum := e.nextFileNumber
		e.nextFileNumber++
		e.mu.Unlock()

		if err := e.flushMemlog(fileNum, ml); err != nil {
			log.Printf("flush error: failed to write SSTable for filenum %d: %v", fileNum, err)
			return err
		}
	}
}

// flushMemlog writes the oldest frozen memlog to an SSTable and drops its WAL.
// Callers hold flushMu.
func (e *StorageEngine) flushMemlog(fileNum uint64, ml *memlog) error {
	// Step 1: Serialize the frozen memtable to disk (no lock held)
	if ml.memtable.numKeys > 0 {
		if err := e.sstables.flush(fileNum, ml.memtable); err != nil {
			return err
		}
	}

	// Step 2: Record the SSTable. Until this succeeds the WAL must stay.
	e.flushedSeq.Store(max(e.flushedSeq.Load(), ml.wal.lastSeq))
	if err := e.saveManifest(); err != nil {
		return err
	}

	// Step 3: Drop the memlog now that the SSTable serves its data
	e.mu.Lock()
	e.immutables = slices.Delete(e.immutables, 0, 1)
	e.mu.Unlock()

	// Step 4: Delete the WAL file (no lock needed; nothing appends to it anymore)
	_ = os.Remove(ml.wal.path())

	e.flushRuns.Add(1)

	// Step 5: Compact in the background if a level is now over capacity
	go e.compactLevels()

	return nil
}

// compactLevels compacts until no level is over capacity.
func (e *StorageEngine) compactLevels() {
	for {
		src := e.nextCompaction()
		if src == nil {
			return
		}
		ran, err := e.tryCompact(src)
		if err != nil {
			log.Printf("compaction error: level %d, filenum %d: %v", src.level, src.filenum, err)
			return // retried after the next flush
		}
		if !ran {
			e.compactLater()
			return
		}
	}
}

// nextCompaction picks an SSTable from the first level over capacity, or returns
// nil if none is. In level 0 that is the oldest one.
func (e *StorageEngine) nextCompaction() *sst {
	e.sstables.mu.RLock()
	defer e.sstables.mu.RUnlock()
	for _, l := range e.sstables.levels {
		if l.sizeBytes >= l.capacityBytes && len(l.sstList) > 0 {
			return l.sstList[0]
		}
	}
	return nil
}

// compactLater checks the levels again once the running compaction ends. One
// waiter is enough, however many triggers arrive meanwhile.
func (e *StorageEngine) compactLater() {
	if !e.compactQueued.CompareAndSwap(false, true) {
		return
	}
	go func() {
		for e.compacting.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		e.compactQueued.Store(false)
		e.compactLevels()
	}()
}

// compact merges an SSTable with overlapping SSTables from the next level to reclaim space and order data.
// If another compaction is running it returns at once, and the levels are checked again afterwards.
//
// Parameters:
//   - srcSst (*sst): The SSTable to compact into the next level.
//
// Returns:
//   - error: An error if the compaction fails.
//
// Errors:
//   - ErrLvlNotFound: Thrown if the source SSTable's level doesn't exist.
//   - Throws errors for I/O issues during file opening, reading, or writing.
func (e *StorageEngine) compact(srcSst *sst) error {
	ran, err := e.tryCompact(srcSst)
	if !ran {
		e.compactLater()
	}
	return err
}

// tryCompact runs one compaction, or reports ran=false if another is in progress.
func (e *StorageEngine) tryCompact(srcSst *sst) (ran bool, err error) {
	if !e.compacting.CompareAndSwap(false, true) {
		return false, nil
	}
	defer e.compacting.Store(false)
	return true, e.mergeDown(srcSst)
}

// mergeDown does the work of compact. Only one may run at a time.
func (e *StorageEngine) mergeDown(srcSst *sst) error {
	// Step 1: Snapshot metadata under a brief exclusive lock
	e.sstables.mu.Lock()
	lvlIdx := srcSst.level
	if lvlIdx >= len(e.sstables.levels) {
		e.sstables.mu.Unlock()
		return ErrLvlNotFound
	}
	if !slices.Contains(e.sstables.levels[lvlIdx].sstList, srcSst) {
		e.sstables.mu.Unlock()
		return nil // an earlier compaction already merged it
	}
	if lvlIdx+1 >= len(e.sstables.levels) {
		curCapacity := e.sstables.levels[lvlIdx].capacityBytes
		nextCapacity := curCapacity * uint64(e.sstables.growthFactor)
		e.sstables.levels = append(e.sstables.levels, newLevel(nextCapacity))
	}
	nextLvl := e.sstables.levels[lvlIdx+1]
	isLastLevel := lvlIdx+1 == len(e.sstables.levels)-1
	overlapping := make([]*sst, 0)
	for _, s := range nextLvl.sstList {
		if s.startKey <= srcSst.endKey && s.endKey >= srcSst.startKey {
			overlapping = append(overlapping, s)
		}
	}
	e.sstables.mu.Unlock()

	// Step 2: Merge-read phase — heavy I/O, no sstables lock held
	src, err := newCompactionSrc(srcSst, overlapping, e.crcTable)
	if err != nil {
		return err
	}
	defer func() {
		if src != nil {
			src.close()
		}
	}()

	newSsts := make([]*sst, 0)
	for {
		// Brief exclusive lock to claim a file number, then release immediately
		e.mu.Lock()
		fileNum := e.nextFileNumber
		e.nextFileNumber++
		e.mu.Unlock()

		out := newSst(e.dir, fileNum, lvlIdx+1, e.crcTable, e.sstCapacity)

		err := out.compact(src, isLastLevel)
		if err == ErrCompactionDone {
			if out.index != nil { // nil when no entries were left to write
				newSsts = append(newSsts, out)
			}
			break
		} else if err == ErrCompactionFull {
			newSsts = append(newSsts, out)
			continue
		} else {
			for _, s := range newSsts {
				os.Remove(s.path())
			}
			return err
		}
	}

	// Step 3: Atomically swap old SSTs out and new SSTs in under a brief exclusive lock
	e.sstables.mu.Lock()

	for _, out := range newSsts {
		nextLvl.insertSorted(out)
		nextLvl.sizeBytes += out.sizeBytes
	}

	curLvl := e.sstables.levels[lvlIdx]
	for i, s := range curLvl.sstList {
		if s == srcSst {
			curLvl.sstList = append(curLvl.sstList[:i], curLvl.sstList[i+1:]...)
			curLvl.sizeBytes -= srcSst.sizeBytes
			break
		}
	}
	for _, s := range overlapping {
		for i, ns := range nextLvl.sstList {
			if ns == s {
				nextLvl.sstList = append(nextLvl.sstList[:i], nextLvl.sstList[i+1:]...)
				nextLvl.sizeBytes -= s.sizeBytes
				break
			}
		}
	}

	e.sstables.mu.Unlock()

	// Release read locks and files before taking write locks for deletion
	src.close()
	src = nil

	// Step 4: Record the new set of files. If that fails, keep the old files: the
	// manifest on disk still lists them and not the new ones.
	if err := e.saveManifest(); err != nil {
		return err
	}

	// Step 5: Delete old SST files under per-SST exclusive lock
	allOld := append([]*sst{srcSst}, overlapping...)
	for _, s := range allOld {
		s.mu.Lock()
		os.Remove(s.path())
		s.mu.Unlock()
	}

	e.compactionRuns.Add(1)

	return nil
}

// StorageEngineStats is a point-in-time snapshot of storage engine metrics.
type StorageEngineStats struct {
	MemtableSizeBytes     uint64
	WalSizeBytes          uint64
	SstableDiskUsageBytes uint64
	KeysTotal             int64
	DataBytes             int64 // total size of live keys and values
	CompactionRunsTotal   uint64
	FlushRunsTotal        uint64
}

// Stats returns a snapshot of the current storage engine state.
// It acquires a short read lock to copy the relevant fields.
func (e *StorageEngine) Stats() StorageEngineStats {
	e.mu.RLock()
	memSize := e.active.memtable.sizeBytes
	for _, imm := range e.immutables {
		memSize += imm.memtable.sizeBytes
	}
	e.mu.RUnlock()

	// WAL size: sum sizes of all *.log files in wal/
	walSize := dirSizeBytes(filepath.Join(e.dir, "wal"))

	// SSTable disk usage: sum sizes of all *.sst files
	sstSize := dirSizeBytes(filepath.Join(e.dir, "sstables"))

	return StorageEngineStats{
		MemtableSizeBytes:     memSize,
		WalSizeBytes:          walSize,
		SstableDiskUsageBytes: sstSize,
		KeysTotal:             e.keysTotal.Load(),
		DataBytes:             e.dataBytes.Load(),
		CompactionRunsTotal:   e.compactionRuns.Load(),
		FlushRunsTotal:        e.flushRuns.Load(),
	}
}

func dirSizeBytes(root string) uint64 {
	var size uint64
	entries, err := os.ReadDir(root)
	if err != nil {
		return 0
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			info, err := entry.Info()
			if err == nil {
				size += uint64(info.Size())
			}
		} else {
			size += dirSizeBytes(filepath.Join(root, entry.Name()))
		}
	}
	return size
}
