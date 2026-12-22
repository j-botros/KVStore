package storageengine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// openTest opens an engine in dir with large limits, so nothing runs in the
// background unless a test asks for it.
func openTest(t *testing.T, dir string) *StorageEngine {
	t.Helper()
	e, err := OpenStorageEngine(dir, defaultSstCapacity, defaultSstCapacity, 1<<40, 10)
	if err != nil {
		t.Fatalf("OpenStorageEngine: %v", err)
	}
	t.Cleanup(e.Close)
	return e
}

func mustPut(t *testing.T, e *StorageEngine, key, value string) {
	t.Helper()
	if err := e.Put(key, []byte(value)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func assertValue(t *testing.T, e *StorageEngine, key, want string) {
	t.Helper()
	if v, err := e.Get(key); err != nil || string(v) != want {
		t.Errorf("Get(%q) = (%q, %v), want %q", key, v, err, want)
	}
}

func assertAbsent(t *testing.T, e *StorageEngine, key string) {
	t.Helper()
	if v, err := e.Get(key); !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("Get(%q) = (%q, %v), want ErrKeyNotFound", key, v, err)
	}
}

func appendTo(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
}

/* ====================================================================================
	WAL
==================================================================================== */

func TestWal_FirstWriteSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	mustPut(t, openTest(t, dir), "first", "v")
	assertValue(t, openTest(t, dir), "first", "v")
}

// A bad record must not swallow writes made after the restart that found it.
func TestWal_WritesAfterTornTailSurviveNextRestart(t *testing.T) {
	tails := map[string][]byte{
		"partial record": {0xDE, 0xAD, 0xBE, 0xEF, 0},
		"huge length":    bytes.Repeat([]byte{0xFF}, 64),
		"bad checksum":   append([]byte{9, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 'k', 1, 0, 0, 0, 'v'}, 1, 2, 3, 4),
	}
	for name, tail := range tails {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			e := openTest(t, dir)
			mustPut(t, e, "before", "1")
			walFile := e.active.wal.path()
			appendTo(t, walFile, tail)

			mustPut(t, openTest(t, dir), "after", "2")

			e = openTest(t, dir)
			assertValue(t, e, "before", "1")
			assertValue(t, e, "after", "2")
			if got, err := os.ReadFile(walFile + tornSuffix); err != nil || !bytes.Equal(got, tail) {
				t.Errorf("discarded bytes saved = (%x, %v), want %x", got, err, tail)
			}
			if _, err := os.Stat(filepath.Dir(walFile)); err != nil {
				t.Error(err)
			}
		})
	}
}

/* ====================================================================================
	FLUSH
==================================================================================== */

// Memtables frozen before a crash are flushed after the restart, oldest first.
func TestFlush_ResumesAfterRestart(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	for _, v := range []string{"v1", "v2", "v3"} { // two frozen memtables and the active one
		mustPut(t, e, "k", v)
		mustPut(t, e, "only-"+v, v)
		e.mu.Lock()
		if v != "v3" {
			if err := e.rotateLocked(); err != nil {
				t.Fatal(err)
			}
		}
		e.mu.Unlock()
	}

	e = openTest(t, dir)
	waitQuiet(t, e, 30*time.Second)
	if got := len(e.sstables.levels[0].sstList); got != 2 {
		t.Errorf("L0 has %d SSTs after restart, want the 2 frozen memtables", got)
	}
	logs, _ := filepath.Glob(filepath.Join(dir, "wal", "*.log"))
	if len(logs) != 1 {
		t.Errorf("WALs left = %v, want only the active one", logs)
	}
	assertValue(t, e, "k", "v3")
	for _, v := range []string{"v1", "v2", "v3"} {
		assertValue(t, e, "only-"+v, v)
	}
}

// A failed flush keeps the data readable and is retried by the next flush.
func TestFlush_FailureIsRetried(t *testing.T) {
	e := openTest(t, t.TempDir())
	mustPut(t, e, "k", "v")
	blocker := sstLevelDir(e.dir, 0)
	if err := os.WriteFile(blocker, nil, 0644); err != nil { // level-0 cannot be created
		t.Fatal(err)
	}
	if err := e.flush(); err == nil {
		t.Fatal("flush succeeded with a blocked level directory")
	}
	assertValue(t, e, "k", "v")

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := e.flush(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(e.immutables) != 0 || len(e.sstables.levels[0].sstList) != 1 {
		t.Errorf("after retry: %d frozen memtables, %d SSTs; want 0 and 1", len(e.immutables), len(e.sstables.levels[0].sstList))
	}
	assertValue(t, e, "k", "v")
}

/* ====================================================================================
	COMPACTION
==================================================================================== */

// Merging into several overlapping SSTables must keep every entry of each.
func TestCompaction_KeepsEveryEntryOfEveryOverlappingSst(t *testing.T) {
	e := newTestEngineWithCapacity(t, 100) // a few entries per output SST
	want := map[string]string{}
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("k%02d", i)
		want[k] = "old"
		mustPut(t, e, k, "old")
	}
	toL1(t, e)
	if n := len(e.sstables.levels[1].sstList); n < 3 {
		t.Fatalf("setup: L1 has %d SSTs, want at least 3", n)
	}
	for _, k := range []string{"k00", "k19"} { // overlaps all of L1
		want[k] = "new"
		mustPut(t, e, k, "new")
	}
	toL1(t, e)
	for k, v := range want {
		assertValue(t, e, k, v)
	}
}

// When every entry is a pruned tombstone there is nothing to write, and the
// merge must not leave an empty SSTable behind (it crashed the next compaction).
func TestCompaction_AllTombstonesLeavesNoFile(t *testing.T) {
	e := newTestEngine(t)
	mustPut(t, e, "a", "1")
	toL1(t, e)
	if err := e.Delete("a"); err != nil {
		t.Fatal(err)
	}
	toL1(t, e)
	if n := len(e.sstables.levels[1].sstList); n != 0 {
		t.Errorf("L1 has %d SSTs, want 0", n)
	}
	files, _ := filepath.Glob(filepath.Join(e.dir, "sstables", "*", "*"))
	if len(files) != 0 {
		t.Errorf("files left: %v, want none", files)
	}
	assertAbsent(t, e, "a")
}

// A corrupt input must fail the compaction, not be treated as its end: the old
// files are deleted afterwards, which would lose everything past the bad entry.
func TestCompaction_CorruptInputFailsAndKeepsInputs(t *testing.T) {
	for _, level := range []int{0, 1} {
		t.Run(fmt.Sprintf("level %d", level), func(t *testing.T) {
			e := newTestEngine(t)
			for _, k := range []string{"a", "b", "c"} {
				mustPut(t, e, k, "old")
			}
			toL1(t, e)
			for _, k := range []string{"a", "b", "c"} {
				mustPut(t, e, k, "new")
			}
			if err := e.flush(); err != nil {
				t.Fatal(err)
			}
			src := e.sstables.levels[0].sstList[0]
			bad := e.sstables.levels[level].sstList[0]
			f, err := os.OpenFile(bad.path(), os.O_RDWR, 0644)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			entryLen := int64(entrySizeBytes("a", []byte("old")))
			if _, err := f.WriteAt([]byte{0xFF}, entryLen+18); err != nil { // value of the second entry
				t.Fatal(err)
			}

			if err := e.compact(src); !errors.Is(err, ErrBadData) {
				t.Fatalf("compact err = %v, want ErrBadData", err)
			}
			if len(e.sstables.levels[0].sstList) != 1 || len(e.sstables.levels[1].sstList) != 1 {
				t.Error("a failed compaction changed the levels")
			}
			files, _ := filepath.Glob(filepath.Join(e.dir, "sstables", "*", "*.sst"))
			if len(files) != 2 {
				t.Errorf("files = %v, want the 2 inputs", files)
			}
		})
	}
}

/* ====================================================================================
	CRASH SAFETY
==================================================================================== */

// snapshotDir copies an engine directory, as if the process died at this moment.
func snapshotDir(t *testing.T, dir string) string {
	t.Helper()
	dst := t.TempDir()
	if err := os.CopyFS(dst, os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	return dst
}

// A crash during a flush leaves a partial temp file, or a complete SSTable the
// manifest does not list. Both are deleted, the data comes back from the WAL, and
// the flush can run again.
func TestCrash_DuringFlush(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	mustPut(t, e, "a", "flushed")
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "a", "wal")
	if _, err := newSstFromMemtable(dir, 98, e.active.memtable, e.crcTable); err != nil { // written, not recorded
		t.Fatal(err)
	}
	tmp := filepath.Join(sstLevelDir(dir, 0), "99.sst"+tmpSuffix)
	if err := os.WriteFile(tmp, []byte("partial"), 0644); err != nil {
		t.Fatal(err)
	}

	e = openTest(t, dir)
	files, _ := filepath.Glob(filepath.Join(sstLevelDir(dir, 0), "*"))
	if len(files) != 1 {
		t.Errorf("level-0 after restart = %v, want only the recorded SSTable", files)
	}
	assertValue(t, e, "a", "wal")
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	assertValue(t, openTest(t, dir), "a", "wal")
}

// A crash at either side of a compaction's manifest switch must leave one
// consistent set of files. Deleted keys must stay deleted.
func TestCrash_DuringCompaction(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	for _, k := range []string{"a", "b", "c"} {
		mustPut(t, e, k, "old")
	}
	toL1(t, e)
	if err := e.Delete("a"); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "b", "new")
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	before := snapshotDir(t, dir)
	if err := e.compact(e.sstables.levels[0].sstList[0]); err != nil {
		t.Fatal(err)
	}
	after := snapshotDir(t, dir)

	// Both moments with the other one's files lying around, as a crash between
	// writing, switching and deleting would leave them.
	copyMissing := func(from, to string) {
		for _, f := range []string{"level-0", "level-1"} {
			src, _ := filepath.Glob(filepath.Join(from, "sstables", f, "*.sst"))
			for _, p := range src {
				dst := filepath.Join(to, "sstables", f, filepath.Base(p))
				if _, err := os.Stat(dst); err == nil {
					continue
				}
				data, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dst, data, 0644); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	crashBefore, crashAfter := snapshotDir(t, before), snapshotDir(t, after)
	copyMissing(after, crashBefore)
	copyMissing(before, crashAfter)

	for name, d := range map[string]string{"before switch": crashBefore, "after switch": crashAfter} {
		t.Run(name, func(t *testing.T) {
			e := openTest(t, d)
			assertAbsent(t, e, "a")
			assertValue(t, e, "b", "new")
			assertValue(t, e, "c", "old")
		})
	}
}

// The sequence number must not go backwards when compaction prunes the tombstone
// that carried the highest one.
func TestManifest_SeqSurvivesPrunedTombstone(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	mustPut(t, e, "a", "1")
	toL1(t, e)
	if err := e.Delete("a"); err != nil {
		t.Fatal(err)
	}
	toL1(t, e)
	if got, want := openTest(t, dir).nextSeq, e.nextSeq; got != want {
		t.Errorf("nextSeq after restart = %d, want %d", got, want)
	}
}

/* ====================================================================================
	CORRUPTION
==================================================================================== */

// Whatever is wrong with an SSTable, the engine opens, keeps every readable
// entry, reports the damage, and still works after another restart.
func TestCorruption_EngineOpensWithValidData(t *testing.T) {
	const n = 300 // several blocks
	key := func(i int) string { return fmt.Sprintf("k%03d", i) }
	val := strings.Repeat("v", 50)

	cases := []struct {
		name    string
		corrupt func(t *testing.T, path string, size int64)
		minKept int // at least this many of the n entries must survive
	}{
		{"one bad entry", func(t *testing.T, path string, _ int64) { writeAt(t, path, 5000, []byte{0xFF, 0xFF, 0xFF}) }, n - 70},
		{"bad footer", func(t *testing.T, path string, size int64) { writeAt(t, path, size-8, make([]byte, 8)) }, n},
		{"bad index offset", func(t *testing.T, path string, size int64) {
			writeAt(t, path, size-FOOTER_SIZE, bytes.Repeat([]byte{0xFF}, 8))
		}, n},
		{"cut in half", func(t *testing.T, path string, size int64) { truncate(t, path, size/2) }, n/2 - 10},
		{"a few bytes", func(t *testing.T, path string, _ int64) { truncate(t, path, 7) }, 0},
		{"empty", func(t *testing.T, path string, _ int64) { truncate(t, path, 0) }, 0},
		{"missing", func(t *testing.T, path string, _ int64) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			e := openTest(t, dir)
			e.mu.Lock() // fill the memtable without one fsync per key
			for i := 0; i < n; i++ {
				e.active.memtable.insert(key(i), []byte(val), e.nextSeq)
				e.active.wal.lastSeq = e.nextSeq
				e.nextSeq++
			}
			e.mu.Unlock()
			if err := e.flush(); err != nil {
				t.Fatal(err)
			}
			path := e.sstables.levels[0].sstList[0].path()
			mustPut(t, e, "other", "ok")
			if err := e.flush(); err != nil {
				t.Fatal(err)
			}
			if e.Damaged() {
				t.Fatal("Damaged() = true before any corruption")
			}
			fi, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			tc.corrupt(t, path, fi.Size())

			for restart := 1; restart <= 2; restart++ {
				e = openTest(t, dir)
				if !e.Damaged() {
					t.Errorf("restart %d: Damaged() = false", restart)
				}
				assertValue(t, e, "other", "ok")
				kept := 0
				for i := 0; i < n; i++ {
					v, err := e.Get(key(i))
					if err == nil && string(v) == val {
						kept++
					} else if !errors.Is(err, ErrKeyNotFound) {
						t.Fatalf("restart %d: Get(%s) = (%q, %v)", restart, key(i), v, err)
					}
				}
				if kept < tc.minKept {
					t.Errorf("restart %d: %d of %d entries kept, want at least %d", restart, kept, n, tc.minKept)
				}
				if e.nextSeq != n+2 {
					t.Errorf("restart %d: nextSeq = %d, want %d", restart, e.nextSeq, n+2)
				}
			}
			mustPut(t, e, "later", "1")
			if err := e.flush(); err != nil {
				t.Fatal(err)
			}
			assertValue(t, openTest(t, dir), "later", "1")
		})
	}
}

func TestCorruption_BadManifestFallsBackToFiles(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	mustPut(t, e, "k", "v")
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	writeAt(t, filepath.Join(dir, manifestName), 0, []byte("not json"))
	e = openTest(t, dir)
	assertValue(t, e, "k", "v")
	if !e.Damaged() {
		t.Error("Damaged() = false after losing the manifest")
	}
}

func writeAt(t *testing.T, path string, off int64, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt(data, off); err != nil {
		t.Fatal(err)
	}
}

func truncate(t *testing.T, path string, size int64) {
	t.Helper()
	if err := os.Truncate(path, size); err != nil {
		t.Fatal(err)
	}
}

/* ====================================================================================
	COUNTS
==================================================================================== */

// The live key count and data size stay exact through every layer and a restart.
func TestStats_LiveKeysAndBytes(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	check := func(stage string, keys, size int64) {
		t.Helper()
		if st := e.Stats(); st.KeysTotal != keys || st.DataBytes != size {
			t.Errorf("%s: keys = %d, bytes = %d; want %d, %d", stage, st.KeysTotal, st.DataBytes, keys, size)
		}
	}
	mustPut(t, e, "a", "1")
	mustPut(t, e, "bb", "22")
	check("two keys", 2, 6)
	toL1(t, e)
	mustPut(t, e, "a", "longer") // overwrites a value in L1
	check("overwrite", 2, 11)
	if err := e.Delete("bb"); err != nil { // deletes a value in L1
		t.Fatal(err)
	}
	if err := e.Delete("bb"); !errors.Is(err, ErrKeyNotFound) {
		t.Errorf("second Delete err = %v, want ErrKeyNotFound", err)
	}
	check("delete", 1, 7)
	e = openTest(t, dir)
	check("after restart", 1, 7)
}

// Close waits for background work, and nothing is lost by closing with data that
// was never flushed.
func TestClose_StopsBackgroundWork(t *testing.T) {
	dir := t.TempDir()
	e, err := OpenStorageEngine(dir, 200, 200, 400, 4) // flushes and compacts constantly
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		mustPut(t, e, fmt.Sprintf("k%02d", i%20), fmt.Sprint(i))
	}
	e.Close()
	list := func() string {
		out := ""
		_ = filepath.Walk(dir, func(p string, fi os.FileInfo, _ error) error { out += fmt.Sprintln(p, fi.Size()); return nil })
		return out
	}
	before := list()
	time.Sleep(100 * time.Millisecond)
	if after := list(); after != before {
		t.Errorf("files changed after Close:\n%s\nwere\n%s", after, before)
	}
	e = openTest(t, dir)
	for i := 40; i < 60; i++ {
		assertValue(t, e, fmt.Sprintf("k%02d", i%20), fmt.Sprint(i))
	}
}

// A crash may undo entries applied without a sync, but only from some point on. The
// engine must then report exactly what is left, and take the rest again.
func TestApplyUnsynced_CrashLosesOnlyTheEnd(t *testing.T) {
	src := t.TempDir()
	e := openTest(t, src)
	var all []Entry
	for i := range uint64(6) {
		all = append(all, Entry{Seq: 2 * (i + 1), Key: fmt.Sprintf("k%d", i%4), Value: []byte(fmt.Sprint(i)), Tombstone: i == 4})
	}
	for _, en := range all[:2] {
		if err := e.ApplyUnsynced([]Entry{en}); err != nil {
			t.Fatal(err)
		}
	}
	if seq, err := e.Sync(); err != nil || seq != 4 {
		t.Fatalf("Sync = %d, %v, want 4", seq, err)
	}
	walFile := e.active.wal.path()
	synced, err := os.Stat(walFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.ApplyUnsynced(all[2:]); err != nil {
		t.Fatal(err)
	}
	e.Close()
	full, err := os.ReadFile(walFile)
	if err != nil {
		t.Fatal(err)
	}

	for size := int(synced.Size()); size <= len(full); size++ {
		dir := t.TempDir()
		if err := os.CopyFS(dir, os.DirFS(src)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "wal", filepath.Base(walFile)), full[:size], 0644); err != nil {
			t.Fatal(err)
		}
		e := openTest(t, dir)
		left := e.LastSeq()
		if left < 4 || e.Damaged() {
			t.Fatalf("cut at %d: LastSeq = %d, damaged = %v", size, left, e.Damaged())
		}
		if err := e.ApplyUnsynced(all[left/2:]); err != nil {
			t.Fatalf("cut at %d: %v", size, err)
		}
		for k, want := range map[string]string{"k0": "", "k1": "5", "k2": "2", "k3": "3"} {
			got, err := e.Get(k)
			if want == "" && !errors.Is(err, ErrKeyNotFound) || want != "" && string(got) != want {
				t.Fatalf("cut at %d: %s = %q, %v, want %q", size, k, got, err, want)
			}
		}
	}
}

// Starting a new WAL must sync the old one, or a crash could lose its end but keep
// what came after it.
func TestApplyUnsynced_RotationSyncs(t *testing.T) {
	e := openTest(t, t.TempDir())
	if err := e.ApplyUnsynced([]Entry{{Seq: 1, Key: "a"}}); err != nil {
		t.Fatal(err)
	}
	old := e.active.wal
	if !old.unsynced {
		t.Fatal("setup: the entry was synced")
	}
	v, err := e.NewView()
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
	if old.unsynced {
		t.Error("the old WAL was not synced")
	}
}

// Losing the end of an older WAL is damage, because later entries are still there.
func TestReplay_TornOlderWalIsDamage(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	mustPut(t, e, "a", "1")
	mustPut(t, e, "b", "2")
	old := e.active.wal.path()
	if err := e.rotateLocked(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "c", "3")
	e.Close()
	fi, err := os.Stat(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(old, fi.Size()-1); err != nil {
		t.Fatal(err)
	}
	if !openTest(t, dir).Damaged() {
		t.Error("Damaged() = false although an entry in the middle is gone")
	}
}
