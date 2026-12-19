package storageengine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func snapshotEntries(n int, value string) []Entry {
	var out []Entry
	for i := 0; i < n; i++ {
		out = append(out, Entry{Seq: uint64(i + 1), Key: fmt.Sprintf("k%03d", i), Value: []byte(value)})
	}
	return out
}

// A snapshot replaces everything: memtable, SSTables, sequence number and damage.
func TestSnapshot_ReplacesAllData(t *testing.T) {
	dir := t.TempDir()
	e, err := OpenStorageEngine(dir, defaultSstCapacity, 300, 1<<40, 10) // tiny SSTs: several files
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	mustPut(t, e, "stale-sst", "x")
	toL1(t, e)
	mustPut(t, e, "stale-l0", "x")
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "stale-mem", "x")
	mustPut(t, e, "k001", "old")
	if err := os.WriteFile(filepath.Join(dir, "wal", "0.log"+corruptSuffix), nil, 0644); err != nil {
		t.Fatal(err)
	}

	w, err := e.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	all := snapshotEntries(50, "new")
	if err := w.Add(all[:20]); err != nil {
		t.Fatal(err)
	}
	assertValue(t, e, "stale-mem", "x") // old data is served until Commit
	assertAbsent(t, e, "k000")
	if err := w.Add(all[20:]); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(77, "t2"); err != nil {
		t.Fatal(err)
	}

	for stage, e := range map[string]*StorageEngine{"live": e, "reopened": openTest(t, dir)} {
		for _, k := range []string{"stale-sst", "stale-l0", "stale-mem"} {
			assertAbsent(t, e, k)
		}
		for _, en := range all {
			assertValue(t, e, en.Key, "new")
		}
		if e.Term() != "t2" {
			t.Errorf("%s: term = %q, want t2", stage, e.Term())
		}
		if e.LastSeq() != 77 || e.Stats().KeysTotal != 50 || e.Damaged() {
			t.Errorf("%s: LastSeq = %d, keys = %d, damaged = %v; want 77, 50, false", stage, e.LastSeq(), e.Stats().KeysTotal, e.Damaged())
		}
	}

	// The engine keeps working on top of the snapshot.
	mustPut(t, e, "k000", "later")
	toL1(t, e)
	assertValue(t, openTest(t, dir), "k000", "later")
}

func TestSnapshot_AbortAndInvalidCommitKeepOldData(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	mustPut(t, e, "k", "old")
	w, err := e.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(snapshotEntries(5, "new")); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(4, "t2"); !errors.Is(err, ErrBadSeq) { // holds an entry with seq 5
		t.Errorf("Commit err = %v, want ErrBadSeq", err)
	}
	w.Abort()
	for _, e := range []*StorageEngine{e, openTest(t, dir)} {
		assertValue(t, e, "k", "old")
		assertAbsent(t, e, "k000")
	}
}

// Wherever the process dies, a restart finds all of the old data or all of the new.
func TestSnapshot_CrashAtEveryStep(t *testing.T) {
	build := func() (dir string) {
		dir = t.TempDir()
		e := openTest(t, dir)
		mustPut(t, e, "old", "x")
		if err := e.flush(); err != nil {
			t.Fatal(err)
		}
		mustPut(t, e, "old2", "x")
		w, err := e.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Add([]Entry{{Seq: 9, Key: "new", Value: []byte("y")}}); err != nil {
			t.Fatal(err)
		}
		if err := w.writeSst(); err != nil {
			t.Fatal(err)
		}
		if err := writeManifest(w.dir, manifest{Files: w.files, FlushedSeq: 9}); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("before the switch", func(t *testing.T) {
		e := openTest(t, build())
		assertValue(t, e, "old", "x")
		assertValue(t, e, "old2", "x")
		assertAbsent(t, e, "new")
	})
	for moved := 0; moved <= 3; moved++ {
		t.Run(fmt.Sprintf("after moving %d parts", moved), func(t *testing.T) {
			dir := build()
			ready := filepath.Join(dir, snapshotReady)
			if err := os.Rename(filepath.Join(dir, snapshotTmp), ready); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"wal", "sstables", manifestName}[:moved] {
				if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(filepath.Join(ready, name), filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			e := openTest(t, dir)
			assertValue(t, e, "new", "y")
			assertAbsent(t, e, "old")
			assertAbsent(t, e, "old2")
			if e.LastSeq() != 9 {
				t.Errorf("LastSeq = %d, want 9", e.LastSeq())
			}
		})
	}
}

// Installing a snapshot while reads, writes, flushes and compactions run.
func TestSnapshot_CommitUnderLoad_Stress(t *testing.T) {
	e := seedForChurn(t)
	stop, done := make(chan struct{}), make(chan struct{})
	go churn(t, e, stop, done)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if _, err := e.Get("k001"); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
			}
		}
	}()
	for i := 1; i <= 10; i++ {
		w, err := e.NewSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Add(snapshotEntries(60, "snap")); err != nil {
			t.Fatal(err)
		}
		if err := w.Commit(uint64(100000*i), "t"); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-done
	wg.Wait()
	waitQuiet(t, e, 30*time.Second)
	if got := e.Stats().KeysTotal; got != 60 {
		t.Errorf("KeysTotal = %d, want 60", got)
	}
}
