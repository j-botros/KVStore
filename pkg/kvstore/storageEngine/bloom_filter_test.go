package storageengine

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

func bloomOf(keys ...string) *bloomFilter {
	var hashes []uint64
	for _, k := range keys {
		hashes = append(hashes, bloomHash(k))
	}
	return newBloomFilter(hashes)
}

// Every key must be found, and few others, whatever the keys look like.
func TestBloomFilter_Accuracy(t *testing.T) {
	const absent = 20_000
	for name, format := range map[string]string{
		"numbers": "%d", "padded": "key-%08d", "long prefix": "tenant/00000000/user/%d/profile", "suffix": "%d-suffix",
	} {
		for _, n := range []int{1, 8, 1000, 20_000} {
			var keys []string
			for i := range n {
				keys = append(keys, fmt.Sprintf(format, i))
			}
			bf := bloomOf(keys...)
			for _, k := range keys {
				if bf.keyNotPresent(k) {
					t.Fatalf("%s, %d keys: %q is reported absent", name, n, k)
				}
			}
			wrong := 0
			for i := range absent {
				if !bf.keyNotPresent(fmt.Sprintf(format, n+i)) {
					wrong++
				}
			}
			if rate := float64(wrong) / absent; n >= 1000 && rate > 0.015 {
				t.Errorf("%s, %d keys: %.2f%% of absent keys look present, want about 1%%", name, n, 100*rate)
			}
		}
	}
}

func TestBloomFilter_Empty_MayContainAnything(t *testing.T) {
	if bloomOf().keyNotPresent("k") {
		t.Error("a filter without bits reports a key as absent")
	}
}

// requireFiltered checks that looking up absent keys within the SSTable's range
// almost never touches its file. It removes the file to find out.
func requireFiltered(t *testing.T, s *sst) {
	t.Helper()
	if err := os.Remove(s.path()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.search("key-00010"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lookup of a stored key = %v, want an attempt to read the file", err)
	}
	reads := 0
	for i := range 1000 {
		if _, err := s.search(fmt.Sprintf("key-%05d-absent", i)); !errors.Is(err, ErrKeyNotFound) {
			reads++
		}
	}
	if reads > 40 {
		t.Errorf("%d of 1000 lookups of absent keys read the file, want about 10", reads)
	}
}

// bloomEngine returns an engine with one flushed SSTable, key-00007 deleted.
func bloomEngine(t *testing.T, dir string) *StorageEngine {
	t.Helper()
	e := openTest(t, dir)
	for i := range 1001 {
		mustPut(t, e, fmt.Sprintf("key-%05d", i), "v")
	}
	if err := e.Delete("key-00007"); err != nil {
		t.Fatal(err)
	}
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	return e
}

func onlySst(t *testing.T, e *StorageEngine) *sst {
	t.Helper()
	var all []*sst
	for _, l := range e.sstables.levels {
		all = append(all, l.sstList...)
	}
	if len(all) != 1 {
		t.Fatalf("%d SSTables, want 1", len(all))
	}
	return all[0]
}

func TestBloomFilter_SkipsFile_AfterFlush(t *testing.T) {
	requireFiltered(t, onlySst(t, bloomEngine(t, t.TempDir())))
}

// SSTables written before filters worked hold an all-zero one. They must stay
// readable, tombstones included, and get a working filter when opened.
func TestBloomFilter_FilesFromEarlierVersions(t *testing.T) {
	dir := t.TempDir()
	e := bloomEngine(t, dir)
	s := onlySst(t, e)
	e.Close()

	raw, err := os.ReadFile(s.path())
	if err != nil {
		t.Fatal(err)
	}
	bits := len(s.bloomFilter.bitstring)
	if bits == 0 {
		t.Fatal("the SSTable has no filter")
	}
	clear(raw[len(raw)-FOOTER_SIZE-bits : len(raw)-FOOTER_SIZE])
	if err := os.WriteFile(s.path(), raw, 0644); err != nil {
		t.Fatal(err)
	}

	e = openTest(t, dir)
	for i := range 1001 {
		k := fmt.Sprintf("key-%05d", i)
		v, err := e.Get(k)
		if i == 7 {
			if !errors.Is(err, ErrKeyNotFound) {
				t.Errorf("deleted key = %q, %v", v, err)
			}
		} else if err != nil || string(v) != "v" {
			t.Fatalf("Get(%s) = %q, %v", k, v, err)
		}
	}
	requireFiltered(t, onlySst(t, e))
}

// Merged SSTables are written by other code than flushed ones.
func TestBloomFilter_SkipsFile_AfterCompaction(t *testing.T) {
	e := openTest(t, t.TempDir())
	cw, err := newCompactionWriter(newSst(e.dir, 900, 1, e.crcTable, defaultSstCapacity))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1001 {
		cw.writeEntry(&entry{key: fmt.Sprintf("key-%05d", i), value: []byte("v"), seq: uint64(i + 1)})
	}
	if err := cw.finalize(); err != nil {
		t.Fatal(err)
	}
	requireFiltered(t, cw.sst)
}

// Looks up keys that no SSTable holds but whose range they all cover.
func BenchmarkGet_AbsentKey(b *testing.B) {
	e, err := OpenStorageEngine(b.TempDir(), 1<<30, 1<<30, 1<<40, 10)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	for range 4 {
		for i := range 250 {
			if err := e.Put(fmt.Sprintf("key-%05d", i), []byte("value")); err != nil {
				b.Fatal(err)
			}
		}
		if err := e.flush(); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; b.Loop(); i++ {
		if _, err := e.Get(fmt.Sprintf("key-%05d-absent", i%249)); !errors.Is(err, ErrKeyNotFound) {
			b.Fatal(err)
		}
	}
}
