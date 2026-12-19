package storageengine

import (
	"errors"
	"path/filepath"
	"testing"
)

// Two engines in one process must not see each other's data, including after a
// flush and a reopen. Each shard on a node gets its own engine directory.
func TestOpenStorageEngine_SeparateDirsAreIsolated(t *testing.T) {
	root := t.TempDir()
	open := func(name string) *StorageEngine {
		t.Helper()
		e, err := OpenStorageEngine(filepath.Join(root, name), defaultSstCapacity, defaultSstCapacity, 4096, 10)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		return e
	}

	check := func(a, b *StorageEngine) {
		t.Helper()
		if v, err := a.Get("k"); err != nil || string(v) != "from-a" {
			t.Fatalf("a.Get(k) = (%q, %v), want from-a", v, err)
		}
		if v, err := b.Get("k"); err != nil || string(v) != "from-b" {
			t.Fatalf("b.Get(k) = (%q, %v), want from-b", v, err)
		}
		if _, err := b.Get("only-a"); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("b.Get(only-a) err = %v, want ErrKeyNotFound", err)
		}
	}

	a, b := open("shard-a"), open("shard-b")
	for _, w := range []struct {
		e    *StorageEngine
		k, v string
	}{{a, "only-a", "x"}, {a, "k", "from-a"}, {b, "pad", "x"}, {b, "k", "from-b"}} {
		if err := w.e.Put(w.k, []byte(w.v)); err != nil {
			t.Fatal(err)
		}
	}
	check(a, b)

	if err := a.flush(); err != nil { // a reads from an SSTable, b from its WAL
		t.Fatal(err)
	}
	check(a, b)
	check(open("shard-a"), open("shard-b"))
}
