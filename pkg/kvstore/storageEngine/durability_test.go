package storageengine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// openTest opens an engine in dir with large limits, so nothing runs in the
// background unless a test asks for it.
func openTest(t *testing.T, dir string) *StorageEngine {
	t.Helper()
	e, err := OpenStorageEngine(dir, defaultSstCapacity, defaultSstCapacity, 1<<40, 10)
	if err != nil {
		t.Fatalf("OpenStorageEngine: %v", err)
	}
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
			if got, err := os.ReadFile(walFile + corruptSuffix); err != nil || !bytes.Equal(got, tail) {
				t.Errorf("discarded bytes saved = (%x, %v), want %x", got, err, tail)
			}
			if _, err := os.Stat(filepath.Dir(walFile)); err != nil {
				t.Error(err)
			}
		})
	}
}
