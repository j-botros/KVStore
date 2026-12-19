package storageengine

import (
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
)

const (
	manifestName = "manifest.json"
	tmpSuffix    = ".tmp"
)

// manifest records which SSTables hold the engine's data. It is replaced
// atomically, so a flush or compaction takes effect all at once: files a crash
// left behind before the switch are not listed, and are deleted on startup.
type manifest struct {
	Files      []manifestFile `json:"files"`
	FlushedSeq uint64         `json:"flushed_seq"` // highest seq that has left the WAL
	PrunedSeq  uint64         `json:"pruned_seq"`  // highest seq of a tombstone no longer stored
	Term       string         `json:"term"`        // see StorageEngine.Term
}

type manifestFile struct {
	Level   int    `json:"level"`
	Filenum uint64 `json:"filenum"`
}

// readManifest loads the manifest in dir. It returns nil if there is none, as in
// a new engine or one written before manifests existed. An unreadable manifest is
// set aside and counts as none, so every SSTable on disk is used.
func readManifest(dir string) (*manifest, error) {
	data, err := os.ReadFile(filepath.Join(dir, manifestName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		path := filepath.Join(dir, manifestName)
		slog.Error("the manifest is corrupt; using every SSTable found", "file", path, "error", err)
		return nil, os.Rename(path, path+corruptSuffix)
	}
	return &m, nil
}

// writeManifest atomically replaces the manifest in dir.
func writeManifest(dir string, m manifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, manifestName)
	if err := writeFileSync(path+tmpSuffix, data); err != nil {
		return err
	}
	return commitFile(path)
}

// commitFile moves path.tmp, already synced, to path and makes the move durable.
func commitFile(path string) error {
	if err := os.Rename(path+tmpSuffix, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// syncDir makes file creations, renames and removals in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// saveManifest records the engine's current SSTables on disk.
func (e *StorageEngine) saveManifest() error {
	// The lock covers both the copy and the write, so a flush and a compaction
	// finishing together cannot replace a newer manifest with an older one.
	e.manifestMu.Lock()
	defer e.manifestMu.Unlock()

	m := manifest{FlushedSeq: e.flushedSeq.Load(), Term: e.Term()}
	e.sstables.mu.RLock()
	for _, l := range e.sstables.levels {
		for _, s := range l.sstList {
			m.Files = append(m.Files, manifestFile{Level: s.level, Filenum: s.filenum})
		}
	}
	e.sstables.mu.RUnlock()
	m.PrunedSeq = e.prunedSeq.Load() // read last, so it covers the files above
	return writeManifest(e.dir, m)
}
