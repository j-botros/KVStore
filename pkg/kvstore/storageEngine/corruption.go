package storageengine

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

// corruptSuffix marks files set aside because they could not be read in full.
// They are kept for inspection, and as a sign that this engine lost data.
const corruptSuffix = ".corrupt"

// isCorrupt reports whether err means a file's contents are bad, as opposed to a
// failure to read it.
func isCorrupt(err error) bool {
	return errors.Is(err, ErrBadFile) || errors.Is(err, ErrBadData) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

// salvageSst sets a corrupt SSTable aside and writes its readable entries to a
// new one under the same name. It returns nil if nothing was readable.
func salvageSst(fpath string, crcTable *crc32.Table) (*sst, error) {
	var lvl int
	var filenum uint64
	name := filepath.Base(filepath.Dir(fpath)) + "/" + filepath.Base(fpath)
	if _, err := fmt.Sscanf(name, "level-%d/%d.sst", &lvl, &filenum); err != nil {
		return nil, fmt.Errorf("salvageSst: %q: %w", fpath, err)
	}

	corrupt := fpath + corruptSuffix
	if err := os.Rename(fpath, corrupt); err != nil {
		return nil, fmt.Errorf("salvageSst: %w", err)
	}
	f, err := os.Open(corrupt)
	if err != nil {
		return nil, fmt.Errorf("salvageSst: %w", err)
	}
	defer f.Close()

	// Read block by block, so one bad block does not hide the rest. Without a
	// usable index, read from the start as if the file were a single block.
	var blocks index
	if idx, _, _, err := readFooter(f); err == nil {
		blocks = *idx
	} else if fi, err := f.Stat(); err == nil {
		blocks = index{newBlock("", 0, uint64(fi.Size()), "")}
	}

	dir := filepath.Dir(filepath.Dir(filepath.Dir(fpath)))
	cw, err := newCompactionWriter(newSst(dir, filenum, lvl, crcTable, 0))
	if err != nil {
		return nil, fmt.Errorf("salvageSst: %w", err)
	}
	for _, b := range blocks {
		r := io.NewSectionReader(f, int64(b.offset), int64(b.length))
		for {
			e, err := readEntry(r, crcTable)
			if err != nil {
				break
			}
			if cw.numKeys > 0 && e.key <= cw.endKey {
				continue // entries are sorted; this one cannot be genuine
			}
			cw.writeEntry(e)
		}
	}

	slog.Warn("salvaged a corrupt SSTable", "file", corrupt, "entries", cw.numKeys)
	if cw.numKeys == 0 {
		cw.abort()
		return nil, nil
	}
	if err := cw.finalize(); err != nil {
		cw.abort()
		return nil, fmt.Errorf("salvageSst: %w", err)
	}
	return cw.sst, nil
}

// Damaged reports whether corrupt files were ever found in this engine, meaning
// entries may be missing. It stays true across restarts until the data is
// replaced as a whole.
func (e *StorageEngine) Damaged() bool {
	for _, pattern := range []string{
		filepath.Join(e.dir, "wal", "*"+corruptSuffix),
		filepath.Join(e.dir, "sstables", "*", "*"+corruptSuffix),
		filepath.Join(e.dir, "*"+corruptSuffix),
	} {
		if files, _ := filepath.Glob(pattern); len(files) > 0 {
			return true
		}
	}
	return false
}
