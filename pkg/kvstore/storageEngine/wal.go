package storageengine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

// wal represents a Write-Ahead Log used for durability and crash recovery.
// It is used in the storage engine to persist every mutation sequentially before applying it to the in-memory memtable.
type wal struct {
	dir       string // engine data directory
	logNumber uint64
	lastSeq   uint64
	crcTable  *crc32.Table

	unsynced bool // the file holds entries that may not be on disk yet
	torn     bool // replay found the end of the file unreadable
}

// newWal creates and initializes a Write-Ahead Log struct.
//
// Parameters:
//   - dir (string): The engine data directory.
//   - logNumber (uint64): The identifier used for the WAL file name.
//   - crcTable (*crc32.Table): The CRC table for calculating checksums.
//
// Returns:
//   - *wal: A pointer to the created WAL instance.
//
// Errors:
//   - None
func newWal(dir string, logNumber uint64, crcTable *crc32.Table) *wal {
	return &wal{
		dir:       dir,
		logNumber: logNumber,
		lastSeq:   0,
		crcTable:  crcTable,
	}
}

// walPath returns the location of the WAL file with the given log number.
func walPath(dir string, logNumber uint64) string {
	return filepath.Join(dir, "wal", fmt.Sprintf("%d.log", logNumber))
}

// path returns the location of this WAL on disk.
func (wal *wal) path() string {
	return walPath(wal.dir, wal.logNumber)
}

// writeLog appends a new entry to the WAL file on disk.
//
// Parameters:
//   - key (string): The key being written.
//   - value ([]byte): The value being written.
//   - tombstone (bool): True if the entry represents a deletion.
//   - seq (uint64): The sequence number of the operation.
//
// Returns:
//   - error: An error if the write fails.
//
// Errors:
//   - Throws errors if opening the file, seeking, writing bytes, or syncing to disk fails.
//   - io.ErrShortWrite: Thrown if fewer bytes were written than expected.
func (wal *wal) writeLog(key string, value []byte, tombstone bool, seq uint64) error {
	return wal.writeEntries([]Entry{{Seq: seq, Key: key, Value: value, Tombstone: tombstone}}, true)
}

// writeEntries appends entries to the WAL file with a single write and, if sync is
// set, a single sync. Either all of them are in the WAL afterwards or, on error,
// none are.
func (wal *wal) writeEntries(entries []Entry, sync bool) error {
	walFile, err := os.OpenFile(
		wal.path(),
		os.O_WRONLY|os.O_APPEND|os.O_CREATE,
		0644,
	)
	if err != nil {
		return err
	}
	defer walFile.Close()

	// Find current end position of file in-case of rollback
	rollbackOffset, err := walFile.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}

	buf := new(bytes.Buffer)
	for _, e := range entries {
		start := buf.Len()

		// Write: seq (8 bytes)
		binary.Write(buf, binary.LittleEndian, e.Seq)

		// Write: tombstone (1 byte)
		if e.Tombstone {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}

		// Write: key length (4 bytes) + key
		binary.Write(buf, binary.LittleEndian, uint32(len(e.Key)))
		buf.WriteString(e.Key)

		// Write: value length (4 bytes) + value
		binary.Write(buf, binary.LittleEndian, uint32(len(e.Value)))
		buf.Write(e.Value)

		// Write: checksum (4 bytes)
		checksum := crc32.Checksum(buf.Bytes()[start:], wal.crcTable)
		binary.Write(buf, binary.LittleEndian, checksum)
	}

	// Rollback if error or fewer bytes written than expected
	bytesWritten, err := walFile.Write(buf.Bytes())
	if err != nil || bytesWritten < buf.Len() {
		walFile.Truncate(rollbackOffset)

		if err != nil {
			return err
		}

		return io.ErrShortWrite
	}

	// Flush to disk
	if sync {
		if err := walFile.Sync(); err != nil {
			walFile.Truncate(rollbackOffset)
			return err
		}
	}
	wal.unsynced = !sync

	for _, e := range entries {
		wal.lastSeq = max(wal.lastSeq, e.Seq)
	}
	return nil
}

// sync makes all entries in the WAL durable.
func (wal *wal) sync() error {
	if !wal.unsynced {
		return nil
	}
	f, err := os.OpenFile(wal.path(), os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return err
	}
	wal.unsynced = false
	return nil
}

// replayWal recovers MemTable and WAL Metadata from a WAL.
// replayWal reads a WAL file from disk and inserts its valid entries into a new memlog.
//
// Parameters:
//   - dir (string): The engine data directory.
//   - logNumber (uint64): The identifier of the WAL file to replay.
//   - maxSeqFromSsts (uint64): The highest sequence number already persisted in SSTables.
//   - crcTable (*crc32.Table): The CRC table to verify checksums.
//
// Returns:
//   - *memlog: A pointer to the reconstructed memlog.
//   - error: An error if the WAL file cannot be opened or parsed.
//
// Errors:
//   - Throws errors if opening or stating the file fails, or if an unrecoverable read error occurs.
func replayWal(dir string, logNumber uint64, maxSeqFromSsts uint64, crcTable *crc32.Table) (*memlog, error) {
	fpath := walPath(dir, logNumber)

	// --- Open WAL file ---
	walFile, err := os.Open(fpath)
	if err != nil {
		return nil, err
	}
	defer walFile.Close()

	fi, err := walFile.Stat()
	if err != nil {
		return nil, fmt.Errorf("replayWal %d: stat: %w", logNumber, err)
	}

	// --- Replay entries into a fresh memlog ---
	ml := newMemlog(dir, logNumber, crcTable)

	// readEntry expects an *io.SectionReader; wrap the whole file in one.
	r := io.NewSectionReader(walFile, 0, fi.Size())
	for {
		offset, _ := r.Seek(0, io.SeekCurrent)
		e, err := readEntry(r, crcTable)
		if err == ErrEntryNotFound {
			break // clean EOF
		} else if err != nil {
			slog.Warn("discarding the unreadable end of a WAL", "dir", dir, "wal", logNumber, "offset", offset, "bytes", fi.Size()-offset, "error", err)
			if err := cutWalTail(fpath, offset); err != nil {
				return nil, fmt.Errorf("replayWal %d: %w", logNumber, err)
			}
			ml.wal.torn = true
			break
		}

		// Skip entries already persisted in SSTs. Sequence numbers start at 1, so
		// 0 means there are no SSTs; engines written before that rule may hold an
		// entry with seq 0, which must be kept.
		if maxSeqFromSsts > 0 && e.seq <= maxSeqFromSsts {
			continue
		}

		if e.tombstone {
			ml.memtable.delete(e.key, e.seq)
		} else {
			ml.memtable.insert(e.key, e.value, e.seq)
		}

		if e.seq > ml.wal.lastSeq {
			ml.wal.lastSeq = e.seq
		}
	}

	return ml, nil
}

// tornSuffix marks the unreadable end of a WAL. Unlike corruptSuffix it does not
// mean that the engine is damaged: a crash can cut off the last writes.
const tornSuffix = ".torn"

// cutWalTail moves everything from offset on out of a WAL and into a .torn file
// next to it. The WAL must end at its last good entry: replay stops at the
// first bad one, so anything appended after it would be lost on the next restart.
func cutWalTail(fpath string, offset int64) error {
	data, err := os.ReadFile(fpath)
	if err != nil {
		return err
	}
	if err := writeFileSync(fpath+tornSuffix, data[offset:]); err != nil {
		return err
	}
	f, err := os.OpenFile(fpath, os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(offset); err != nil {
		return err
	}
	return f.Sync()
}

// writeFileSync writes a file and flushes it to disk.
func writeFileSync(path string, data []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}
