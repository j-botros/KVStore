package raft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Storage keeps a node's State and log on disk.
//
// Entries are appended to segment files. Entries that replace others are appended
// like any other: when the files are read back, an entry with index i drops every
// entry from i on that came before it. The meta file is replaced atomically and
// holds everything else, including which segments are still in use.
type Storage struct {
	dir      string
	maxBytes int64 // a new segment is started once the current one is this large
	meta     meta
	segments []segment // oldest first; the last one is written to
	file     *os.File  // the last segment, or nil if a new one has to be started
}

type meta struct {
	State        State  `json:"state"`
	Base         uint64 `json:"base"` // the log starts after this entry
	BaseTerm     uint64 `json:"base_term"`
	FirstSegment uint64 `json:"first_segment"` // older ones are leftovers
}

type segment struct {
	num  uint64
	size int64
	last uint64 // highest index of any entry in it, replaced ones included
}

// Stored is what Storage held when it was opened.
type Stored struct {
	New            bool // there was nothing: a new disk, or data from before Raft
	State          State
	Base, BaseTerm uint64
	Entries        []Entry
}

const (
	metaName      = "meta.json"
	recordMagic   = 0x7e6c5a4b
	recordHeader  = 28 // magic(4) length(4) checksum(4) index(8) term(8)
	corruptSuffix = ".corrupt"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenStorage opens the storage in dir, creating it if needed.
//
// An unfinished write at the end of the log is cut off; nobody was told about it. If
// anything else is unreadable, entries this node had confirmed are gone, so it is
// marked as not joined.
func OpenStorage(dir string, maxSegmentBytes int64) (*Storage, Stored, error) {
	s := &Storage{dir: dir, maxBytes: maxSegmentBytes}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, Stored{}, fmt.Errorf("raft storage: %w", err)
	}
	stored, err := s.load()
	if err != nil {
		return nil, Stored{}, fmt.Errorf("raft storage %s: %w", dir, err)
	}
	return s, stored, nil
}

func (s *Storage) load() (Stored, error) {
	raw, err := os.ReadFile(filepath.Join(s.dir, metaName))
	if errors.Is(err, os.ErrNotExist) {
		return Stored{New: true}, s.removeSegments(func(uint64) bool { return true })
	} else if err != nil {
		return Stored{}, err
	}
	if err := json.Unmarshal(raw, &s.meta); err != nil {
		// Without it the segments mean nothing. Keep them for inspection.
		aside := s.dir + corruptSuffix
		slog.Error("the Raft metadata is corrupt; starting without a log", "dir", s.dir, "kept_in", aside, "error", err)
		if err := os.RemoveAll(aside); err != nil {
			return Stored{}, err
		}
		if err := os.Rename(s.dir, aside); err != nil {
			return Stored{}, err
		}
		return Stored{New: true}, os.MkdirAll(s.dir, 0755)
	}

	if err := s.removeSegments(func(n uint64) bool { return n < s.meta.FirstSegment }); err != nil {
		return Stored{}, err
	}
	nums, err := s.segmentNumbers()
	if err != nil {
		return Stored{}, err
	}
	log := memLog{base: s.meta.Base, baseTerm: s.meta.BaseTerm}
	intact := true
	for i, n := range nums {
		if n != s.meta.FirstSegment+uint64(i) {
			slog.Error("a segment of the Raft log is missing", "dir", s.dir, "before", n)
			intact = false
		} else {
			intact, err = s.loadSegment(n, i == len(nums)-1, &log)
		}
		if err != nil {
			return Stored{}, err
		}
		if !intact {
			err := s.removeSegments(func(other uint64) bool { return other > n || (other == n && len(s.segments) <= i) })
			if err != nil {
				return Stored{}, err
			}
			break
		}
	}
	if !intact && s.meta.State.Joined {
		st := s.meta.State
		st.Joined = false
		if err := s.SaveState(st); err != nil {
			return Stored{}, err
		}
	}
	return Stored{State: s.meta.State, Base: log.base, BaseTerm: log.baseTerm, Entries: log.entries}, nil
}

// loadSegment adds the entries of a segment to log. It returns false if some of
// them were lost. The file then ends before the first unreadable one.
func (s *Storage) loadSegment(num uint64, newest bool, log *memLog) (intact bool, err error) {
	path := s.segmentPath(num)
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	seg := segment{num: num}
	good := 0
	for good < len(data) {
		e, n, ok := readRecord(data[good:])
		if !ok {
			break
		}
		if e.Index > log.last()+1 {
			slog.Error("entries are missing in the Raft log", "file", path, "after", log.last(), "found", e.Index)
			break
		}
		if e.Index <= log.last() {
			keep := max(e.Index, log.base+1) - log.base - 1
			log.entries = log.entries[:keep:keep]
		}
		if e.Index > log.base {
			log.entries = append(log.entries, e)
		}
		seg.last = max(seg.last, e.Index)
		good += n
	}
	seg.size = int64(good)
	s.segments = append(s.segments, seg)
	if good == len(data) {
		return true, nil
	}

	// Only the last write can be incomplete, and nothing follows it.
	torn := newest && !containsRecord(data[good+1:])
	level := slog.LevelError
	if torn {
		level = slog.LevelWarn
	}
	slog.Log(context.Background(), level, "cutting off the unreadable end of the Raft log", "file", path, "offset", good,
		"bytes", len(data)-good, "unfinished_write", torn)
	if !torn {
		if err := writeSync(path+corruptSuffix, data[good:]); err != nil {
			return false, err
		}
	}
	if err := truncateSync(path, seg.size); err != nil {
		return false, err
	}
	return torn, nil
}

func appendRecord(buf []byte, e Entry) []byte {
	start := len(buf)
	buf = binary.LittleEndian.AppendUint32(buf, recordMagic)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.Data)))
	buf = binary.LittleEndian.AppendUint32(buf, 0)
	buf = binary.LittleEndian.AppendUint64(buf, e.Index)
	buf = binary.LittleEndian.AppendUint64(buf, e.Term)
	buf = append(buf, e.Data...)
	binary.LittleEndian.PutUint32(buf[start+8:], checksum(buf[start:]))
	return buf
}

// checksum covers a whole record except the checksum itself.
func checksum(record []byte) uint32 {
	return crc32.Update(crc32.Checksum(record[:8], crcTable), crcTable, record[12:])
}

// readRecord reads the record at the start of data and returns its size.
func readRecord(data []byte) (e Entry, size int, ok bool) {
	if len(data) < recordHeader || binary.LittleEndian.Uint32(data) != recordMagic {
		return Entry{}, 0, false
	}
	size = recordHeader + int(binary.LittleEndian.Uint32(data[4:]))
	if size > len(data) || binary.LittleEndian.Uint32(data[8:]) != checksum(data[:size]) {
		return Entry{}, 0, false
	}
	e = Entry{Index: binary.LittleEndian.Uint64(data[12:]), Term: binary.LittleEndian.Uint64(data[20:])}
	if size > recordHeader {
		e.Data = data[recordHeader:size:size]
	}
	return e, size, true
}

func containsRecord(data []byte) bool {
	magic := binary.LittleEndian.AppendUint32(nil, recordMagic)
	for {
		i := bytes.Index(data, magic)
		if i < 0 {
			return false
		}
		if _, _, ok := readRecord(data[i:]); ok {
			return true
		}
		data = data[i+1:]
	}
}

// SaveState durably replaces the state.
func (s *Storage) SaveState(st State) error {
	m := s.meta
	m.State = st
	return s.saveMeta(m)
}

func (s *Storage) saveMeta(m meta) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, metaName)
	if err := writeSync(path+".tmp", raw); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	s.meta = m
	return nil
}

// Append durably adds entries, replacing any stored entry from the first one on.
// After an error none of them count, and Append can be called again.
func (s *Storage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	if len(s.segments) == 0 || s.segments[len(s.segments)-1].size >= s.maxBytes {
		s.closeFile()
		if err := s.startSegment(); err != nil {
			return fmt.Errorf("raft storage: %w", err)
		}
	}
	seg := &s.segments[len(s.segments)-1]
	if s.file == nil {
		// Also after a failed write: remove what it may have left behind.
		if err := truncateSync(s.segmentPath(seg.num), seg.size); err != nil {
			return fmt.Errorf("raft storage: %w", err)
		}
		f, err := os.OpenFile(s.segmentPath(seg.num), os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			return fmt.Errorf("raft storage: %w", err)
		}
		s.file = f
	}

	size := 0
	for _, e := range entries {
		size += recordHeader + len(e.Data)
	}
	buf := make([]byte, 0, size)
	for _, e := range entries {
		buf = appendRecord(buf, e)
	}
	_, err := s.file.Write(buf)
	if err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		s.closeFile()
		return fmt.Errorf("raft storage: %w", err)
	}
	seg.size += int64(len(buf))
	seg.last = max(seg.last, entries[len(entries)-1].Index)
	return nil
}

func (s *Storage) startSegment() error {
	num := s.meta.FirstSegment
	if n := len(s.segments); n > 0 {
		num = s.segments[n-1].num + 1
	}
	if err := writeSync(s.segmentPath(num), nil); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	s.segments = append(s.segments, segment{num: num})
	return nil
}

// Frees reports whether Compact(index) would give back disk space.
func (s *Storage) Frees(index uint64) bool {
	return len(s.segments) > 1 && s.segments[0].last <= index
}

// Prefix returns the last entry of the oldest segments that together hold about n
// bytes, but no more than that.
func (s *Storage) Prefix(n int64) (index uint64) {
	for _, seg := range s.segments {
		if n -= seg.size; n < 0 {
			break
		}
		index = max(index, seg.last)
	}
	return index
}

// Bytes returns the size of the log on disk.
func (s *Storage) Bytes() (n int64) {
	for _, seg := range s.segments {
		n += seg.size
	}
	return n
}

// Compact durably drops the entries up to index, whose term is given.
func (s *Storage) Compact(index, term uint64) error {
	m := s.meta
	m.Base, m.BaseTerm = index, term
	drop := 0
	for drop < len(s.segments)-1 && s.segments[drop].last <= index {
		drop++
	}
	if len(s.segments) > 0 {
		m.FirstSegment = s.segments[drop].num
	}
	return s.replaceMeta(m, drop)
}

// Reset durably drops the whole log. It then starts after the given entry.
func (s *Storage) Reset(index, term uint64) error {
	m := s.meta
	m.Base, m.BaseTerm = index, term
	if n := len(s.segments); n > 0 {
		m.FirstSegment = s.segments[n-1].num + 1
	}
	return s.replaceMeta(m, len(s.segments))
}

// replaceMeta saves m, which no longer uses the first drop segments, and deletes
// them.
func (s *Storage) replaceMeta(m meta, drop int) error {
	if err := s.saveMeta(m); err != nil {
		return fmt.Errorf("raft storage: %w", err)
	}
	if drop == len(s.segments) {
		s.closeFile()
	}
	s.segments = slices.Clone(s.segments[drop:])
	return s.removeSegments(func(n uint64) bool { return n < m.FirstSegment })
}

// Close releases the open file. Everything is on disk already.
func (s *Storage) Close() { s.closeFile() }

func (s *Storage) closeFile() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
}

func (s *Storage) segmentPath(num uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%012d.log", num))
}

func (s *Storage) segmentNumbers() ([]uint64, error) {
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var nums []uint64
	for _, f := range files {
		var n uint64
		if name, ok := strings.CutSuffix(f.Name(), ".log"); ok {
			if _, err := fmt.Sscanf(name, "%d", &n); err == nil {
				nums = append(nums, n)
			}
		}
	}
	slices.Sort(nums)
	return nums, nil
}

func (s *Storage) removeSegments(unused func(num uint64) bool) error {
	nums, err := s.segmentNumbers()
	if err != nil {
		return err
	}
	for _, n := range nums {
		if unused(n) {
			if err := os.Remove(s.segmentPath(n)); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeSync(path string, data []byte) error {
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

func truncateSync(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || fi.Size() == size {
		return err
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Sync()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
