package raft

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func openStorage(t *testing.T, dir string, maxBytes int64) (*Storage, Stored) {
	t.Helper()
	s, st, err := OpenStorage(dir, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testEntries(first, last, term uint64) (es []Entry) {
	for i := first; i <= last; i++ {
		es = append(es, Entry{Index: i, Term: term, Data: []byte(fmt.Sprintf("%d/%d", i, term))})
	}
	return es
}

func sameEntries(a, b []Entry) bool {
	return len(a) == len(b) && (len(a) == 0 || reflect.DeepEqual(a, b))
}

// Random operations with restarts in between must always leave what an in-memory
// log holds.
func TestStorage_MatchesModel(t *testing.T) {
	t.Parallel()
	for seed := range int64(12) {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		s, st := openStorage(t, dir, 200)
		if !st.New {
			t.Fatal("an empty directory is not New")
		}
		want := memLog{}
		state := State{Term: 1}
		must(t, s.SaveState(state))
		for range 60 {
			switch op := rng.Intn(10); {
			case op < 6: // append, sometimes over existing entries
				first := want.last() + 1
				if want.last() > want.base && rng.Intn(4) == 0 {
					first = want.base + 1 + uint64(rng.Int63n(int64(want.last()-want.base)))
				}
				state.Term++
				es := testEntries(first, first+uint64(rng.Intn(6)), state.Term)
				must(t, s.Append(es))
				want.append(es)
			case op == 6 && want.last() > want.base:
				i := want.base + 1 + uint64(rng.Int63n(int64(want.last()-want.base)))
				term, _ := want.term(i)
				must(t, s.Compact(i, term))
				want.compact(i)
			case op == 7 && rng.Intn(3) == 0:
				i := want.last() + uint64(rng.Intn(5))
				must(t, s.Reset(i, state.Term))
				want = memLog{base: i, baseTerm: state.Term}
			case op == 8:
				state.Vote, state.Joined = fmt.Sprint(rng.Intn(9)), rng.Intn(2) == 0
				must(t, s.SaveState(state))
			case op == 9:
				s.Close()
				s, st = openStorage(t, dir, 200)
				if st.New || st.Base != want.base || st.BaseTerm != want.baseTerm || !sameEntries(st.Entries, want.entries) {
					t.Fatalf("seed %d: reopened with (%d/%d] %v\nwant (%d/%d] %v", seed, st.Base, st.BaseTerm, st.Entries, want.base, want.baseTerm, want.entries)
				}
				if got := st.State; got.Vote != state.Vote || got.Joined != state.Joined {
					t.Fatalf("seed %d: state %+v, want %+v", seed, got, state)
				}
			}
		}
	}
}

// Wherever a crash cuts off the last write, the entries before it survive, and the
// node still counts as a member.
func TestStorage_CrashDuringAppend(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, _ := openStorage(t, dir, 1<<20)
	must(t, s.SaveState(State{Term: 2, Joined: true}))
	must(t, s.Append(testEntries(1, 3, 1)))
	before := s.Bytes()
	must(t, s.Append(testEntries(3, 5, 2))) // replaces entry 3
	path := s.segmentPath(0)
	s.Close()
	full, err := os.ReadFile(path)
	must(t, err)

	for size := before; size <= int64(len(full)); size++ {
		must(t, os.WriteFile(path, full[:size], 0644))
		s, st := openStorage(t, dir, 1<<20)
		whole := int(size-before) / (recordHeader + 3)
		want := testEntries(1, 3, 1)
		if whole > 0 {
			want = append(want[:2], testEntries(3, 2+uint64(whole), 2)...)
		}
		if !sameEntries(st.Entries, want) || !st.State.Joined {
			t.Fatalf("cut at %d of %d: %v joined=%v, want %v", size, len(full), st.Entries, st.State.Joined, want)
		}
		// The log must be writable again, and what is written must survive.
		more := testEntries(uint64(len(want))+1, uint64(len(want))+2, 3)
		must(t, s.Append(more))
		s.Close()
		if _, st := openStorage(t, dir, 1<<20); !sameEntries(st.Entries, append(want, more...)) {
			t.Fatalf("cut at %d: after another append: %v", size, st.Entries)
		}
	}
}

// Damage to entries that were confirmed must never go unnoticed.
func TestStorage_Corruption(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	s, _ := openStorage(t, src, 150)
	must(t, s.SaveState(State{Term: 1, Joined: true}))
	all := testEntries(1, 12, 1)
	for i := range all {
		must(t, s.Append(all[i:i+1]))
	}
	if len(s.segments) < 3 {
		t.Fatalf("setup: %d segments", len(s.segments))
	}
	newest := s.segments[len(s.segments)-1]
	s.Close()

	check := func(what string, damage func(dir string), mayPassAsTorn bool) {
		dir := t.TempDir()
		must(t, os.CopyFS(dir, os.DirFS(src)))
		damage(dir)
		s, st := openStorage(t, dir, 150)
		n := len(st.Entries)
		if n >= len(all) || !sameEntries(st.Entries, all[:n]) {
			t.Fatalf("%s: got %v", what, st.Entries)
		}
		if st.State.Joined && !(mayPassAsTorn && n == len(all)-1) {
			t.Fatalf("%s: %d of %d entries left, but the node still counts as a member", what, n, len(all))
		}
		must(t, s.Append(testEntries(uint64(n)+1, uint64(n)+1, 2)))
		s.Close()
		if _, again := openStorage(t, dir, 150); len(again.Entries) != n+1 || again.State.Joined != st.State.Joined {
			t.Fatalf("%s: after a restart: %d entries, joined=%v", what, len(again.Entries), again.State.Joined)
		}
	}
	files, _ := filepath.Glob(filepath.Join(src, "*.log"))
	for _, f := range files {
		name := filepath.Base(f)
		raw, err := os.ReadFile(f)
		must(t, err)
		// Damage to the very last entry looks like an unfinished write.
		isNewest := name == filepath.Base(s.segmentPath(newest.num))
		lastRecord := len(raw) - recordHeader - len(all[len(all)-1].Data)
		for at := range raw {
			check(fmt.Sprintf("%s flipped at %d", name, at), func(dir string) {
				bad := append([]byte(nil), raw...)
				bad[at] ^= 0x10
				must(t, os.WriteFile(filepath.Join(dir, name), bad, 0644))
			}, isNewest && at >= lastRecord)
		}
		if !isNewest {
			check(name+" missing", func(dir string) { must(t, os.Remove(filepath.Join(dir, name))) }, false)
		}
	}
}

func TestStorage_CorruptMetaStartsOver(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "raft")
	s, _ := openStorage(t, dir, 1<<20)
	must(t, s.SaveState(State{Term: 1, Joined: true}))
	must(t, s.Append(testEntries(1, 3, 1)))
	s.Close()
	must(t, os.WriteFile(filepath.Join(dir, metaName), []byte("{"), 0644))
	_, st := openStorage(t, dir, 1<<20)
	if !st.New || st.State.Joined || len(st.Entries) != 0 {
		t.Errorf("got %+v, want a new storage", st)
	}
	if kept, _ := filepath.Glob(filepath.Join(dir+corruptSuffix, "*.log")); len(kept) != 1 {
		t.Error("the unreadable files were not kept")
	}
}

func TestStorage_CompactFreesSpace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, _ := openStorage(t, dir, 300)
	must(t, s.SaveState(State{Term: 1, Joined: true}))
	for i := range uint64(100) {
		must(t, s.Append(testEntries(i+1, i+1, 1)))
	}
	before := s.Bytes()
	if !s.Frees(90) || s.Frees(1) {
		t.Error("Frees is wrong")
	}
	must(t, s.Compact(90, 1))
	if s.Bytes() > before/4 {
		t.Errorf("%d bytes left of %d", s.Bytes(), before)
	}
	files, _ := os.ReadDir(dir)
	logs := 0
	for _, f := range files {
		if strings.HasSuffix(f.Name(), ".log") {
			logs++
		}
	}
	if logs != len(s.segments) {
		t.Errorf("%d files for %d segments", logs, len(s.segments))
	}
}

// After a failed write, the same entries can be written again.
func TestStorage_AppendAfterError(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, _ := openStorage(t, dir, 1<<20)
	must(t, s.SaveState(State{Term: 1, Joined: true}))
	must(t, s.Append(testEntries(1, 2, 1)))
	// Half a record gets written, then the disk fails.
	_, err := s.file.Write([]byte("half a record"))
	must(t, err)
	must(t, s.file.Close())
	if err := s.Append(testEntries(3, 4, 1)); err == nil {
		t.Fatal("writing to a closed file succeeded")
	}
	must(t, s.Append(testEntries(3, 4, 1)))
	s.Close()
	if _, st := openStorage(t, dir, 1<<20); !sameEntries(st.Entries, testEntries(1, 4, 1)) || !st.State.Joined {
		t.Errorf("got %v, joined=%v", st.Entries, st.State.Joined)
	}
}
