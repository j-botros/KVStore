package storageengine

import (
	"errors"
	"testing"
)

func TestApply_WritesAtGivenSeqs(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	if got := e.LastSeq(); got != 0 {
		t.Fatalf("LastSeq on an empty engine = %d, want 0", got)
	}
	err := e.Apply([]Entry{
		{Seq: 3, Key: "a", Value: []byte("1")},
		{Seq: 4, Key: "b", Value: []byte("2")},
		{Seq: 9, Key: "a", Tombstone: true}, // a gap is allowed
		{Seq: 10, Key: "absent", Tombstone: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []*StorageEngine{e, openTest(t, dir)} { // also after a restart
		assertAbsent(t, e, "a")
		assertValue(t, e, "b", "2")
		if got := e.LastSeq(); got != 10 {
			t.Errorf("LastSeq = %d, want 10", got)
		}
		if st := e.Stats(); st.KeysTotal != 1 || st.DataBytes != 2 {
			t.Errorf("stats = %d keys, %d bytes; want 1, 2", st.KeysTotal, st.DataBytes)
		}
	}
	mustPut(t, e, "c", "3")
	if got := e.LastSeq(); got != 11 {
		t.Errorf("LastSeq after Put = %d, want 11", got)
	}
}

// A batch with bad sequence numbers must be refused as a whole.
func TestApply_RejectsSeqsThatDoNotIncrease(t *testing.T) {
	e := openTest(t, t.TempDir())
	mustPut(t, e, "k", "v") // seq 1
	for name, seqs := range map[string][]uint64{"already used": {1}, "repeated": {2, 2}, "backwards": {3, 2}} {
		var batch []Entry
		for _, s := range seqs {
			batch = append(batch, Entry{Seq: s, Key: "new", Value: []byte("x")})
		}
		if err := e.Apply(batch); !errors.Is(err, ErrBadSeq) {
			t.Errorf("%s: err = %v, want ErrBadSeq", name, err)
		}
	}
	assertAbsent(t, e, "new")
	if got := e.LastSeq(); got != 1 {
		t.Errorf("LastSeq = %d, want 1", got)
	}
}
