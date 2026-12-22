package storageengine

import (
	"fmt"
	"testing"
	"time"
)

func readLive(t *testing.T, v *View) map[string]Entry {
	t.Helper()
	got, prev := map[string]Entry{}, ""
	err := v.Live(func(en Entry) error {
		if len(got) > 0 && en.Key <= prev {
			t.Errorf("key %q came after %q", en.Key, prev)
		}
		got[en.Key], prev = en, en.Key
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A view merges every layer, and later writes, flushes and compactions neither
// wait for it nor change it.
func TestView_IsConsistentAndDoesNotBlockWrites(t *testing.T) {
	e := openTest(t, t.TempDir())
	mustPut(t, e, "deleted", "x") // 1
	mustPut(t, e, "l1", "1")      // 2
	mustPut(t, e, "both", "old")  // 3
	toL1(t, e)
	mustPut(t, e, "both", "new")                // 4
	if err := e.Delete("deleted"); err != nil { // 5
		t.Fatal(err)
	}
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "mem", "1") // 6

	v, err := e.NewView()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		mustPut(t, e, "both", "later")
		mustPut(t, e, "added", "later")
		if err := e.Delete("mem"); err != nil {
			t.Error(err)
		}
		toL1(t, e) // deletes the files the view reads
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("writes blocked while a view was open")
	}

	want := map[string]Entry{
		"l1":   {Seq: 2, Value: []byte("1")},
		"both": {Seq: 4, Value: []byte("new")},
		"mem":  {Seq: 6, Value: []byte("1")},
	}
	got := readLive(t, v)
	if len(got) != len(want) || v.LastSeq() != 6 {
		t.Errorf("view holds %v at seq %d, want %v at 6", got, v.LastSeq(), want)
	}
	for k, w := range want {
		if g := got[k]; g.Seq != w.Seq || string(g.Value) != string(w.Value) {
			t.Errorf("%s = %d %q, want %d %q", k, g.Seq, g.Value, w.Seq, w.Value)
		}
	}
}

// Views taken under constant writes must each show exactly the writes up to their
// sequence number.
func TestView_MatchesItsSeq_Stress(t *testing.T) {
	e := openTest(t, t.TempDir())
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; ; i++ { // write i has seq i, so key i%7 holds the latest such i
			select {
			case <-stop:
				return
			default:
				mustPut(t, e, fmt.Sprint(i%7), fmt.Sprint(i))
			}
		}
	}()
	for n := 0; n < 30; n++ {
		v, err := e.NewView()
		if err != nil {
			t.Fatal(err)
		}
		last := v.LastSeq()
		for k, en := range readLive(t, v) {
			if fmt.Sprint(en.Seq) != string(en.Value) || en.Seq > last || en.Seq+7 <= last {
				t.Errorf("view at seq %d: key %s = %q at seq %d", last, k, en.Value, en.Seq)
			}
		}
		v.Close()
	}
	close(stop)
	<-done
	waitQuiet(t, e, 30*time.Second)
}
