package storageengine

import (
	"fmt"
	"maps"
	"math/rand/v2"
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

// Applying Since(n) to a copy taken at n must give the same data as the source,
// for every n that is still covered, through flushes, compactions and restarts.
func TestView_SinceBringsCopyUpToDate(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	states := []map[string]string{{}} // states[n] is the data at seq n
	record := func() {
		m := map[string]string{}
		if err := e.Scan(func(k string, v []byte) error { m[k] = string(v); return nil }); err != nil {
			t.Fatal(err)
		}
		states = append(states, m)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 1; i <= 80; i++ {
		k := fmt.Sprint("k", rng.IntN(12))
		if _, err := e.Get(k); err == nil && rng.IntN(3) == 0 {
			if err := e.Delete(k); err != nil {
				t.Fatal(err)
			}
		} else {
			mustPut(t, e, k, fmt.Sprint(i))
		}
		record()
		switch {
		case i == 20:
			toL1(t, e) // prunes tombstones
		case i%15 == 0:
			if err := e.flush(); err != nil {
				t.Fatal(err)
			}
		}
	}

	for name, e := range map[string]*StorageEngine{"live": e, "reopened": openTest(t, dir)} {
		covered := 0
		for n, state := range states {
			v, err := e.NewView()
			if err != nil {
				t.Fatal(err)
			}
			entries, ok, err := v.Since(uint64(n), 1<<20)
			v.Close()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				continue
			}
			covered++
			got, prev := maps.Clone(state), uint64(n)
			for _, en := range entries {
				if en.Seq <= prev {
					t.Fatalf("%s: seq %d after %d", name, en.Seq, prev)
				}
				prev = en.Seq
				if en.Tombstone {
					delete(got, en.Key)
				} else {
					got[en.Key] = string(en.Value)
				}
			}
			if prev != v.LastSeq() {
				t.Errorf("%s: Since(%d) ends at %d, want %d", name, n, prev, v.LastSeq())
			}
			if !maps.Equal(got, states[len(states)-1]) {
				t.Errorf("%s: data at %d plus Since(%d) = %v, want %v", name, n, n, got, states[len(states)-1])
			}
		}
		if covered < 60 || covered == len(states) { // seq 20 on, but not the pruned start
			t.Errorf("%s: Since covered %d of %d starting points, want at least 60 but not all", name, covered, len(states))
		}
	}
}

func TestView_SinceHonoursSizeLimit(t *testing.T) {
	e := openTest(t, t.TempDir())
	mustPut(t, e, "a", "12345")
	mustPut(t, e, "b", "12345")
	for limit, want := range map[int]bool{11: false, 12: true} {
		v, err := e.NewView()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := v.Since(0, limit); err != nil || ok != want {
			t.Errorf("limit %d: ok = %v, err = %v; want %v", limit, ok, err, want)
		}
		v.Close()
	}
}

func TestTerm_SurvivesRestartAndFlush(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	if err := e.SetTerm("t1"); err != nil {
		t.Fatal(err)
	}
	mustPut(t, e, "k", "v")
	toL1(t, e)
	if got := openTest(t, dir).Term(); got != "t1" {
		t.Errorf("Term after restart = %q, want t1", got)
	}
}
