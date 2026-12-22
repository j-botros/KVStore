package raft

import "fmt"

// memLog holds the part of the log that has not been compacted. The entry at base
// and all before it are committed and part of the state machine.
type memLog struct {
	base, baseTerm uint64
	entries        []Entry
	stable         uint64 // last index known to be on disk
}

func (l *memLog) last() uint64 { return l.base + uint64(len(l.entries)) }

// term returns the term of the entry at index i, or false if it is not known.
func (l *memLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.base:
		return l.baseTerm, true
	case i < l.base || i > l.last():
		return 0, false
	}
	return l.entries[i-l.base-1].Term, true
}

func (l *memLog) lastTerm() uint64 {
	t, _ := l.term(l.last())
	return t
}

func (l *memLog) matches(i, term uint64) bool {
	t, ok := l.term(i)
	return ok && t == term
}

// slice returns the entries from index from up to index to, both included, but
// stops once they exceed maxBytes. It returns at least one if there is any.
func (l *memLog) slice(from, to uint64, maxBytes int) []Entry {
	if from <= l.base {
		panic(fmt.Sprintf("raft: entry %d was compacted, up to %d", from, l.base))
	}
	if from > to {
		return nil
	}
	es := l.entries[from-l.base-1 : to-l.base]
	size := 0
	for i, e := range es {
		if size += len(e.Data); size > maxBytes && i > 0 {
			es = es[:i]
			break
		}
	}
	return es[:len(es):len(es)] // appending to it must not write into the log
}

// append adds entries that follow the entry before the first of them. Entries
// that conflict are replaced, together with all after them.
func (l *memLog) append(es []Entry) {
	for i, e := range es {
		if l.matches(e.Index, e.Term) {
			continue
		}
		if e.Index <= l.last() { // copy, because messages may still refer to the old ones
			l.entries = append([]Entry(nil), l.entries[:e.Index-l.base-1]...)
			l.stable = min(l.stable, e.Index-1)
		}
		l.entries = append(l.entries, es[i:]...)
		return
	}
}

// compact drops the entries up to index i.
func (l *memLog) compact(i uint64) {
	if i <= l.base {
		return
	}
	t, ok := l.term(i)
	if !ok {
		panic(fmt.Sprintf("raft: cannot compact to %d, the log ends at %d", i, l.last()))
	}
	l.entries = append([]Entry(nil), l.entries[i-l.base:]...) // let go of the old array
	l.base, l.baseTerm = i, t
}

// restore makes the log start after a snapshot. Entries after it are kept if the
// log agrees with the snapshot.
func (l *memLog) restore(i, term uint64) {
	if l.matches(i, term) {
		l.compact(i)
	} else {
		*l = memLog{base: i, baseTerm: term}
	}
	l.stable = max(l.stable, i)
}
