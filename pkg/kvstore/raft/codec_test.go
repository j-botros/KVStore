package raft

import (
	"reflect"
	"testing"
)

func codecSamples() []Message {
	return []Message{
		{Type: MsgAppend, From: "n0", To: "node-with-a-long-name", Term: 1 << 60, Index: 7, LogTerm: 3, Commit: 6, Round: 300,
			Entries: []Entry{{Index: 8, Term: 3}, {Index: 9, Term: 1 << 60, Data: []byte{0, 255, 128}}}},
		{Type: MsgAppendResp, From: "a", To: "b", Term: 2, Index: 5, Hint: 4, Reject: true, Blank: true},
		{Type: MsgHeartbeat, From: "a", To: "b", Term: 2, Admit: true},
		{Type: MsgVote, From: "a", To: "b", Term: 2, Force: true, Repair: true},
	}
}

func TestCodec_RoundTrip(t *testing.T) {
	want := codecSamples()
	b := EncodeMessages(want)
	got, err := DecodeMessages(b)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, %v\nwant %+v", got, err, want)
	}
	size := 0
	for _, m := range want {
		size += m.Size()
	}
	if size < len(b) {
		t.Errorf("Size adds up to %d for %d bytes", size, len(b))
	}
	// Every field must be covered above, also ones that are added later.
	v := reflect.New(reflect.TypeFor[Message]()).Elem()
	for _, m := range want {
		for i := range v.NumField() {
			if f := reflect.ValueOf(m).Field(i); !f.IsZero() {
				v.Field(i).Set(f)
			}
		}
	}
	for i := range v.NumField() {
		if v.Field(i).IsZero() {
			t.Errorf("no sample sets %s", v.Type().Field(i).Name)
		}
	}
}

func FuzzDecodeMessages(f *testing.F) {
	f.Add(EncodeMessages(codecSamples()))
	f.Fuzz(func(t *testing.T, b []byte) {
		ms, err := DecodeMessages(b)
		if err != nil {
			return
		}
		again, err := DecodeMessages(EncodeMessages(ms))
		if err != nil || !reflect.DeepEqual(ms, again) {
			t.Fatalf("%+v became %+v, %v", ms, again, err)
		}
	})
}
