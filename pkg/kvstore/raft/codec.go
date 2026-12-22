package raft

import (
	"encoding/binary"
	"errors"
)

// ErrBadMessage means that bytes from another node are not a list of messages.
var ErrBadMessage = errors.New("raft: malformed message")

const (
	flagReject = 1 << iota
	flagBlank
	flagRepair
	flagAdmit
	flagForce
)

// EncodeMessages packs messages for sending.
func EncodeMessages(ms []Message) []byte {
	size := 0
	for _, m := range ms {
		size += m.Size()
	}
	b := make([]byte, 0, size)
	for _, m := range ms {
		flags := byte(0)
		for i, set := range []bool{m.Reject, m.Blank, m.Repair, m.Admit, m.Force} {
			if set {
				flags |= 1 << i
			}
		}
		b = append(b, byte(m.Type), flags)
		b = appendBytes(b, []byte(m.From))
		b = appendBytes(b, []byte(m.To))
		for _, v := range []uint64{m.Term, m.Index, m.LogTerm, m.Commit, m.Hint, m.Round, uint64(len(m.Entries))} {
			b = binary.AppendUvarint(b, v)
		}
		for _, e := range m.Entries {
			b = binary.AppendUvarint(b, e.Index)
			b = binary.AppendUvarint(b, e.Term)
			b = appendBytes(b, e.Data)
		}
	}
	return b
}

// Size returns roughly how many bytes the encoded message takes, and never less.
func (m Message) Size() int {
	n := 2 + 9*binary.MaxVarintLen64 + len(m.From) + len(m.To)
	for _, e := range m.Entries {
		n += 3*binary.MaxVarintLen64 + len(e.Data)
	}
	return n
}

// DecodeMessages undoes EncodeMessages. The messages refer to b.
func DecodeMessages(b []byte) ([]Message, error) {
	d := decoder{b: b}
	var ms []Message
	for len(d.b) > 0 && !d.bad {
		var m Message
		m.Type = MsgType(d.byte())
		flags := d.byte()
		m.Reject, m.Blank, m.Repair = flags&flagReject != 0, flags&flagBlank != 0, flags&flagRepair != 0
		m.Admit, m.Force = flags&flagAdmit != 0, flags&flagForce != 0
		m.From, m.To = string(d.bytes()), string(d.bytes())
		for _, v := range []*uint64{&m.Term, &m.Index, &m.LogTerm, &m.Commit, &m.Hint, &m.Round} {
			*v = d.uvarint()
		}
		for n := d.uvarint(); n > 0 && !d.bad; n-- {
			m.Entries = append(m.Entries, Entry{Index: d.uvarint(), Term: d.uvarint(), Data: d.bytes()})
		}
		for i, e := range m.Entries {
			d.bad = d.bad || e.Index != m.Index+uint64(i)+1
		}
		ms = append(ms, m)
	}
	if d.bad {
		return nil, ErrBadMessage
	}
	return ms, nil
}

func appendBytes(b, data []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(data))), data...)
}

// decoder reads values until something does not fit, and only zeros after that.
type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) byte() byte {
	if len(d.b) == 0 {
		d.bad = true
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.bad, d.b = true, nil
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.bad, d.b = true, nil
	}
	if d.bad || n == 0 {
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}
