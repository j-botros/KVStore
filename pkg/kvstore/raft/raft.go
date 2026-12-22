// Package raft keeps copies of a log identical on a group of nodes, so that they
// can elect a new leader when one fails without losing committed entries.
//
// It follows the Raft paper (Ongaro and Ousterhout, 2014) with these additions:
//   - Pre-votes: a node that was cut off cannot disturb the group when it returns.
//   - A leader that cannot reach a quorum steps down.
//   - Leadership can be handed to a chosen node.
//   - A node whose disk was wiped may come back under its old name. See quorum.
//
// Raft itself does no I/O and has no clock or goroutines. The caller feeds it
// messages and ticks, and does what Ready says. The same input always gives the
// same result, which is what lets the tests simulate thousands of failures.
package raft

import (
	"errors"
	"fmt"
	"slices"
)

var (
	ErrNotLeader = errors.New("raft: this node is not the leader")
	ErrBusy      = errors.New("raft: too many entries are waiting to be committed")
)

// Config describes one node of a group.
type Config struct {
	ID        string
	Members   []string // all nodes of the group, this one included
	Preferred string   // the node that should lead when it can, or ""

	// In ticks. A follower that hears nothing for ElectionTicks to twice that starts
	// an election. A leader sends heartbeats on every tick.
	ElectionTicks int
	// RebalanceTicks is how long the preferred node must keep up before it is handed
	// the leadership. 0 disables that.
	RebalanceTicks int

	MaxAppendBytes  int // per message; a larger entry travels alone
	MaxInflight     int // messages sent to a follower but not answered
	MaxPendingBytes int // proposals not committed yet
	Rand            func(n int) int
	State           State
	Base, BaseTerm  uint64  // where the stored log starts
	Entries         []Entry // the stored log
	Applied         uint64  // last entry in the state machine; at least Base
}

// Ready is work for the caller, to be done in the order of the fields.
type Ready struct {
	Messages  []Message // send now, even before the disk is written
	State     *State    // write to disk if not nil
	Entries   []Entry   // write to disk, replacing any stored entry from the first one on
	AfterSync []Message // send once the above is durable
	Committed []Entry   // apply to the state machine
	Snapshot  *Message  // fetch a snapshot from its sender, then call Restored
}

type role uint8

const (
	follower role = iota
	preCandidate
	candidate
	leader
)

// Raft is one node's view of the group. It is not safe for concurrent use.
type Raft struct {
	cfg   Config
	log   memLog
	state State
	role  role

	lead    string // the current leader, or ""
	commit  uint64
	applied uint64
	seen    uint64 // newest commit index heard of, which may be ahead of commit

	elapsed int // ticks since the last sign of a leader, or since the last quorum check
	timeout int // elapsed ticks that start an election

	votes map[string]vote

	// Used by the leader.
	peers     map[string]*peer
	round     uint64    // the current heartbeat round
	checked   uint64    // the round at the last quorum check
	settled   [2]uint64 // the commit index at the last quorum check, and at the one before
	pending   int       // bytes of uncommitted entries
	target    string    // the node leadership is being handed to
	targetAge int

	// Collected for the next Ready.
	msgs, afterSync []Message
	stateChanged    bool
	snapshot        *Message
}

type vote struct{ granted, blank bool }

// peer is what a leader knows about another node.
type peer struct {
	match uint64 // the newest entry known to be on its disk
	next  uint64 // the next entry to send
	mode  peerMode
	// inflight holds the last index of each append that was not answered yet.
	inflight []uint64
	waiting  bool   // probing: an append is on its way
	snapAge  int    // ticks since MsgSnapshot was sent
	round    uint64 // newest heartbeat round it answered
	blank    bool   // it has not joined
	joinFrom uint64 // blank: the first round that started after this became known
	steady   int    // ticks it has kept up without a break
}

type peerMode uint8

const (
	probing     peerMode = iota // looking for the last matching entry, one append at a time
	streaming                   // sending ahead without waiting for answers
	snapshoting                 // waiting for it to install a snapshot
)

// New returns a node that starts as a follower with the stored state and log.
func New(cfg Config) *Raft {
	r := &Raft{
		cfg:     cfg,
		log:     memLog{base: cfg.Base, baseTerm: cfg.BaseTerm, entries: cfg.Entries},
		state:   cfg.State,
		commit:  max(cfg.Base, cfg.Applied),
		applied: max(cfg.Base, cfg.Applied),
	}
	r.log.stable = r.log.last()
	if r.applied > r.log.last() {
		panic(fmt.Sprintf("raft: entry %d is applied but the log ends at %d", r.applied, r.log.last()))
	}
	r.state.Term = max(r.state.Term, r.log.lastTerm())
	r.resetTimer()
	if len(cfg.Members) == 1 {
		r.timeout = 1 // no one to wait for
	} else if cfg.ID == cfg.Preferred { // so that it usually wins the first election
		r.timeout = max(1, cfg.ElectionTicks/4+cfg.Rand(max(1, cfg.ElectionTicks/4)))
	}
	return r
}

/* ====================================================================================
	STATUS
==================================================================================== */

// Leader returns the current leader as far as this node knows, or "".
func (r *Raft) Leader() string { return r.lead }

// IsLeader reports whether this node leads the group.
func (r *Raft) IsLeader() bool { return r.role == leader }

// Term returns the current term.
func (r *Raft) Term() uint64 { return r.state.Term }

// Joined reports whether this node counts as a full member. See quorum.
func (r *Raft) Joined() bool { return r.state.Joined }

// Commit returns the last entry this node knows to be committed.
func (r *Raft) Commit() uint64 { return r.commit }

// Applied returns the last entry handed out in Ready.Committed.
func (r *Raft) Applied() uint64 { return r.applied }

// LastIndex returns the index of the newest entry in the log.
func (r *Raft) LastIndex() uint64 { return r.log.last() }

// EntryTerm returns the term of an entry, or false if it was compacted.
func (r *Raft) EntryTerm(i uint64) (uint64, bool) { return r.log.term(i) }

// CaughtUp reports whether the state machine holds everything this node knows to be
// committed, and a leader has told it what that is.
func (r *Raft) CaughtUp() bool {
	return r.state.Joined && !r.state.Repair && r.lead != "" && r.applied >= max(r.commit, r.seen) &&
		(r.role != leader || r.log.matches(r.commit, r.state.Term))
}

// Repairing reports whether the state machine cannot be trusted. See State.Repair.
func (r *Raft) Repairing() bool { return r.state.Repair }

// Lag returns how many committed entries the state machine lacks, as far as this
// node knows.
func (r *Raft) Lag() uint64 { return max(r.commit, r.seen) - min(r.applied, max(r.commit, r.seen)) }

// Floor returns, on the leader, the last entry that every node in touch has. Entries
// after it may still have to be sent.
func (r *Raft) Floor() uint64 {
	floor := r.log.last()
	for _, p := range r.peers {
		if p.round+uint64(r.cfg.ElectionTicks) > r.round {
			floor = min(floor, p.match)
		}
	}
	return floor
}

// Behind returns, on the leader, how many entries each other node still lacks.
func (r *Raft) Behind() map[string]uint64 {
	if r.role != leader {
		return nil
	}
	out := make(map[string]uint64, len(r.peers))
	for id, p := range r.peers {
		out[id] = r.log.last() - p.match
	}
	return out
}

// Transferring reports whether leadership is being handed over right now.
func (r *Raft) Transferring() bool { return r.target != "" }

/* ====================================================================================
	QUORUM
==================================================================================== */

// quorum returns the highest value that a quorum of the group has reached. get
// returns a member's value, and whether that member has joined.
//
// Raft counts on nodes keeping their promises, but a node that lost its disk has
// forgotten its votes and the entries it confirmed. Counting it like the others
// could elect a leader that lacks a committed entry. So a node only counts towards
// a majority once it has joined, which it does by catching up with a leader.
//
// There is a second way: all members have reached the value. Then nothing that any
// of them remembers can be missed. This is how a new group starts, where no one
// has joined yet, and how a group goes on that lost most of its disks.
func (r *Raft) quorum(get func(id string) (value uint64, joined bool)) uint64 {
	var joined []uint64
	lowest := ^uint64(0)
	for _, id := range r.cfg.Members {
		v, ok := get(id)
		lowest = min(lowest, v)
		if ok {
			joined = append(joined, v)
		}
	}
	need := len(r.cfg.Members)/2 + 1
	if len(joined) < need {
		return lowest
	}
	slices.Sort(joined)
	return max(lowest, joined[len(joined)-need])
}

/* ====================================================================================
	INPUT
==================================================================================== */

// Tick tells the node that one unit of time has passed.
func (r *Raft) Tick() {
	r.elapsed++
	if r.role != leader {
		if r.elapsed >= r.timeout {
			r.campaign(preCandidate, false)
		}
		return
	}

	if r.elapsed >= r.cfg.ElectionTicks {
		r.elapsed = 0
		if r.confirmedRound() <= r.checked && len(r.cfg.Members) > 1 {
			r.becomeFollower(r.state.Term, "") // cut off: someone else may lead already
			return
		}
		r.checked, r.settled = r.round, [2]uint64{r.commit, r.settled[0]}
	}
	if r.target != "" {
		if r.targetAge++; r.targetAge >= r.cfg.ElectionTicks {
			r.target = "" // it did not take over; carry on
		}
	}
	r.round++
	for _, id := range r.cfg.Members {
		if id != r.cfg.ID {
			r.tickPeer(id, r.peers[id])
		}
	}
}

func (r *Raft) tickPeer(id string, p *peer) {
	r.sendHeartbeat(id, p)
	if p.mode == snapshoting {
		if p.snapAge++; p.snapAge >= r.cfg.ElectionTicks {
			r.sendSnapshot(id, p) // the first request, or the transfer, may have failed
		}
	}

	// Under load a healthy follower always lacks the latest entries, so compare with
	// what was committed a moment ago.
	if !p.blank && p.round+uint64(r.cfg.ElectionTicks) > r.round && p.match >= r.settled[1] {
		p.steady++
	} else {
		p.steady = 0
	}
	if id == r.cfg.Preferred && r.cfg.RebalanceTicks > 0 && p.steady >= r.cfg.RebalanceTicks {
		p.steady = 0
		_ = r.Transfer(id)
	}
}

// Propose appends entries to the log and returns the index of the first one. They
// are committed when they appear in Ready.Committed with the current term. An
// entry with that index and another term means they were dropped.
func (r *Raft) Propose(data ...[]byte) (uint64, error) {
	if r.role != leader || r.target != "" {
		return 0, ErrNotLeader
	}
	if r.pending > r.cfg.MaxPendingBytes {
		return 0, ErrBusy
	}
	first := r.log.last() + 1
	r.appendOwn(data...)
	return first, nil
}

func (r *Raft) appendOwn(data ...[]byte) {
	es := make([]Entry, len(data))
	for i, d := range data {
		es[i] = Entry{Index: r.log.last() + 1 + uint64(i), Term: r.state.Term, Data: d}
		r.pending += len(d)
	}
	r.log.append(es)
	r.broadcast()
}

// Transfer hands leadership to another node. It fails if that node cannot take it.
// Until it is done, or has failed for ElectionTicks, proposals are refused.
func (r *Raft) Transfer(to string) error {
	p := r.peers[to]
	if r.role != leader || p == nil {
		return ErrNotLeader
	}
	if p.blank || p.mode == snapshoting {
		return fmt.Errorf("raft: %s has not caught up", to)
	}
	r.target, r.targetAge = to, 0
	r.finishTransfer(to, p)
	return nil
}

// TransferAny hands leadership to the node that has caught up furthest. It reports
// whether there is one.
func (r *Raft) TransferAny() bool {
	best := ""
	for _, id := range r.cfg.Members {
		p := r.peers[id]
		if r.role != leader || id == r.cfg.ID || p.blank || p.mode == snapshoting ||
			p.round+uint64(r.cfg.ElectionTicks)/2 < r.round {
			continue
		}
		if best == "" || p.match > r.peers[best].match {
			best = id
		}
	}
	return best != "" && r.Transfer(best) == nil
}

func (r *Raft) finishTransfer(id string, p *peer) {
	if r.target == id && p.match == r.log.last() {
		r.send(Message{Type: MsgTimeoutNow, To: id})
	}
}

// Unreachable reports that messages to a node were lost, so entries sent ahead
// have to be sent again.
func (r *Raft) Unreachable(id string) {
	if p := r.peers[id]; r.role == leader && p != nil && p.mode == streaming {
		p.probe(p.match + 1)
	}
}

// Restored reports that the state machine now holds a snapshot that ends at the
// given entry, and that the log on disk was restored to match. It returns false,
// and changes nothing, if this node no longer needs it. Ask NeedsSnapshot first.
func (r *Raft) Restored(index, term uint64) bool {
	if !r.NeedsSnapshot(index) {
		return false
	}
	r.log.restore(index, term)
	r.commit, r.applied = index, index
	if r.state.Repair {
		r.state.Repair = false
		r.stateChanged = true
	}
	if r.lead != "" {
		r.reply(Message{Type: MsgAppendResp, To: r.lead, Index: index})
	}
	return true
}

// NeedsSnapshot reports whether a snapshot that ends at index is of use.
func (r *Raft) NeedsSnapshot(index uint64) bool {
	return r.role != leader && (r.state.Repair || index > r.commit)
}

// Compact drops the entries up to index from memory. They must have been applied.
func (r *Raft) Compact(index uint64) { r.log.compact(min(index, r.applied)) }

// Step handles a message from another node.
func (r *Raft) Step(m Message) {
	if !slices.Contains(r.cfg.Members, m.From) || m.From == r.cfg.ID {
		return
	}

	switch {
	case m.Term > r.state.Term:
		switch m.Type {
		case MsgPreVote, MsgVote:
			// A leader is alive: its followers do not elect another one, unless it
			// asked for that itself.
			if r.lead != "" && r.elapsed < r.cfg.ElectionTicks && !m.Force {
				return
			}
			if m.Type == MsgVote {
				r.becomeFollower(m.Term, "")
			}
		case MsgPreVoteResp:
			if m.Reject { // a granted one repeats the term that was asked for
				r.becomeFollower(m.Term, "")
			}
		case MsgAppend, MsgHeartbeat, MsgSnapshot:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, "")
		}
	case m.Term < r.state.Term:
		switch m.Type {
		case MsgAppend, MsgHeartbeat, MsgSnapshot:
			// Tell an outdated leader about the new term, or it would keep this node
			// from being heard.
			r.reply(Message{Type: MsgHeartbeatResp, To: m.From})
		case MsgPreVote:
			r.reply(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVote(m)
	case MsgPreVoteResp, MsgVoteResp:
		r.handleVoteResp(m)
	case MsgAppend, MsgHeartbeat, MsgSnapshot:
		if r.role == leader {
			panic(fmt.Sprintf("raft: %s and %s both lead term %d", r.cfg.ID, m.From, m.Term))
		}
		if r.role != follower || r.lead != m.From {
			r.becomeFollower(m.Term, m.From)
		}
		r.elapsed = 0
		r.seen = max(r.seen, m.Commit)
		if m.Type == MsgHeartbeat {
			r.seen = max(r.seen, m.Index)
		}
		switch m.Type {
		case MsgAppend:
			r.handleAppend(m)
		case MsgHeartbeat:
			r.handleHeartbeat(m)
		case MsgSnapshot:
			r.handleSnapshot(m)
		}
	case MsgAppendResp, MsgHeartbeatResp:
		if r.role == leader {
			r.handleResp(m, r.peers[m.From])
		}
	case MsgTimeoutNow:
		if m.From == r.lead && r.state.Joined {
			r.campaign(candidate, true)
		}
	}
}

/* ====================================================================================
	ELECTIONS
==================================================================================== */

func (r *Raft) resetTimer() {
	r.elapsed = 0
	r.timeout = r.cfg.ElectionTicks + r.cfg.Rand(r.cfg.ElectionTicks)
}

func (r *Raft) becomeFollower(term uint64, lead string) {
	if term > r.state.Term {
		r.state.Term, r.state.Vote = term, ""
		r.stateChanged = true
	}
	r.role, r.lead = follower, lead
	r.peers, r.votes, r.target, r.pending = nil, nil, "", 0
	r.resetTimer()
}

// campaign asks the others for their votes. A pre-candidate only asks whether it
// would win, and becomes a real candidate if so.
func (r *Raft) campaign(as role, force bool) {
	r.role, r.lead = as, ""
	r.votes = map[string]vote{r.cfg.ID: {true, !r.state.Joined}}
	r.resetTimer()

	m := Message{Type: MsgPreVote, Term: r.state.Term + 1}
	if as == candidate {
		r.state.Term++
		r.state.Vote = r.cfg.ID
		r.stateChanged = true
		m = Message{Type: MsgVote, Term: r.state.Term, Force: force}
	}
	m.Index, m.LogTerm = r.log.last(), r.log.lastTerm()
	for _, id := range r.cfg.Members {
		if id != r.cfg.ID {
			m.To = id
			r.reply(m) // the vote for itself must be on disk first
		}
	}
	r.countVotes()
}

func (r *Raft) handleVote(m Message) {
	resp := Message{Type: MsgVoteResp, To: m.From, Term: m.Term}
	free := r.lead == "" && (r.state.Vote == "" || r.state.Vote == m.From)
	if m.Type == MsgPreVote {
		resp.Type = MsgPreVoteResp
		free = m.Term > r.state.Term
	}

	upToDate := m.LogTerm > r.log.lastTerm() ||
		(m.LogTerm == r.log.lastTerm() && m.Index >= r.log.last())
	if m.Repair && !r.state.Repair && r.log.last() > 0 {
		upToDate = false // never prefer damaged data to sound data
	}

	resp.Reject = !free || !upToDate
	if resp.Reject {
		resp.Term = r.state.Term
	} else if m.Type == MsgVote {
		r.elapsed = 0
		if r.state.Vote != m.From {
			r.state.Vote = m.From
			r.stateChanged = true
		}
	}
	r.reply(resp)
}

func (r *Raft) handleVoteResp(m Message) {
	switch {
	case r.role == preCandidate && m.Type == MsgPreVoteResp && (m.Reject || m.Term == r.state.Term+1):
	case r.role == candidate && m.Type == MsgVoteResp:
	default:
		return // an answer to an earlier question
	}
	r.votes[m.From] = vote{!m.Reject, m.Blank}
	r.countVotes()
}

func (r *Raft) countVotes() {
	// tally returns 1 if the votes make a quorum when members that have not voted
	// are assumed to vote as given.
	tally := func(missing vote) uint64 {
		return r.quorum(func(id string) (uint64, bool) {
			v, ok := r.votes[id]
			if !ok {
				v = missing
			}
			if v.granted {
				return 1, !v.blank
			}
			return 0, !v.blank
		})
	}
	switch {
	case tally(vote{blank: true}) == 1:
		if r.role == preCandidate {
			r.campaign(candidate, false)
		} else {
			r.becomeLeader()
		}
	case tally(vote{granted: true}) == 0:
		r.becomeFollower(r.state.Term, "")
	}
}

func (r *Raft) becomeLeader() {
	r.role, r.lead = leader, r.cfg.ID
	r.votes, r.elapsed, r.round, r.checked, r.pending = nil, 0, 0, 0, 0
	r.settled = [2]uint64{r.commit, r.commit}
	if !r.state.Joined || r.state.Repair {
		// Whatever this node has is now what the group has.
		r.state.Joined, r.state.Repair = true, false
		r.stateChanged = true
	}
	r.snapshot = nil
	r.peers = make(map[string]*peer)
	for _, id := range r.cfg.Members {
		if id != r.cfg.ID {
			r.peers[id] = &peer{next: r.log.last() + 1}
		}
	}
	// Entries of earlier terms are only committed together with one of this term.
	r.appendOwn(nil)
}

/* ====================================================================================
	FOLLOWER
==================================================================================== */

func (r *Raft) handleAppend(m Message) {
	resp := Message{Type: MsgAppendResp, To: m.From, Index: m.Index, Round: m.Round}
	switch {
	case r.state.Repair:
		resp.Reject = true
	case m.Index < r.commit:
		resp.Index = r.commit // all of that is settled already
	case m.Index == r.commit || r.log.matches(m.Index, m.LogTerm): // committed entries always match
		for _, e := range m.Entries {
			if e.Index <= r.commit && !r.log.matches(e.Index, e.Term) {
				panic(fmt.Sprintf("raft: committed entry %d would change", e.Index))
			}
		}
		r.log.append(m.Entries)
		resp.Index = m.Index + uint64(len(m.Entries))
		r.commit = max(r.commit, min(m.Commit, resp.Index))
	default:
		resp.Reject = true
		resp.Hint = r.log.last()
		if t, ok := r.log.term(m.Index); ok {
			// Skip the whole conflicting term.
			resp.Hint = m.Index - 1
			for resp.Hint > r.commit && r.log.matches(resp.Hint, t) {
				resp.Hint--
			}
		}
	}
	r.reply(resp)
}

func (r *Raft) handleHeartbeat(m Message) {
	if !r.state.Repair {
		// A leader that has not noticed yet that this disk was wiped may name entries
		// that are gone.
		r.commit = max(r.commit, min(m.Commit, r.log.last()))
	}
	if m.Admit && !r.state.Joined && !r.state.Repair && r.log.matches(m.Index, m.LogTerm) {
		r.state.Joined, r.state.Vote = true, m.From
		r.stateChanged = true
	}
	r.reply(Message{Type: MsgHeartbeatResp, To: m.From, Round: m.Round})
}

func (r *Raft) handleSnapshot(m Message) {
	if !r.state.Repair && (m.Index <= r.commit || r.log.matches(m.Index, m.LogTerm)) {
		r.commit = max(r.commit, m.Index)
		r.reply(Message{Type: MsgAppendResp, To: m.From, Index: r.commit, Round: m.Round})
		return
	}
	r.seen = max(r.seen, m.Index)
	r.snapshot = &m
	r.reply(Message{Type: MsgHeartbeatResp, To: m.From, Round: m.Round})
}

/* ====================================================================================
	LEADER
==================================================================================== */

func (p *peer) probe(next uint64) {
	p.mode, p.next, p.inflight, p.waiting = probing, next, nil, false
}

// confirmedRound returns the newest round in which a quorum still followed this
// leader. No other leader of a later term existed when that round began.
func (r *Raft) confirmedRound() uint64 {
	return r.quorum(func(id string) (uint64, bool) {
		if id == r.cfg.ID {
			return r.round, true
		}
		return r.peers[id].round, !r.peers[id].blank
	})
}

func (r *Raft) handleResp(m Message, p *peer) {
	if m.Blank && !p.blank {
		// Its disk is new, so all it confirmed before is gone.
		p.blank, p.joinFrom, p.match = true, r.round+1, 0
		p.probe(r.log.last() + 1)
	} else if !m.Blank {
		p.blank = false
	}
	p.round = max(p.round, m.Round)

	if m.Type == MsgHeartbeatResp {
		p.waiting = false
		if p.match < r.log.last() {
			// An empty append finds out whether anything was lost.
			r.sendAppend(m.From, p, true)
		}
		return
	}

	if m.Repair {
		if p.mode != snapshoting {
			r.sendSnapshot(m.From, p)
		}
		return
	}
	if m.Reject {
		if m.Index <= p.match || (p.mode == probing && m.Index != p.next-1) || p.mode == snapshoting {
			return // an old answer
		}
		p.probe(max(p.match, min(m.Index-1, m.Hint)) + 1)
		r.sendAppend(m.From, p, true)
		return
	}

	if m.Index > r.log.last() {
		return // from an earlier life of this log
	}
	p.match = max(p.match, m.Index)
	p.next = max(p.next, p.match+1)
	p.waiting = false
	for len(p.inflight) > 0 && p.inflight[0] <= p.match {
		p.inflight = p.inflight[1:]
	}
	if p.mode == probing || (p.mode == snapshoting && p.match >= r.log.base) {
		p.mode, p.next, p.inflight = streaming, p.match+1, nil
	}
	r.advanceCommit()
	if r.role == leader {
		r.sendAppend(m.From, p, false)
		r.finishTransfer(m.From, p)
	}
}

// advanceCommit commits what a quorum has on disk.
func (r *Raft) advanceCommit() {
	i := r.quorum(func(id string) (uint64, bool) {
		if id == r.cfg.ID {
			return r.log.stable, true
		}
		return r.peers[id].match, !r.peers[id].blank
	})
	// An entry of an earlier term could still be replaced, even on a majority.
	if i <= r.commit || !r.log.matches(i, r.state.Term) {
		return
	}
	for _, e := range r.log.slice(r.commit+1, i, int(^uint(0)>>1)) {
		if e.Term == r.state.Term {
			r.pending -= len(e.Data)
		}
	}
	r.commit = i
	r.broadcast() // followers may apply it now
}

func (r *Raft) broadcast() {
	for _, id := range r.cfg.Members {
		if id != r.cfg.ID {
			r.sendAppend(id, r.peers[id], true)
		}
	}
}

// sendAppend sends the entries a node still needs, as far as its mode allows.
// evenEmpty sends an append without entries too, to pass on the commit index or to
// check the node's log.
func (r *Raft) sendAppend(id string, p *peer, evenEmpty bool) {
	for p.mode != snapshoting && !(p.mode == probing && p.waiting) {
		prev := p.next - 1
		term, ok := r.log.term(prev)
		if !ok {
			r.sendSnapshot(id, p)
			return
		}
		var es []Entry
		if p.mode == probing || len(p.inflight) < r.cfg.MaxInflight {
			es = r.log.slice(p.next, r.log.last(), r.cfg.MaxAppendBytes)
		}
		if len(es) == 0 && !evenEmpty {
			return
		}
		r.send(Message{Type: MsgAppend, To: id, Index: prev, LogTerm: term, Entries: es, Commit: r.commit, Round: r.round})
		evenEmpty = false
		if p.mode == probing {
			p.waiting = true
		} else if len(es) > 0 {
			p.next = es[len(es)-1].Index + 1
			p.inflight = append(p.inflight, p.next-1)
		}
	}
}

func (r *Raft) sendHeartbeat(id string, p *peer) {
	// Commit must not exceed what the node is known to have. Index tells it how far the
	// group is.
	term, _ := r.log.term(r.commit)
	m := Message{Type: MsgHeartbeat, To: id, Commit: min(p.match, r.commit), Index: r.commit, LogTerm: term, Round: r.round}
	// Let a node join once it has every committed entry. The confirmed round makes
	// sure of "every": it proves that no newer leader committed something with the
	// help of what this node has forgotten.
	m.Admit = p.blank && p.match >= r.commit && term == r.state.Term && r.confirmedRound() >= p.joinFrom
	r.send(m)
}

func (r *Raft) sendSnapshot(id string, p *peer) {
	p.mode, p.inflight, p.snapAge = snapshoting, nil, 0
	term, _ := r.log.term(r.applied)
	r.send(Message{Type: MsgSnapshot, To: id, Index: r.applied, LogTerm: term, Round: r.round})
}

/* ====================================================================================
	OUTPUT
==================================================================================== */

// send queues a message that says nothing about this node's own disk.
func (r *Raft) send(m Message) {
	m.From, m.Term, m.Blank, m.Repair = r.cfg.ID, r.state.Term, !r.state.Joined, r.state.Repair
	r.msgs = append(r.msgs, m)
}

// reply queues a message that must wait until the state and log are on disk.
func (r *Raft) reply(m Message) {
	if m.Term == 0 {
		m.Term = r.state.Term
	}
	m.From, m.Blank, m.Repair = r.cfg.ID, !r.state.Joined, r.state.Repair
	r.afterSync = append(r.afterSync, m)
}

// Ready returns the work that has come up. The caller must finish it, call Advance
// and ask again, until HasReady returns false.
func (r *Raft) Ready() Ready {
	rd := Ready{Messages: r.msgs, AfterSync: r.afterSync, Snapshot: r.snapshot}
	r.msgs, r.afterSync, r.snapshot = nil, nil, nil
	if r.stateChanged {
		s := r.state
		rd.State = &s
		r.stateChanged = false
	}
	const all = int(^uint(0) >> 1)
	rd.Entries = r.log.slice(r.log.stable+1, r.log.last(), all)
	if !r.state.Repair {
		rd.Committed = r.log.slice(r.applied+1, r.commit, all)
	}
	return rd
}

// HasReady reports whether Ready has any work.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || len(r.afterSync) > 0 || r.stateChanged || r.snapshot != nil ||
		r.log.stable < r.log.last() || (r.applied < r.commit && !r.state.Repair)
}

// Advance reports that everything in the last Ready was done. No other method may
// be called between the two.
func (r *Raft) Advance(rd Ready) {
	if n := len(rd.Entries); n > 0 {
		r.log.stable = rd.Entries[n-1].Index
	}
	if n := len(rd.Committed); n > 0 {
		r.applied = rd.Committed[n-1].Index
	}
	if r.role == leader && len(rd.Entries) > 0 {
		r.advanceCommit()
	}
}
