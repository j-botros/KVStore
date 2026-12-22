package raft

// Entry is one position in the replicated log. An entry without data is written by
// a new leader to commit what came before it.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// State is what a node must remember across restarts, next to its log.
type State struct {
	Term uint64 // newest term seen
	Vote string // whom this node voted for in Term, or ""

	// Joined means this node still has everything it ever promised to keep. It is
	// false on a new or wiped disk, and once data was found damaged. See quorum.
	Joined bool
	// Repair means the data below the log cannot be trusted and has to be replaced
	// by a snapshot. A node in repair has not joined.
	Repair bool
}

// MsgType says what a Message is for.
type MsgType uint8

const (
	MsgPreVote       MsgType = iota + 1 // would you vote for me? changes nothing
	MsgPreVoteResp                      //
	MsgVote                             // vote for me
	MsgVoteResp                         //
	MsgAppend                           // add these entries
	MsgAppendResp                       // also answers MsgSnapshot
	MsgHeartbeat                        // I still lead
	MsgHeartbeatResp                    //
	MsgSnapshot                         // the entries you need are gone; fetch a snapshot
	MsgTimeoutNow                       // start an election at once, to take over from me
)

// Message is sent between the nodes of a group. Messages may be lost, repeated,
// delayed and reordered, with one exception: a message sent to a node must not
// reach it after its disk was replaced. Connections that end with the process
// guarantee that.
type Message struct {
	Type     MsgType
	From, To string
	Term     uint64

	// Append: the entry before Entries. Vote: the sender's last entry. Snapshot: the
	// least it must cover. AppendResp: the newest entry that matches, or the rejected
	// position. Heartbeat with Admit: the last committed entry.
	Index   uint64
	LogTerm uint64

	Entries []Entry
	Commit  uint64
	Hint    uint64 // rejected AppendResp: the logs may match here
	Round   uint64 // counts the leader's heartbeats; echoed in responses

	Reject bool
	Blank  bool // the sender has not joined
	Repair bool // the sender needs a snapshot whatever its log says
	Admit  bool // Heartbeat: the receiver has caught up and joins
	Force  bool // Vote: the leader itself asked for this election
}
