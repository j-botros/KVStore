# `raft` package

Keeps copies of a log identical on a group of nodes, and elects a new leader when one fails, without losing confirmed entries. It is written from scratch, following [the Raft paper](https://raft.github.io/raft.pdf), and knows nothing about keys and values. `coordinator` runs one group per shard.

## Files

| File | Purpose |
|---|---|
| `raft.go` | `Raft`: the state machine. No I/O, no clock, no goroutines |
| `message.go` | Entries, messages, and what a node must remember |
| `memlog.go` | The part of the log that is kept in memory |
| `storage.go` | `Storage`: the log and state on disk |
| `codec.go` | Messages as bytes |

The caller feeds `Raft` messages (`Step`), time (`Tick`) and writes (`Propose`), and then does what `Ready` says, in order: send, write to disk, send, apply. The same input always gives the same result, so tests can replay any failure exactly.

## Additions to the paper

- **Pre-votes.** A node that was cut off asks whether it could win before it starts an election, so it cannot disturb a working group when it returns.
- **A leader without a majority steps down.** Clients then learn that it cannot take their writes.
- **Leadership transfer.** A leader can hand over to a node that has caught up. A preferred node gets the leadership back once it has kept up for a while.
- **Disks can be replaced.** See below.

Nodes cannot be added to or removed from a running group.

### Nodes that lost their disk

Raft relies on every node to remember its votes and the entries it confirmed. A node that comes back with an empty disk has forgotten them, and counting it as before could elect a leader that lacks confirmed entries.

So each node stores whether it has **joined**. A new, wiped or damaged node has not. It receives entries like the others, but only counts towards a majority after a leader has confirmed that it has everything. Until then, there is one other way to decide something: *all* nodes of the group agree, because then nothing that any of them remembers can be missed. This is how a new group starts, and why that takes all of its nodes.

One assumption remains: a message sent to a node must not arrive after its disk was replaced. Connections that end with the process guarantee that.

## Storage

Entries are appended to segment files with a checksum each. `meta.json` holds the state and the start of the log, and is replaced atomically. After a crash, an unfinished write at the end is cut off. If anything else is unreadable, the node counts as not joined and catches up again.

## Testing

```bash
# All tests; the simulation takes about ten seconds
go test ./pkg/kvstore/raft -count=1

# More random schedules (default: 1500 for each group size)
go test ./pkg/kvstore/raft -run TestSimulation -count=1 -v -sim.runs 25000

# Replay one schedule and print what happens
go test ./pkg/kvstore/raft -run TestSimulation -v -sim.seed 42

# Look for messages that break the decoder
go test ./pkg/kvstore/raft -run xxx -fuzz FuzzDecodeMessages -fuzztime 1m
```

`TestSimulation` runs groups of one to five nodes on a simulated network and simulated disks. Nodes crash between any two steps, lose their disks, and lose, repeat or reorder messages. After every step it checks that no term has two leaders, that a new leader has every committed entry, and that all nodes apply the same entries. When the failures end, the group has to recover.

After changing `raft.go`, check that the tests still notice mistakes: break a rule on purpose, such as the check for an up-to-date log in `handleVote`, and see them fail.
