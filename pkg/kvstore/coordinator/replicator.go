package coordinator

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	replicateTimeout = 5 * time.Second
	minRetryDelay    = 100 * time.Millisecond
	maxRetryDelay    = 2 * time.Second

	// Limits on entries waiting for one follower. Past either of them the oldest
	// are dropped, and the follower has to catch up by other means.
	maxQueuedEntries = 10_000
	maxQueuedBytes   = 64 << 20
)

// replicator sends a shard's log to one follower, in order and one entry at a
// time. An entry is retried until the follower has it, so a follower that was
// down receives what it missed once it returns.
type replicator struct {
	shardID    string
	followerID string
	follower   NodeClient
	ctx        context.Context // ends when the shard closes

	mu          sync.Mutex
	queue       []LogEntry
	queuedBytes int
	running     bool // a goroutine is draining the queue
}

func newReplicator(ctx context.Context, shardID, followerID string, follower NodeClient) *replicator {
	return &replicator{ctx: ctx, shardID: shardID, followerID: followerID, follower: follower}
}

// enqueue adds an entry without waiting for it to be sent. Entries must be added
// in sequence order.
func (r *replicator) enqueue(e LogEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queue = append(r.queue, e)
	r.queuedBytes += entryBytes(e)
	for len(r.queue) > 1 && (len(r.queue) > maxQueuedEntries || r.queuedBytes > maxQueuedBytes) {
		r.popLocked()
	}
	if !r.running {
		r.running = true
		go r.drain()
	}
}

func entryBytes(e LogEntry) int { return len(e.Key) + len(e.Value) }

func (r *replicator) popLocked() {
	r.queuedBytes -= entryBytes(r.queue[0])
	r.queue[0] = LogEntry{} // release the value
	r.queue = r.queue[1:]
}

// head returns the next entry to send, or false once the queue is empty or the
// shard is closed, in which case the caller must stop draining.
func (r *replicator) head() (LogEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.queue) == 0 || r.ctx.Err() != nil {
		r.running = false
		return LogEntry{}, false
	}
	return r.queue[0], true
}

// sent removes an entry the follower has acknowledged.
func (r *replicator) sent(seq uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.queue) > 0 && r.queue[0].SeqNum <= seq { // it may have been dropped meanwhile
		r.popLocked()
	}
}

func (r *replicator) drain() {
	failures := 0
	for {
		e, ok := r.head()
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(r.ctx, replicateTimeout)
		err := r.follower.ReplicateEntry(ctx, e)
		cancel()
		if err == nil {
			if failures > 0 {
				slog.Info("replication resumed", "shard", r.shardID, "follower", r.followerID, "seq", e.SeqNum, "failed_attempts", failures)
			}
			failures = 0
			r.sent(e.SeqNum)
			continue
		}
		if failures == 0 { // log once per outage, not once per attempt
			slog.Warn("replication failed; retrying", "shard", r.shardID, "follower", r.followerID, "seq", e.SeqNum, "error", err)
		}
		delay := min(minRetryDelay<<min(failures, 5), maxRetryDelay)
		failures++
		select {
		case <-time.After(delay):
		case <-r.ctx.Done():
		}
	}
}
