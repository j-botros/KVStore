package coordinator

// ShardStatus describes the replication state of this node's copy of a shard.
type ShardStatus struct {
	ShardID string
	Ready   bool // serves client requests

	// Lag is how many writes this copy is behind its leader, as far as it knows.
	// It is always 0 on the leader.
	Lag uint64
	// Pending is, on the leader, how many writes each follower has yet to confirm.
	// A queue that overflowed counts only what it still holds.
	Pending map[string]int
}

// ReplicationStatus describes every shard on this node.
func (c *Coordinator) ReplicationStatus() []ShardStatus {
	var out []ShardStatus
	for _, s := range c.shards {
		out = append(out, s.status())
	}
	return out
}

func (s *Shard) status() ShardStatus {
	st := ShardStatus{ShardID: s.id, Ready: s.Ready(), Pending: map[string]int{}}
	if !s.isLeader {
		if leader, mine := s.leaderSeq.Load(), s.GetSeqNum(); leader > mine {
			st.Lag = leader - mine
		}
	}
	for _, r := range s.replicators {
		r.mu.Lock()
		st.Pending[r.followerID] = len(r.queue)
		r.mu.Unlock()
	}
	return st
}
