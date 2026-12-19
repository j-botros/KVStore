package coordinator

import (
	"context"
	"fmt"
	"testing"
)

func TestReplicationStatus(t *testing.T) {
	flaky := &flakyFollower{down: true}
	leader := NewCoordinator(NewShardRouter(nil), NewShard(ShardConfig{ID: "s1", IsLeader: true,
		Engine: openEngineIn(t, t.TempDir()), Followers: []NodeClient{flaky}, FollowerIDs: []string{"n1"}}))
	for i := 0; i < 3; i++ {
		if err := leader.Put(context.Background(), fmt.Sprint(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	if st := leader.ReplicationStatus()[0]; st.Pending["n1"] != 3 || st.Lag != 0 || !st.Ready {
		t.Errorf("leader status = %+v, want 3 pending for n1", st)
	}
	flaky.setDown(false)
	waitFor(t, "the queue to drain", func() bool { return leader.ReplicationStatus()[0].Pending["n1"] == 0 })

	// A follower that sees entry 3 while it has none is 3 behind.
	follower, _ := newTestCoord(t, coordOpts{})
	_ = follower.shards[0].ReplicateEntry(LogEntry{SeqNum: 3, Operation: "PUT", Key: "k"})
	if st := follower.ReplicationStatus()[0]; st.Lag != 3 {
		t.Errorf("follower status = %+v, want lag 3", st)
	}
}
