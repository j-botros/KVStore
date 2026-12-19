package coordinator

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGet_RemoteReadFailsOver(t *testing.T) {
	ok := &mockNodeClient{forwardGetFunc: func(context.Context, string) ([]byte, bool, error) { return []byte("v"), true, nil }}
	missing := &mockNodeClient{}
	down := &mockNodeClient{forwardGetFunc: func(context.Context, string) ([]byte, bool, error) { return nil, false, ErrUnavailable }}
	frozen := &mockNodeClient{forwardGetFunc: func(ctx context.Context, _ string) ([]byte, bool, error) {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}}
	for _, tc := range []struct {
		name  string
		nodes []NodeClient
		want  error
	}{
		{"first node down", []NodeClient{down, ok}, nil},
		{"first node frozen", []NodeClient{frozen, ok}, nil},
		{"two nodes bad", []NodeClient{down, frozen, ok}, nil},
		{"a missing key is an answer", []NodeClient{missing, ok}, ErrNotFound},
		{"all down", []NodeClient{down, down}, ErrUnavailable},
		{"all frozen", []NodeClient{frozen, frozen}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := NewShardRouter([]ShardNodeConfig{{Leader: tc.nodes[0], Followers: tc.nodes[1:]}})
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			v, err := NewCoordinator(router).Get(ctx, "k")
			if !errors.Is(err, tc.want) || (tc.want == nil && string(v) != "v") {
				t.Errorf("Get = (%q, %v), want err %v", v, err, tc.want)
			}
		})
	}
}

// A follower without usable data asks its leader instead of refusing.
func TestGet_RecoveringFollowerAsksLeader(t *testing.T) {
	leader := &mockNodeClient{forwardGetFunc: func(context.Context, string) ([]byte, bool, error) { return []byte("v"), true, nil }}
	c, _ := newTestCoord(t, coordOpts{leaderClient: leader})
	c.shards[0].waiting.Store(true)
	if got := mustGet(t, c, "k"); got != "v" {
		t.Errorf("Get = %q, want v", got)
	}
}
