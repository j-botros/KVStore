package grpc

import (
	"context"
	"net"
	"reflect"
	"testing"

	coordinator "kvstore/pkg/kvstore/coordinator"
	"kvstore/pkg/kvstore/raft"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type raftReceiver func(shardID string, ms []raft.Message) error

func (f raftReceiver) ReceiveRaft(_ context.Context, shardID string, ms []raft.Message) error {
	return f(shardID, ms)
}

func TestGRPC_RaftMessages(t *testing.T) {
	var gotShard string
	var got []raft.Message
	var fail error
	lis := bufconn.Listen(1 << 20)
	s := ggrpc.NewServer(ServerOptions()...)
	RegisterRaftServer(s, raftReceiver(func(shardID string, ms []raft.Message) error {
		gotShard, got = shardID, ms
		return fail
	}))
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	conn, err := ggrpc.NewClient("passthrough:///bufnet",
		append(DialOptions(), ggrpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	a := (&NodeClientAdapter{conn: conn}).ForShard("s2")

	// The largest entry must fit, or it would block everything after it.
	want := []raft.Message{
		{Type: raft.MsgHeartbeat, From: "a", To: "b", Term: 3, Round: 9},
		{Type: raft.MsgAppend, From: "a", To: "b", Term: 3, Entries: []raft.Entry{{Index: 1, Term: 3, Data: make([]byte, coordinator.MaxEntryBytes+1<<10)}}},
	}
	if err := a.SendRaft(ctxT(t), want); err != nil {
		t.Fatal(err)
	}
	if gotShard != "s2" || !reflect.DeepEqual(got, want) {
		t.Errorf("shard %q got %d messages, want 2 for s2", gotShard, len(got))
	}

	fail = coordinator.ErrUnavailable
	if err := a.SendRaft(ctxT(t), want[:1]); status.Code(err) != codes.Unavailable {
		t.Errorf("SendRaft = %v, want the receiver's error", err)
	}
	err = conn.Invoke(ctxT(t), raftStepMethod, wrapperspb.Bytes([]byte("junk")), new(emptypb.Empty))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("malformed message = %v, want InvalidArgument", err)
	}
}
