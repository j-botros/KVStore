package grpc

import (
	"context"

	"kvstore/pkg/kvstore/raft"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Raft messages have a service of their own, written by hand because it needs no
// generated types:
//
//	service Raft {
//	  // Hands Raft messages of the shard named in the metadata to a node. The value
//	  // is raft.EncodeMessages. Success means they arrived, nothing more.
//	  rpc Step(google.protobuf.BytesValue) returns (google.protobuf.Empty);
//	}
const raftStepMethod = "/kvstore.grpc.Raft/Step"

// RaftReceiver takes the Raft messages that arrive for a shard.
type RaftReceiver interface {
	ReceiveRaft(ctx context.Context, shardID string, ms []raft.Message) error
}

// RegisterRaftServer adds the Raft service to a gRPC server.
func RegisterRaftServer(s grpc.ServiceRegistrar, to RaftReceiver) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "kvstore.grpc.Raft",
		HandlerType: (*RaftReceiver)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: "Step", Handler: handleRaftStep}},
		Metadata:    "pkg/kvstore/interface/grpc/raft_service.go",
	}, to)
}

func handleRaftStep(srv any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	req := new(wrapperspb.BytesValue)
	if err := decode(req); err != nil {
		return nil, err
	}
	ms, err := raft.DecodeMessages(req.Value)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := srv.(RaftReceiver).ReceiveRaft(ctx, incoming(ctx, shardIDKey), ms); err != nil {
		return nil, toStatus(err)
	}
	return new(emptypb.Empty), nil
}

// SendRaft hands Raft messages to the node this adapter is connected to.
func (a *NodeClientAdapter) SendRaft(ctx context.Context, ms []raft.Message) error {
	req := wrapperspb.Bytes(raft.EncodeMessages(ms))
	if err := a.conn.Invoke(withShardID(ctx, a.shardID), raftStepMethod, req, new(emptypb.Empty)); err != nil {
		return fromStatus(err)
	}
	return nil
}
