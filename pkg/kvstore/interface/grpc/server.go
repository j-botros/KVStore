package grpc

import (
	"context"
	"errors"
	"strconv"

	coordinator "kvstore/pkg/kvstore/coordinator"
	"kvstore/pkg/kvstore/raft"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	UnimplementedKVStoreServer
	nodeId      string
	coordinator *coordinator.Coordinator
}

func NewGRPCServer(nodeId string, coordinator *coordinator.Coordinator) *GRPCServer {
	return &GRPCServer{
		nodeId:      nodeId,
		coordinator: coordinator,
	}
}

// shard returns the local shard named in the request metadata.
func (s *GRPCServer) shard(ctx context.Context) (*coordinator.Shard, error) {
	shard, err := s.coordinator.Shard(incoming(ctx, shardIDKey))
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return shard, nil
}

// Request forwarding. Another node chose this one, so it serves the request itself or
// not at all. Passing it on could send it in circles.

func (s *GRPCServer) ForwardGet(_ context.Context, req *ForwardGetRequest) (*ForwardGetResponse, error) {
	val, err := s.coordinator.GetHere(req.Key)
	if errors.Is(err, coordinator.ErrNotFound) {
		return &ForwardGetResponse{Found: false}, nil
	} else if err != nil {
		return nil, toStatus(err)
	}
	return &ForwardGetResponse{Value: val, Found: true}, nil
}

func (s *GRPCServer) ForwardPut(ctx context.Context, req *ForwardPutRequest) (*ForwardPutResponse, error) {
	if err := s.coordinator.PutHere(ctx, req.Key, req.Value); err != nil {
		return nil, toStatus(err)
	}
	return &ForwardPutResponse{Success: true}, nil
}

func (s *GRPCServer) ForwardDelete(ctx context.Context, req *ForwardDeleteRequest) (*ForwardDeleteResponse, error) {
	if err := s.coordinator.DeleteHere(ctx, req.Key); err != nil {
		return nil, toStatus(err)
	}
	return &ForwardDeleteResponse{Success: true}, nil
}

// Replay streams a full copy of one shard. A header carries the term of the log entry
// the copy ends at, and the chunks its index. The final chunk has IsLast set, so the
// receiver knows that the copy is complete.
func (s *GRPCServer) Replay(_ *ReplayRequest, stream KVStore_ReplayServer) error {
	shard, err := s.shard(stream.Context())
	if err != nil {
		return err
	}
	sentHeader := false
	err = shard.SendSnapshot(func(c coordinator.SnapshotChunk) error {
		if !sentHeader {
			if err := stream.SendHeader(metadata.Pairs(termKey, strconv.FormatUint(c.Term, 10))); err != nil {
				return err
			}
			sentHeader = true
		}
		msg := &ReplayChunk{SenderSeqNum: c.Index, IsLast: c.IsLast}
		for _, e := range c.Entries {
			msg.Entries = append(msg.Entries, &LogEntry{SeqNum: e.Seq, Operation: "PUT", Key: e.Key, Value: e.Value})
		}
		return stream.Send(msg)
	})
	if err != nil {
		return toStatus(err)
	}
	return nil
}

// GetSeqNum returns the log index of the newest write in this node's copy of a shard.
func (s *GRPCServer) GetSeqNum(ctx context.Context, _ *GetSeqNumRequest) (*GetSeqNumResponse, error) {
	shard, err := s.shard(ctx)
	if err != nil {
		return nil, err
	}
	return &GetSeqNumResponse{SeqNum: shard.LastSeq(), NodeId: s.nodeId}, nil
}

// ReceiveRaft implements RaftReceiver.
func (s *GRPCServer) ReceiveRaft(ctx context.Context, shardID string, ms []raft.Message) error {
	return s.coordinator.ReceiveRaft(ctx, shardID, ms)
}

// Register adds all services of a node to a gRPC server.
func (s *GRPCServer) Register(to grpc.ServiceRegistrar) {
	RegisterKVStoreServer(to, s)
	RegisterRaftServer(to, s)
}
