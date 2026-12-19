package grpc

import (
	"context"
	"errors"

	coordinator "kvstore/pkg/kvstore/coordinator"

	"google.golang.org/grpc/codes"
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

// Request Forwarding

func (s *GRPCServer) ForwardGet(ctx context.Context, req *ForwardGetRequest) (*ForwardGetResponse, error) {
	val, err := s.coordinator.Get(ctx, req.Key)
	if errors.Is(err, coordinator.ErrNotFound) {
		return &ForwardGetResponse{Found: false}, nil
	} else if err != nil {
		return nil, status.Errorf(codes.Internal, "get failed: %v", err)
	}

	return &ForwardGetResponse{
		Value: val,
		Found: true,
	}, nil
}

func (s *GRPCServer) ForwardPut(ctx context.Context, req *ForwardPutRequest) (*ForwardPutResponse, error) {
	err := s.coordinator.Put(ctx, req.Key, req.Value)
	if err != nil {
		return &ForwardPutResponse{Success: false}, status.Errorf(codes.Internal, "put failed: %v", err)
	}
	return &ForwardPutResponse{Success: true}, nil
}

func (s *GRPCServer) ForwardDelete(ctx context.Context, req *ForwardDeleteRequest) (*ForwardDeleteResponse, error) {
	err := s.coordinator.Delete(ctx, req.Key)
	if err != nil && !errors.Is(err, coordinator.ErrNotFound) {
		return &ForwardDeleteResponse{Success: false}, status.Errorf(codes.Internal, "delete failed: %v", err)
	}
	return &ForwardDeleteResponse{Success: true}, nil
}

// Fault Tolerance

// Replay streams the full dataset of one shard to a recovering peer. The final
// chunk carries SenderSeqNum and IsLast=true, so the receiver knows the copy is
// complete. A broken stream stops the replay.
func (s *GRPCServer) Replay(req *ReplayRequest, stream KVStore_ReplayServer) error {
	shard, err := s.shard(stream.Context())
	if err != nil {
		return err
	}
	err = shard.Replay(func(seqNum uint64, entries []coordinator.LogEntry, isLast bool) error {
		chunk := &ReplayChunk{SenderSeqNum: seqNum, IsLast: isLast}
		for _, e := range entries {
			chunk.Entries = append(chunk.Entries, &LogEntry{SeqNum: e.SeqNum, Operation: e.Operation, Key: e.Key, Value: e.Value})
		}
		return stream.Send(chunk)
	})
	if err != nil {
		return status.Errorf(codes.Internal, "Replay failed: %v", err)
	}
	return nil
}

func (s *GRPCServer) ReplicateEntry(ctx context.Context, req *ReplicateEntryRequest) (*ReplicateEntryResponse, error) {
	entry := req.Entry
	if entry == nil {
		return &ReplicateEntryResponse{Success: false, ErrorDetail: "nil entry"}, nil
	}

	shard, err := s.shard(ctx)
	if err != nil {
		return nil, err
	}

	if err := shard.CheckLeader(incoming(ctx, nodeIDKey)); err != nil {
		return &ReplicateEntryResponse{Success: false, ErrorDetail: err.Error()}, nil
	}
	err = shard.ReplicateEntry(coordinator.LogEntry{
		SeqNum:    entry.SeqNum,
		Operation: entry.Operation,
		Key:       entry.Key,
		Value:     entry.Value,
	})
	if err != nil {
		return &ReplicateEntryResponse{Success: false, ErrorDetail: err.Error()}, nil
	}
	return &ReplicateEntryResponse{Success: true}, nil
}

func (s *GRPCServer) GetSeqNum(
	ctx context.Context,
	req *GetSeqNumRequest,
) (*GetSeqNumResponse, error) {
	shard, err := s.shard(ctx)
	if err != nil {
		return nil, err
	}
	return &GetSeqNumResponse{
		SeqNum: shard.GetSeqNum(),
		NodeId: s.nodeId,
	}, nil
}
