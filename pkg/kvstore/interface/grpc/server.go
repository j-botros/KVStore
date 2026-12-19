package grpc

import (
	"context"
	"errors"

	coordinator "kvstore/pkg/kvstore/coordinator"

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

// Replay streams what a recovering peer is missing of one shard, or a full copy.
// Headers carry the donor's term and say which of the two it is. The final
// chunk carries SenderSeqNum and IsLast=true, so the receiver knows the copy is
// complete. A broken stream stops the replay.
func (s *GRPCServer) Replay(req *ReplayRequest, stream KVStore_ReplayServer) error {
	shard, err := s.shard(stream.Context())
	if err != nil {
		return err
	}
	from := coordinator.Position{Term: incoming(stream.Context(), termKey), SeqNum: req.RecoveringSeqNum}
	sentHeader := false
	err = shard.Replay(from, func(c coordinator.ReplayChunk) error {
		if !sentHeader {
			header := metadata.Pairs(termKey, c.Donor.Term)
			if c.Delta {
				header.Set(deltaKey, "true")
			}
			if err := stream.SendHeader(header); err != nil {
				return err
			}
			sentHeader = true
		}
		msg := &ReplayChunk{SenderSeqNum: c.Donor.SeqNum, IsLast: c.IsLast}
		for _, e := range c.Entries {
			msg.Entries = append(msg.Entries, toWire(e))
		}
		return stream.Send(msg)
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
	err = shard.ReplicateEntry(fromWire(entry))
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
	pos, err := shard.Position()
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if err := grpc.SetHeader(ctx, metadata.Pairs(termKey, pos.Term)); err != nil {
		return nil, err
	}
	return &GetSeqNumResponse{
		SeqNum: pos.SeqNum,
		NodeId: s.nodeId,
	}, nil
}
