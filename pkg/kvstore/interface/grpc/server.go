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

// Replay streams the full dataset of one shard to a recovering peer.
//
// It calls Shard.Scan, which holds a read lock on the storage engine for the
// entire duration. Entries are batched into chunks of up to 500 entries each to
// bound per-chunk memory usage. The final chunk carries SenderSeqNum and
// IsLast=true so the receiver knows it received a complete snapshot and can
// update its replication sequence number.
//
// If the stream breaks mid-scan, yield returns the send error, which propagates
// back through Scan and out of Replay immediately (no further disk I/O occurs).
func (s *GRPCServer) Replay(req *ReplayRequest, stream KVStore_ReplayServer) error {
	shard, err := s.shard(stream.Context())
	if err != nil {
		return err
	}

	// Read the sequence number before the data. Writes made in between may then be
	// in the snapshot without being counted, so the receiver gets them twice, which
	// is harmless. The other way round it would miss them.
	seq := shard.GetSeqNum()

	const batchSize = 500
	batch := make([]*LogEntry, 0, batchSize)

	err = shard.Scan(func(key string, value []byte) error {
		batch = append(batch, &LogEntry{Key: key, Value: value})
		if len(batch) >= batchSize {
			if err := stream.Send(&ReplayChunk{Entries: batch}); err != nil {
				return err
			}
			batch = batch[:0]
		}
		return nil
	})
	if err != nil {
		return status.Errorf(codes.Internal, "Replay: scan failed: %v", err)
	}

	// Send the final (possibly partial) batch with the donor's sequence number
	// and the IsLast marker so the receiver knows the snapshot is complete.
	return stream.Send(&ReplayChunk{
		Entries:      batch,
		SenderSeqNum: seq,
		IsLast:       true,
	})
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
