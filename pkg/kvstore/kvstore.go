package kvstore

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	grpcInterface "kvstore/pkg/kvstore/interface/grpc"
	ctrl "kvstore/pkg/kvstore/interface/http"

	"google.golang.org/grpc"
)

type KVStore struct {
	storeCtrl      *ctrl.StoreController
	monitoringCtrl *ctrl.MonitoringController
	grpcServer     *grpcInterface.GRPCServer
	nodeId         string
}

func NewKVStore(storeCtrl *ctrl.StoreController, monitoringCtrl *ctrl.MonitoringController, grpcServer *grpcInterface.GRPCServer, nodeId string) *KVStore {
	return &KVStore{
		storeCtrl:      storeCtrl,
		monitoringCtrl: monitoringCtrl,
		grpcServer:     grpcServer,
		nodeId:         nodeId,
	}
}

// shutdownTimeout bounds how long each server waits for running requests.
const shutdownTimeout = 10 * time.Second

// drainTime is how long open client connections are still served after the node
// stopped accepting new ones. Closing a connection that looks idle can cut off a
// request that is just arriving, so clients are first asked to close it themselves.
const drainTime = time.Second

// Start runs the gRPC server, then beforeHTTP, then the HTTP server. When ctx ends
// it calls beforeStop, stops accepting requests, finishes the running ones and returns
// nil. It returns an error if a server fails.
func (kvstore *KVStore) Start(ctx context.Context, httpPort int, grpcPort int, beforeHTTP, beforeStop func()) error {
	// 1. Start the gRPC server in a background goroutine
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", grpcPort))
	if err != nil {
		return fmt.Errorf("failed to listen on gRPC port %d: %w", grpcPort, err)
	}

	grpcServer := grpc.NewServer(grpcInterface.ServerOptions()...)
	kvstore.grpcServer.Register(grpcServer)

	failed := make(chan error, 2)
	go func() {
		slog.Info("gRPC server listening", "port", grpcPort)
		if err := grpcServer.Serve(lis); err != nil {
			failed <- fmt.Errorf("gRPC server: %w", err)
		}
	}()
	defer stopGRPC(grpcServer)

	beforeHTTP()

	// 2. Set up HTTP routes
	mux := http.NewServeMux()

	// Register KV CRUD routes via Controller
	kvstore.storeCtrl.RegisterRoutes(mux)

	// Register operational routes
	kvstore.monitoringCtrl.RegisterRoutes(mux)

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		json.NewEncoder(w).Encode(map[string]any{
			"service": "kvstore",
			"status":  "running",
			"node_id": kvstore.nodeId,
			"endpoints": map[string]string{
				"GET /kv/{key}":    "retrieve value as JSON, or unchanged with Accept: application/octet-stream",
				"PUT /kv/{key}":    "set key to the request body",
				"POST /kv":         `set key/value (JSON body: {"key": ..., "value": ...})`,
				"DELETE /kv/{key}": "delete key",
				"GET /metrics":     "Prometheus metrics",
			},
		})
	})

	// 3. Start the HTTP server and wait until the node has to stop
	httpLis, err := net.Listen("tcp", fmt.Sprintf(":%d", httpPort))
	if err != nil {
		return fmt.Errorf("failed to listen on HTTP port %d: %w", httpPort, err)
	}
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.Header().Set("Connection", "close")
		}
		mux.ServeHTTP(w, r)
	})
	go func() {
		slog.Info("HTTP server listening", "port", httpPort)
		if err := server.Serve(httpLis); ctx.Err() == nil {
			failed <- fmt.Errorf("HTTP server: %w", err)
		}
	}()

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}

	// Client requests may still need the gRPC side, so that stops last.
	slog.Info("shutting down")
	beforeStop()
	httpLis.Close()
	time.Sleep(drainTime)
	stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(stopCtx); err != nil {
		slog.Warn("client requests were cut off", "error", err)
	}
	return nil
}

// stopGRPC lets running calls finish, but not for longer than shutdownTimeout: a
// peer may be in the middle of copying a whole shard, and will start over.
func stopGRPC(s *grpc.Server) {
	timer := time.AfterFunc(shutdownTimeout, s.Stop)
	defer timer.Stop()
	s.GracefulStop()
}
