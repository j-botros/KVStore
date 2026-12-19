package controller

import (
	"context"
	"encoding/json"
	"errors"
	coordinator "kvstore/pkg/kvstore/coordinator"
	"net/http"
	"time"
)

// StoreTimeouts holds the per-operation deadline for HTTP handlers.
// Values come from config.yaml; main.go applies defaults when a field is zero.
type StoreTimeouts struct {
	Get    time.Duration
	Put    time.Duration
	Delete time.Duration
}

type StoreController struct {
	coordinator *coordinator.Coordinator
	timeouts    StoreTimeouts
}

// Constructor
func NewStoreController(coordinator *coordinator.Coordinator, timeouts StoreTimeouts) *StoreController {
	return &StoreController{coordinator: coordinator, timeouts: timeouts}
}

// Register the routes
func (c *StoreController) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /kv/{key}", c.handleGet)
	mux.HandleFunc("POST /kv", c.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", c.handleDelete)
}

func (c *StoreController) handleGet(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		GetLatencyMs.Observe(float64(time.Since(start).Milliseconds()))
		GetRequestsTotal.Inc()
	}()

	// r.Context() is already wired to cancel on client disconnect.
	// WithTimeout adds a hard ceiling on top of that — whichever fires first wins.
	ctx, cancel := context.WithTimeout(r.Context(), c.timeouts.Get)
	defer cancel()

	key := r.PathValue("key")

	value, err := c.coordinator.Get(ctx, key)
	if errors.Is(err, coordinator.ErrNotFound) {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "failed to fetch value", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	json.NewEncoder(w).Encode(map[string]string{
		"key":   key,
		"value": string(value),
	})
}

// maxBodyBytes bounds a JSON request body. JSON may need up to 6 bytes to write one
// ("\u0000"), so this admits every value up to coordinator.MaxEntryBytes.
const maxBodyBytes = 6*coordinator.MaxEntryBytes + 1024

type putRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (c *StoreController) handlePut(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		PutLatencyMs.Observe(float64(time.Since(start).Milliseconds()))
		PutRequestsTotal.Inc()
	}()

	ctx, cancel := context.WithTimeout(r.Context(), c.timeouts.Put)
	defer cancel()

	var body putRequest
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body)
	if tooBig := new(http.MaxBytesError); errors.As(err, &tooBig) {
		http.Error(w, "request body is too large", http.StatusRequestEntityTooLarge)
		return
	} else if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	if body.Key == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}

	err = c.coordinator.Put(ctx, body.Key, []byte(body.Value))
	if errors.Is(err, coordinator.ErrTooLarge) {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	} else if err != nil {
		http.Error(w, "failed to put key-value", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (c *StoreController) handleDelete(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		DeleteLatencyMs.Observe(float64(time.Since(start).Milliseconds()))
		DeleteRequestsTotal.Inc()
	}()

	ctx, cancel := context.WithTimeout(r.Context(), c.timeouts.Delete)
	defer cancel()

	key := r.PathValue("key")

	err := c.coordinator.Delete(ctx, key)
	if errors.Is(err, coordinator.ErrNotFound) {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "failed to delete key", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}
