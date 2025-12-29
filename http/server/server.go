package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/aixiasang/bitcask/redis"
)

// Server HTTP server
type Server struct {
	db         *bitcask.DB
	addr       string
	server     *http.Server
	mu         sync.RWMutex
	closed     bool
	redisLayer *redis.HTTPHandler
}

// New creates HTTP server
func New(db *bitcask.DB, addr string) *Server {
	s := &Server{
		db:   db,
		addr: addr,
	}
	s.redisLayer = redis.NewHTTPHandler(db)
	return s
}

// Start starts HTTP server
func (s *Server) Start() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("server is closed")
	}
	s.mu.Unlock()

	mux := http.NewServeMux()

	// Bitcask core API
	mux.HandleFunc("/api/v1/kv/", s.handleKV)
	mux.HandleFunc("/api/v1/keys", s.handleKeys)
	mux.HandleFunc("/api/v1/batch", s.handleBatch)
	mux.HandleFunc("/api/v1/stat", s.handleStat)
	mux.HandleFunc("/api/v1/merge", s.handleMerge)

	// Redis compatible API
	mux.HandleFunc("/api/v1/redis/", s.redisLayer.Handle)

	// Health check
	mux.HandleFunc("/health", s.handleHealth)

	s.server = &http.Server{
		Addr:         s.addr,
		Handler:      s.corsMiddleware(s.loggingMiddleware(mux)),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("HTTP server starting on %s", s.addr)
	return s.server.ListenAndServe()
}

// Close closes server
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	if s.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.server.Shutdown(ctx)
	}
	return nil
}

// corsMiddleware CORS middleware
func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// loggingMiddleware logging middleware
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %v", r.Method, r.URL.Path, time.Since(start))
	})
}

// Response common response structure
type Response struct {
	Success bool        `json:"success"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

// writeJSON writes JSON response
func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// writeSuccess writes success response
func writeSuccess(w http.ResponseWriter, data interface{}) {
	writeJSON(w, http.StatusOK, Response{Success: true, Data: data})
}

// writeError writes error response
func writeError(w http.ResponseWriter, status int, err string) {
	writeJSON(w, status, Response{Success: false, Error: err})
}

// handleHealth handles health check
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeSuccess(w, map[string]string{"status": "ok"})
}

// handleKV handles KV operations /api/v1/kv/{key}
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/kv/")
	if key == "" && r.Method != "GET" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	switch r.Method {
	case "GET":
		s.handleGet(w, r, key)
	case "PUT", "POST":
		s.handlePut(w, r, key)
	case "DELETE":
		s.handleDelete(w, r, key)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// handleGet gets value
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	value, err := s.db.Get([]byte(key))
	if err != nil {
		if err == bitcask.ErrKeyNotFound {
			writeError(w, http.StatusNotFound, "key not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	if r.URL.Query().Get("raw") == "true" {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(value)
		return
	}

	writeSuccess(w, map[string]interface{}{
		"key":   key,
		"value": string(value),
	})
}

// handlePut sets value
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read body")
		return
	}
	defer r.Body.Close()

	var value []byte
	contentType := r.Header.Get("Content-Type")

	if strings.Contains(contentType, "application/json") {
		var req struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON")
			return
		}
		value = []byte(req.Value)
	} else {
		value = body
	}

	if err := s.db.Put([]byte(key), value); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeSuccess(w, map[string]string{"key": key, "status": "created"})
}

// handleDelete deletes key
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	if err := s.db.Delete([]byte(key)); err != nil {
		if err == bitcask.ErrKeyNotFound {
			writeError(w, http.StatusNotFound, "key not found")
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	writeSuccess(w, map[string]string{"key": key, "status": "deleted"})
}

// handleKeys gets all keys
func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	prefix := r.URL.Query().Get("prefix")
	limitStr := r.URL.Query().Get("limit")
	limit := 1000

	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	keys := s.db.ListKeys()
	result := make([]string, 0, limit)

	for _, k := range keys {
		keyStr := string(k)
		if prefix != "" && !strings.HasPrefix(keyStr, prefix) {
			continue
		}
		result = append(result, keyStr)
		if len(result) >= limit {
			break
		}
	}

	writeSuccess(w, map[string]interface{}{
		"keys":  result,
		"count": len(result),
	})
}

// BatchRequest batch operation request
type BatchRequest struct {
	Operations []BatchOperation `json:"operations"`
}

// BatchOperation single batch operation
type BatchOperation struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

// handleBatch handles batch operations
func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req BatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	defer r.Body.Close()

	if len(req.Operations) == 0 {
		writeError(w, http.StatusBadRequest, "no operations provided")
		return
	}

	wb := s.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, op := range req.Operations {
		switch strings.ToLower(op.Op) {
		case "put":
			if err := wb.Put([]byte(op.Key), []byte(op.Value)); err != nil {
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
		case "delete":
			if err := wb.Delete([]byte(op.Key)); err != nil {
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
		default:
			writeError(w, http.StatusBadRequest, fmt.Sprintf("unknown operation: %s", op.Op))
			return
		}
	}

	if err := wb.Commit(); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeSuccess(w, map[string]interface{}{
		"status":     "committed",
		"operations": len(req.Operations),
	})
}

// handleStat gets statistics
func (s *Server) handleStat(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	stat := s.db.Stat()
	writeSuccess(w, map[string]interface{}{
		"key_num":          stat.KeyNum,
		"data_file_num":    stat.DataFileNum,
		"disk_size":        stat.DiskSize,
		"reclaimable_size": stat.ReclaimableSize,
	})
}

// handleMerge triggers merge
func (s *Server) handleMerge(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	if err := s.db.Merge(); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeSuccess(w, map[string]string{"status": "merge completed"})
}
