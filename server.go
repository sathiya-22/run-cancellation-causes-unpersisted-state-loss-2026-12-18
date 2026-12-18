package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
)

type Server struct {
	engine *AgentEngine
	store  *CheckpointStore
}

func NewServer(engine *AgentEngine, store *CheckpointStore) *Server {
	return &Server{engine: engine, store: store}
}

func (s *Server) RegisterRoutes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/run/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			RunID       string                 `json:"run_id"`
			InitialNode string                 `json:"initial_node"`
			State       map[string]interface{} `json:"state"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		s.engine.StartRun(context.Background(), req.RunID, req.InitialNode, req.State)
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]string{"status": "run started", "run_id": req.RunID})
	})

	mux.HandleFunc("/run/cancel", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req struct {
			RunID string `json:"run_id"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if err := s.engine.CancelRun(req.RunID); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "run cancelled gracefully, state preserved", "run_id": req.RunID})
	})

	mux.HandleFunc("/checkpoints/unpersisted", func(w http.ResponseWriter, r *http.Request) {
		runID := r.URL.Query().Get("run_id")
		if runID == "" {
			http.Error(w, "run_id query parameter required", http.StatusBadRequest)
			return
		}

		records, err := s.store.GetUnpersisted(runID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(records)
	})

	return mux
}
