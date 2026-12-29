package api

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/gowtham-sekar/job-queue/internal/store"
)

type Handler struct{
	store *store.Store
}

func NewHandler(s *store.Store) *Handler{
	return &Handler{store: s}
}

type enqueueRequest struct{
	Type string `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func(h *Handler) Enqueue(w http.ResponseWriter, r *http.Request){
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	var req enqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil{
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.Type == ""{
		http.Error(w, "type is required", http.StatusBadRequest)
		return
	}

	if len(req.Payload) == 0{
		req.Payload = json.RawMessage(`{}`)
	}

	id, err := h.store.Enqueue(r.Context(), req.Type, req.Payload)
	if err != nil {
		log.Printf("enqueue error: %v", err) // add this line
		http.Error(w, "failed to enqueue job", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string] any{
		"id" : id,
		"status" : "pending",
	})
}