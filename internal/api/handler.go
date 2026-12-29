package api

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"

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

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request){
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil{
		http.Error(w, "Invalid job id", http.StatusBadRequest)
		return
	}

	job, err := h.store.GetJobByID(r.Context(), id)
	if err != nil{
		log.Printf("get job %d error %v", id, err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	if job == nil{
		http.Error(w,"job not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(job); err != nil{
		log.Printf("encode job %d error: %v", id, err)
	}
}

func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request){
	status := r.URL.Query().Get("status")

	jobs, err := h.store.ListJobs(r.Context(), status, 50)
	if err != nil{
		log.Printf("list jobs error: %v", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(jobs); err != nil{
		log.Printf("encode jobs error: %v", err)
	}
}