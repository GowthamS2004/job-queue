package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/gowtham-sekar/job-queue/internal/store"
)

type Worker struct {
	id    int
	store *store.Store
}

type sleepPayload struct {
	Seconds int `json:"seconds"`
}

func New(id int, s *store.Store) *Worker {
	return &Worker{
		id:    id,
		store: s}
}

func (w *Worker) Start(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[worker %d] shutting down", w.id)
			return
		case <-ticker.C:
			job, err := w.store.ClaimNextJob(ctx)
			if err != nil {
				log.Printf("claim error: %v", err)
				continue
			}
			if job == nil {
				continue
			}

			log.Printf("[worker %d] processing job %d (type=%s, attempts=%d)", w.id, job.ID, job.Type, job.Attempts)
			if err := w.process(ctx, job); err != nil {
				backoff := calculateBackoff(job.Attempts)
				log.Printf("job %d failed (attempt %d/%d): %v", job.ID, job.Attempts, job.MaxAttempts, err)

				if markErr := w.store.MarkFailed(ctx, job.ID, err.Error(), backoff); markErr != nil {
					log.Printf("mark failed error for job %d: %v", job.ID, markErr)
				}
				continue
			}

			if err := w.store.MarkDone(ctx, job.ID); err != nil {
				log.Printf("mark done error for job %d: %v", job.ID, err)
				continue
			}

			log.Printf("[worker %d] job %d done", w.id, job.ID)
		}
	}
}

func (w *Worker) process(ctx context.Context, job *store.Job) error {
	switch job.Type {
	case "sleep":
		var p sleepPayload

		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return fmt.Errorf("invalid sleep payload: %w", err)
		}

		if p.Seconds <= 0 {
			return fmt.Errorf("sleep seconds must be positive, got %d", p.Seconds)
		}

		log.Printf("job %d sleep for %d seconds", job.ID, p.Seconds)

		select {
		case <-time.After(time.Duration(p.Seconds) * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}

	default:
		return fmt.Errorf("unknown job type: %s", job.Type)
	}
}

func calculateBackoff(attempts int) time.Duration {
	secs := 1 << attempts
	if secs > 60 {
		secs = 60
	}

	return time.Duration(secs) * time.Second
}

func RunReaper(ctx context.Context, s *store.Store, interval, timeout time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("[reaper] shutting down")
			return
		case <-ticker.C:
			count, err := s.ReapStruckJobs(ctx, timeout)
			if err != nil {
				log.Printf("[reaper] error: %v", err)
				continue
			}
			if count > 0 {
				log.Printf("[reaper] reset %d stuck job(s) back to pending", count)
			}
		}
	}
}
