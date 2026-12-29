package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gowtham-sekar/job-queue/internal/api"
	"github.com/gowtham-sekar/job-queue/internal/store"
	"github.com/gowtham-sekar/job-queue/internal/worker"
)

func main() {
	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		connString = "postgres://postgres:password@127.0.0.1:5433/job_queue?sslmode=disable"
	}

	dbctx, dbcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dbcancel()

	s, err := store.New(dbctx, connString)
	if err != nil {
		log.Fatalf("failed to connect to Database: %v", err)
	}
	defer s.Close()
	log.Println("Connected to DataBase")

	h := api.NewHandler(s)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.Enqueue)
	mux.HandleFunc("GET /jobs/{id}", h.GetJob)
	mux.HandleFunc("GET /jobs", h.ListJobs)

	srv := &http.Server{
		Addr: ":8080",
		Handler: mux,
		ReadHeaderTimeout: 5*time.Second,
		WriteTimeout: 10*time.Second,
		IdleTimeout: 60*time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	const numWorkers = 3

	var wg sync.WaitGroup
	for i := 1; i <= numWorkers; i++{
		w := worker.New(i, s)
		wg.Add(1)
		go func ()  {
			defer wg.Done()
			w.Start(ctx)
		}()
	}

	wg.Add(1)
	go func ()  {
		defer wg.Done()
		worker.RunReaper(ctx, s, 30*time.Second, 5*time.Minute)
	}()
	

	go func(){
		log.Println("listening to port :8080")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed){
			log.Fatalf("server error: %v", err)
		}
	}()

	<- ctx.Done()
	log.Println("Shutting down gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil{
		log.Fatalf("graceful shutdown failed: %v", err)
	}

	wg.Wait()
	log.Println("Server stopped cleanly")
}
