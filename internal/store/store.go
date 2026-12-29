package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{
	pool *pgxpool.Pool
}

type Job struct{
	ID          int64           `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   string          `json:"last_error"`
}

func New(ctx context.Context, connString string) (*Store, error){
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, err

	}
	
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	const CreateTableQuery = `
	CREATE TABLE IF NOT EXISTS jobs (
		id           BIGSERIAL PRIMARY KEY,
		type         TEXT NOT NULL,
		payload      JSONB NOT NULL,
		status       TEXT NOT NULL DEFAULT 'pending',
		attempts     INT NOT NULL DEFAULT 0,
		max_attempts INT NOT NULL DEFAULT 3,
		run_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		last_error   TEXT NOT NULL DEFAULT '',
		created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
	
	CREATE INDEX IF NOT EXISTS idx_jobs_pending
    ON jobs (status, run_at)
    WHERE status = 'pending';`

	if _, err := pool.Exec(ctx, CreateTableQuery); err != nil{
		pool.Close()
		return nil, fmt.Errorf("failed to create table: %w", err)
	}
	return &Store{pool: pool}, nil
}

func(s *Store) Close(){
	s.pool.Close()
}

func(s *Store) Enqueue(ctx context.Context, jobType string, payload []byte) (int64, error){
	const query = `
		INSERT INTO jobs (type, payload)
		VALUES ($1, $2)
		RETURNING id;
	`

	var id int64
	if err := s.pool.QueryRow(ctx, query, jobType, payload).Scan(&id); err != nil{
		return 0, fmt.Errorf("failed to enqueue job: %w", err)
	}
	return id, nil
}

func(s *Store) ClaimNextJob(ctx context.Context) (*Job, error){
	const query = `
		UPDATE jobs
		SET status = 'running',
			attempts = attempts + 1,
			updated_at = NOW()
		WHERE id = (
			SELECT id FROM jobs
			WHERE status = 'pending' AND run_at <= NOW()
			ORDER BY run_at ASC, id ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, type, payload, status, attempts, max_attempts, last_error;
	`

	var j Job
	err := s.pool.QueryRow(ctx, query).Scan(
		&j.ID, &j.Type, &j.Payload, &j.Status, &j.Attempts, &j.MaxAttempts, &j.LastError)
	
	if err != nil{
		if errors.Is(err, pgx.ErrNoRows){
			return nil, nil
		}
		return nil, fmt.Errorf("failed to claim job: %w", err)
	}

	return &j, nil
}

func(s *Store) MarkDone(ctx context.Context, id int64) error{
	const query = `
		UPDATE jobs
		SET status = 'done',
			updated_at = NOW()
		WHERE id = $1;
	`

	_, err := s.pool.Exec(ctx, query, id)
	return err
}

func (s *Store) MarkFailed(ctx context.Context, id int64, errMsg string, backoff time.Duration) error{
	const query = `
		UPDATE jobs
		SET status = CASE
				WHEN attempts >= max_attempts THEN 'dead'
				ELSE 'pending'
			END,
			run_at = CASE
				WHEN attempts >= max_attempts THEN run_at
				ELSE NOW() + $3::interval
			END,
			last_error = $2,
			updated_at = NOW()
		WHERE id = $1;
	`

	_, err := s.pool.Exec(ctx, query, id, errMsg, backoff.String())
	if err != nil{
		return fmt.Errorf("failed to mark job %d: %w", id, err)
	}
	return nil
}

func(s *Store) GetJobByID(ctx context.Context, id int64) (*Job, error){
	const query = `
		SELECT id, type, payload, status, attempts, max_attempts, last_error
		FROM jobs
		WHERE id = $1;
	`
	var j Job
	err := s.pool.QueryRow(ctx, query, id).Scan(
		&j.ID,
		&j.Type,
		&j.Payload,
		&j.Status,
		&j.Attempts,
		&j.MaxAttempts,
		&j.LastError,
	)

	if err != nil{
		if errors.Is(err, pgx.ErrNoRows){
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get job %d: %w", j.ID, err)
	}

	return &j, nil
}

func(s *Store) ListJobs(ctx context.Context, status string, limit int) ([]Job, error){
	var (
		rows pgx.Rows
		err error
	)

	if status != ""{
		rows, err = s.pool.Query(ctx, `
			SELECT id, type, payload, status, attempts, max_attempts, last_error
			FROM jobs
			WHERE status = $1
			ORDER BY id DESC
			LIMIT $2;
		`, status, limit)
	} else{
		rows, err = s.pool.Query(ctx, `
			SELECT id, type, payload, status, attempts, max_attempts, last_error
			FROM jobs
			ORDER BY id DESC
			LIMIT $1;
		`,limit)
	}

	if err != nil{
		return nil, fmt.Errorf("failed to list jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]Job, 0)
	for rows.Next(){
		var j Job
		if err := rows.Scan(
			&j.ID,
			&j.Type,
			&j.Payload,
			&j.Status,
			&j.Attempts,
			&j.MaxAttempts,
			&j.LastError,
		); err != nil{
			return nil, fmt.Errorf("failed to scan job: %w", err)
		}
		jobs = append(jobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row iteration error: %w", err)
	}

	return jobs, nil
	
}

func(s *Store) ReapStruckJobs(ctx context.Context, timeout time.Duration) (int64, error){
	const query = `
		UPDATE jobs
		SET status = 'pending',
			updated_at = NOW(),
			last_error = 'reaped after worker timeout'
		WHERE status = 'running'
			AND updated_at < NOW() -$1::interval;
	`
	tag, err := s.pool.Exec(ctx, query, timeout.String())
	if err != nil{
		return 0, fmt.Errorf("failed to reap struck jobs: %w", err)
	}
	return tag.RowsAffected(), nil
}