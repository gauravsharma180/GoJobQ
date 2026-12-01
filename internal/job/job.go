// Package job defines the Job model shared by the store, pool and API.
package job

import (
	"encoding/json"
	"time"
)

// Status is the lifecycle state of a job.
type Status string

const (
	StatusQueued    Status = "queued"    // waiting in the channel for a worker
	StatusRunning   Status = "running"   // a worker is executing it
	StatusRetrying  Status = "retrying"  // failed, waiting on a backoff timer
	StatusSucceeded Status = "succeeded" // finished without error
	StatusFailed    Status = "failed"    // exhausted retries or hit a permanent error
	StatusCancelled Status = "cancelled" // dropped during shutdown before it could finish
)

// Terminal reports whether no further transitions will happen.
func (s Status) Terminal() bool {
	return s == StatusSucceeded || s == StatusFailed || s == StatusCancelled
}

// Job is a unit of work. Values are copied in and out of the store,
// so callers never share a *Job with a running worker.
type Job struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Status     Status          `json:"status"`
	Attempts   int             `json:"attempts"`
	MaxRetries int             `json:"max_retries"`
	LastError  string          `json:"last_error,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
	StartedAt  *time.Time      `json:"started_at,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	NextRunAt  *time.Time      `json:"next_run_at,omitempty"`
}
