# gojobq

A concurrent job queue in Go with a REST API. Standard library only.

## What it does

- Accepts jobs over HTTP and runs them on a fixed pool of worker goroutines fed by a buffered channel.
- Tracks every job's status, attempts, last error, result and timestamps.
- Rejects new jobs with `429` when the queue is full, without creating the job.
- Retries failed jobs with exponential backoff and jitter, up to a per-job retry limit. Errors marked permanent are not retried.
- Applies a timeout to each attempt.
- Recovers from handler panics and keeps the worker running.
- On shutdown, stops accepting jobs, drains the queue, and cancels whatever is still running when the drain deadline passes.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Submit a job: `{"type", "payload", "max_retries"?}`. Returns `202` with a `Location` header. `400` invalid input, `429` queue full, `503` shutting down. |
| `GET` | `/jobs/{id}` | Get one job. |
| `GET` | `/jobs?status=&limit=` | List jobs, newest first, optionally filtered by status. |
| `GET` | `/stats` | Worker, queue and job-count metrics. |
| `GET` | `/healthz` | Liveness check. |

## Job types

- `sleep`: waits `ms` milliseconds (simulated I/O).
- `hash`: applies SHA-256 `rounds` times (simulated CPU work).
- `flaky`: fails its first `fail_times` attempts, then succeeds.

## Job statuses

`queued`, `running`, `retrying`, `succeeded`, `failed`, `cancelled`
