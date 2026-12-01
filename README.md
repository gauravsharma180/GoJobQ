# gojobq

A concurrent job queue in Go with a REST API, retries, and graceful shutdown. Standard library only, zero dependencies.

```
POST /jobs ──► Submit ──► chan string (buffered) ──► N worker goroutines ──► handler(ctx, payload)
                 │                 ▲                         │
                 ▼                 │ requeue                 ├─ ok        → succeeded
           store (map+RWMutex)     │                         ├─ permanent → failed
                                   └── retry timer ◄─────────┴─ error     → retrying (backoff)
```

## Feature → Go concept map

| Feature | Go concept | Where |
|---|---|---|
| Configurable worker pool | Goroutines, `sync.WaitGroup` | `internal/pool/pool.go` `Start`, `worker` |
| Concurrent job queue | Buffered channels, non-blocking `select` for backpressure | `pool.go` `Submit` |
| Job status tracking | `map` + `sync.RWMutex`, copy-out semantics | `internal/store/store.go` |
| Retry failed jobs | Error wrapping (`errors.As`), `time.Timer`, exponential backoff with jitter | `pool.go` `scheduleRetry`, `backoff.go` |
| Graceful shutdown | `context` cancellation, `signal.NotifyContext`, `sync.Once` | `pool.go` `Shutdown`, `cmd/server/main.go` |
| REST API | `net/http` with Go 1.22 method + wildcard routing, middleware | `internal/api/api.go` |
| Performance benchmarking | `testing.B`, `b.RunParallel`, `b.ReportMetric`, `-race` | `*_bench_test.go`, `store_test.go` |

Extras: per-attempt timeouts via `context.WithTimeout`, panic recovery in workers, attempt number passed through `context.Value`, atomic metrics, structured logging with `log/slog`.

## Run

```bash
make run                      # or: go run ./cmd/server -workers 8 -queue 500
make test                     # go test -race ./...
make bench
```

Flags: `-addr :8080  -workers 4  -queue 100  -retries 3  -job-timeout 30s  -backoff 500ms  -max-backoff 30s  -drain-timeout 20s  -debug`

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/jobs` | `{"type","payload","max_retries"?}` → `202` + `Location`. `400` bad input, `429` queue full (`Retry-After`), `503` shutting down |
| `GET` | `/jobs/{id}` | Job with status, attempts, last error, result, timestamps |
| `GET` | `/jobs?status=failed&limit=20` | Newest first |
| `GET` | `/stats` | Pool metrics + counts by status |
| `GET` | `/healthz` | Liveness |

Demo job types (`internal/handlers`):

```bash
curl -XPOST localhost:8080/jobs -d '{"type":"sleep","payload":{"ms":500}}'                    # I/O-bound
curl -XPOST localhost:8080/jobs -d '{"type":"hash","payload":{"input":"hi","rounds":200000}}' # CPU-bound
curl -XPOST localhost:8080/jobs -d '{"type":"flaky","payload":{"fail_times":2},"max_retries":3}' # watch retries
curl localhost:8080/stats
```

Job lifecycle: `queued → running → succeeded | failed | retrying → queued → ...`, and `cancelled` if shutdown cuts it off.

## Design decisions

**Channel carries IDs, not `*Job`.** The store is the single source of truth. Workers load and mutate jobs only through `store.Update`, which runs the mutation under the write lock, so there's no shared pointer between an API reader and a worker.

**Retries don't hold a worker.** A failed job is parked on its own `time.Timer` goroutine and requeued when it fires. A 30-second backoff never takes a worker out of rotation, so healthy jobs keep full throughput.

**Backpressure instead of unbounded growth.** `Submit` never blocks. A full channel returns `ErrQueueFull`, which becomes HTTP 429 with `Retry-After`. A cheap `len == cap` check runs before touching the store, which cut allocations under sustained backpressure from ~3600 to 11 per job.

**Permanent vs transient errors.** Handlers wrap non-retryable failures with `pool.Permanent(err)`; bad payloads fail immediately instead of burning retries.

**Shutdown ordering (the subtle part).**
1. Close `quit` (stops retry timers from scheduling more work).
2. Under the write lock, set `closed` and close the queue. `Submit` and `requeue` check `closed` under the read lock, so nothing can ever send on a closed channel.
3. Wait for workers to drain the queue, *then* wait for retry goroutines. This order matters: retries are only scheduled by workers, so once workers exit no more `retries.Add` can happen, which avoids the `WaitGroup` Add-during-Wait race.
4. If the drain deadline passes, cancel the parent context of every job. In-flight handlers see `ctx.Done()`, remaining queued jobs are marked `cancelled` without running.

In `main`, HTTP shuts down first (stop intake), then the pool drains. A second Ctrl+C kills immediately.

## Benchmarks

2 vCPU Linux, Go 1.24, `go test -bench=. -benchtime=3000x ./internal/...`

| Benchmark | Workers | Throughput | Note |
|---|---|---|---|
| No-op jobs (pure overhead) | 1 / 4 / 16 | ~280k–315k jobs/s | ~3.2 µs per job end to end, 11 allocs |
| I/O-bound (1 ms sleep) | 1 | 678 jobs/s | |
| | 8 | 5.4k jobs/s | ~8x |
| | 64 | 40k jobs/s | ~59x |
| | 256 | 142k jobs/s | scales with workers since goroutines park |
| CPU-bound (spin loop) | 1 | 28k jobs/s | |
| | 2 (= cores) | 47k jobs/s | |
| | 16 | 63k jobs/s | plateaus: more workers than cores doesn't help |
| Store `Get` parallel | | 89 ns/op, 0 allocs | RWMutex read path |
| Store `Update` parallel | | 187 ns/op, 0 allocs | |

Takeaway: size the pool by workload. I/O-bound work scales far past core count; CPU-bound work saturates near `GOMAXPROCS`.

## Tests

`go test -race ./...` covers: success path, retry-then-succeed, retries exhausted, permanent errors skip retry, panic recovery keeps the worker alive, per-job timeout, backpressure, peak concurrency equals worker count, graceful drain, forced shutdown cancels in-flight jobs, shutdown doesn't hang on a 1-hour retry timer, idempotent shutdown, concurrent store updates lose nothing, and API status codes (202/400/404/405/429/503).

## Layout

```
cmd/server/          entrypoint, flags, signal handling
internal/job/        Job model + status enum
internal/store/      map + RWMutex registry
internal/pool/       workers, queue, retries, shutdown, benchmarks
internal/api/        net/http handlers + middleware
internal/handlers/   demo job types
```

## Possible next steps

Persistence (BoltDB or Postgres with `SELECT ... FOR UPDATE SKIP LOCKED`), priority queues, dead-letter queue, Prometheus `/metrics`, job TTL and cleanup of finished jobs.
