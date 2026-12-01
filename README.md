# gojobq

A concurrent job queue in Go with a REST API. Standard library only.

## Highlights

- Built a concurrent Go job queue with goroutine workers, a buffered channel, and a net/http REST API; demonstrated near-linear throughput scaling from 1 to 256 workers in a simulated I/O benchmark.
- Added an early queue-capacity check to reject submissions before job creation under sustained backpressure, reducing unnecessary store writes and allocation churn.
- Implemented exponential-backoff retries, context-based per-attempt timeouts, panic recovery, and graceful queue draining; passed 25 tests under the race detector with 87.5% pool and 91.8% API coverage.
