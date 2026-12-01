package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gaurav/gojobq/internal/job"
	"github.com/gaurav/gojobq/internal/store"
)

func newTestPool(t *testing.T, cfg Config) (*Pool, *store.Store) {
	t.Helper()
	if cfg.BaseBackoff == 0 {
		cfg.BaseBackoff = 5 * time.Millisecond
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 20 * time.Millisecond
	}
	s := store.New()
	p := New(cfg, s)
	p.Register("ok", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`"done"`), nil
	})
	// fails until attempt > N, where N is the payload integer
	p.Register("flaky", func(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
		var n int
		json.Unmarshal(raw, &n)
		if Attempt(ctx) <= n {
			return nil, fmt.Errorf("fail %d", Attempt(ctx))
		}
		return nil, nil
	})
	p.Register("sleep", func(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
		var ms int
		json.Unmarshal(raw, &ms)
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	p.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p.Shutdown(ctx)
	})
	return p, s
}

func waitStatus(t *testing.T, s *store.Store, id string, want job.Status) job.Job {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		j, _ := s.Get(id)
		if j.Status == want {
			return j
		}
		time.Sleep(2 * time.Millisecond)
	}
	j, _ := s.Get(id)
	t.Fatalf("job %s: want status %s, got %s (%+v)", id, want, j.Status, j)
	return j
}

func TestSucceeds(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 2})
	j, err := p.Submit("ok", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := waitStatus(t, s, j.ID, job.StatusSucceeded)
	if got.Attempts != 1 || string(got.Result) != `"done"` || got.FinishedAt == nil {
		t.Fatalf("unexpected job: %+v", got)
	}
}

func TestUnknownType(t *testing.T) {
	p, _ := newTestPool(t, Config{})
	if _, err := p.Submit("nope", nil, 0); !errors.Is(err, ErrUnknownType) {
		t.Fatalf("want ErrUnknownType, got %v", err)
	}
}

func TestRetryThenSucceed(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 2})
	j, _ := p.Submit("flaky", json.RawMessage(`2`), 3)
	got := waitStatus(t, s, j.ID, job.StatusSucceeded)
	if got.Attempts != 3 {
		t.Fatalf("want 3 attempts, got %d", got.Attempts)
	}
	if p.Stats().Retried != 2 {
		t.Fatalf("want 2 retries, got %d", p.Stats().Retried)
	}
}

func TestRetriesExhausted(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 1})
	j, _ := p.Submit("flaky", json.RawMessage(`10`), 2)
	got := waitStatus(t, s, j.ID, job.StatusFailed)
	if got.Attempts != 3 || got.LastError == "" {
		t.Fatalf("want 3 attempts with error, got %+v", got)
	}
}

func TestPermanentErrorSkipsRetry(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 1})
	p.Register("bad", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, Permanent(errors.New("bad input"))
	})
	j, _ := p.Submit("bad", nil, 5)
	got := waitStatus(t, s, j.ID, job.StatusFailed)
	if got.Attempts != 1 {
		t.Fatalf("permanent error was retried: %d attempts", got.Attempts)
	}
}

func TestPanicIsRecovered(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 1})
	p.Register("boom", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		panic("kaboom")
	})
	j, _ := p.Submit("boom", nil, 0)
	got := waitStatus(t, s, j.ID, job.StatusFailed)
	// The stack trace belongs in the log, not in the API-visible job.
	if got.LastError != "handler panic: kaboom" {
		t.Fatalf("last_error should be the bare panic message, got %q", got.LastError)
	}

	// The single worker must still be alive.
	j2, _ := p.Submit("ok", nil, 0)
	waitStatus(t, s, j2.ID, job.StatusSucceeded)
}

func TestJobTimeout(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 1, JobTimeout: 20 * time.Millisecond})
	j, _ := p.Submit("sleep", json.RawMessage(`1000`), 0)
	got := waitStatus(t, s, j.ID, job.StatusFailed)
	if got.LastError != context.DeadlineExceeded.Error() {
		t.Fatalf("want deadline error, got %q", got.LastError)
	}
}

func TestQueueFullBackpressure(t *testing.T) {
	p, _ := newTestPool(t, Config{Workers: 1, QueueSize: 2})
	gate := make(chan struct{})
	p.Register("block", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		<-gate
		return nil, nil
	})
	defer close(gate)

	var full int
	for range 10 {
		if _, err := p.Submit("block", nil, 0); errors.Is(err, ErrQueueFull) {
			full++
		}
	}
	// 1 running + 2 buffered = 3 accepted at most.
	if full < 7 {
		t.Fatalf("expected backpressure, only %d rejections", full)
	}
}

func TestWorkerCountBoundsConcurrency(t *testing.T) {
	const workers = 3
	p, s := newTestPool(t, Config{Workers: workers, QueueSize: 100})
	var cur, peak atomic.Int64
	p.Register("track", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		n := cur.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
		cur.Add(-1)
		return nil, nil
	})
	ids := make([]string, 30)
	for i := range ids {
		j, err := p.Submit("track", nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = j.ID
	}
	for _, id := range ids {
		waitStatus(t, s, id, job.StatusSucceeded)
	}
	if peak.Load() != workers {
		t.Fatalf("want peak concurrency %d, got %d", workers, peak.Load())
	}
}

func TestGracefulShutdownDrainsQueue(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 2, QueueSize: 50})
	var ids []string
	for range 20 {
		j, _ := p.Submit("sleep", json.RawMessage(`5`), 0)
		ids = append(ids, j.ID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("clean shutdown returned %v", err)
	}
	for _, id := range ids {
		if j, _ := s.Get(id); j.Status != job.StatusSucceeded {
			t.Fatalf("job %s not drained: %s", id, j.Status)
		}
	}
	if _, err := p.Submit("ok", nil, 0); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("submit after shutdown: want ErrShuttingDown, got %v", err)
	}
}

func TestForcedShutdownCancelsInFlight(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 2, QueueSize: 50})
	var ids []string
	for range 10 {
		j, _ := p.Submit("sleep", json.RawMessage(`5000`), 0)
		ids = append(ids, j.ID)
	}
	time.Sleep(10 * time.Millisecond) // let two start running

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("forced shutdown took too long")
	}
	for _, id := range ids {
		if j, _ := s.Get(id); j.Status != job.StatusCancelled {
			t.Fatalf("job %s: want cancelled, got %s", id, j.Status)
		}
	}
}

func TestShutdownStopsPendingRetry(t *testing.T) {
	p, s := newTestPool(t, Config{Workers: 1, BaseBackoff: time.Hour, MaxBackoff: time.Hour})
	j, _ := p.Submit("flaky", json.RawMessage(`1`), 3)
	waitStatus(t, s, j.ID, job.StatusRetrying)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown blocked on a retry timer: %v", err)
	}
	if got, _ := s.Get(j.ID); got.Status != job.StatusCancelled {
		t.Fatalf("want cancelled, got %s", got.Status)
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	p, _ := newTestPool(t, Config{})
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() { defer wg.Done(); p.Shutdown(context.Background()) }()
	}
	wg.Wait()
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second
	for attempt, wantMax := range map[int]time.Duration{1: 100, 2: 200, 3: 400, 4: 800, 5: 1000, 10: 1000} {
		for range 50 {
			d := Backoff(attempt, base, max)
			hi := wantMax * time.Millisecond
			if d < hi/2 || d > hi {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, hi/2, hi)
			}
		}
	}
}
