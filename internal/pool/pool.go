// Package pool runs jobs on a fixed set of worker goroutines fed by a
// buffered channel, retries failures with timer-driven backoff, and
// shuts down gracefully.
package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gaurav/gojobq/internal/job"
	"github.com/gaurav/gojobq/internal/store"
)

var (
	ErrQueueFull    = errors.New("queue is full")
	ErrShuttingDown = errors.New("pool is shutting down")
	ErrUnknownType  = errors.New("no handler registered for job type")
	ErrNotStarted   = errors.New("pool not started")
)

type attemptKey struct{}

// Attempt returns the 1-based attempt number of the job running under ctx.
func Attempt(ctx context.Context) int {
	n, _ := ctx.Value(attemptKey{}).(int)
	return n
}

// Handler executes one job. It must respect ctx: the context carries the
// per-job timeout and is cancelled on forced shutdown.
type Handler func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

type Config struct {
	Workers           int           // number of worker goroutines
	QueueSize         int           // buffered channel capacity
	JobTimeout        time.Duration // per-attempt deadline
	DefaultMaxRetries int           // used when a submit passes a negative value
	BaseBackoff       time.Duration // first retry delay (before jitter)
	MaxBackoff        time.Duration // cap on retry delay
	Logger            *slog.Logger
}

func (c *Config) setDefaults() {
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.QueueSize <= 0 {
		c.QueueSize = 100
	}
	if c.JobTimeout <= 0 {
		c.JobTimeout = 30 * time.Second
	}
	if c.DefaultMaxRetries < 0 {
		c.DefaultMaxRetries = 0
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = 500 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 30 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

type Pool struct {
	cfg   Config
	store *store.Store
	log   *slog.Logger

	hmu      sync.RWMutex
	handlers map[string]Handler

	queue chan string // job IDs; workers load the job from the store

	// mu guards closed, so Submit never sends on a closed channel.
	mu     sync.RWMutex
	closed bool

	quit     chan struct{} // closed when shutdown begins; stops retry timers
	quitOnce sync.Once

	workCtx    context.Context // parent of every job context
	cancelWork context.CancelFunc

	workers sync.WaitGroup
	retries sync.WaitGroup
	started atomic.Bool

	m metrics
}

type metrics struct {
	submitted, succeeded, failed, retried, cancelled atomic.Int64
	busy                                             atomic.Int64
	runNanos, runs                                   atomic.Int64
}

// Stats is a point-in-time snapshot exposed by the API.
type Stats struct {
	Workers      int     `json:"workers"`
	Busy         int64   `json:"busy"`
	QueueDepth   int     `json:"queue_depth"`
	QueueCap     int     `json:"queue_capacity"`
	Submitted    int64   `json:"submitted"`
	Succeeded    int64   `json:"succeeded"`
	Failed       int64   `json:"failed"`
	Retried      int64   `json:"retried"`
	Cancelled    int64   `json:"cancelled"`
	AvgAttemptMs float64 `json:"avg_attempt_ms"`
}

func New(cfg Config, s *store.Store) *Pool {
	cfg.setDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &Pool{
		cfg:        cfg,
		store:      s,
		log:        cfg.Logger,
		handlers:   make(map[string]Handler),
		queue:      make(chan string, cfg.QueueSize),
		quit:       make(chan struct{}),
		workCtx:    ctx,
		cancelWork: cancel,
	}
}

// Register binds a handler to a job type. Safe to call at any time.
func (p *Pool) Register(jobType string, h Handler) {
	p.hmu.Lock()
	p.handlers[jobType] = h
	p.hmu.Unlock()
}

func (p *Pool) handler(jobType string) (Handler, bool) {
	p.hmu.RLock()
	defer p.hmu.RUnlock()
	h, ok := p.handlers[jobType]
	return h, ok
}

// Start launches the worker goroutines. Calling it twice is a no-op.
func (p *Pool) Start() {
	if !p.started.CompareAndSwap(false, true) {
		return
	}
	for i := range p.cfg.Workers {
		p.workers.Add(1)
		go p.worker(i)
	}
	p.log.Info("pool started", "workers", p.cfg.Workers, "queue", p.cfg.QueueSize)
}

// Submit creates a job and enqueues it without blocking. maxRetries < 0
// uses the configured default. Returns ErrQueueFull for backpressure.
func (p *Pool) Submit(jobType string, payload json.RawMessage, maxRetries int) (job.Job, error) {
	if !p.started.Load() {
		return job.Job{}, ErrNotStarted
	}
	if _, ok := p.handler(jobType); !ok {
		return job.Job{}, fmt.Errorf("%w: %q", ErrUnknownType, jobType)
	}
	if maxRetries < 0 {
		maxRetries = p.cfg.DefaultMaxRetries
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return job.Job{}, ErrShuttingDown
	}
	// Cheap fast path so a client hammering a full queue doesn't churn
	// the store. Racy by design; the select below is the real check.
	if len(p.queue) == cap(p.queue) {
		return job.Job{}, ErrQueueFull
	}

	j := p.store.Create(job.Job{Type: jobType, Payload: payload, MaxRetries: maxRetries})
	select {
	case p.queue <- j.ID:
		p.m.submitted.Add(1)
		return j, nil
	default:
		p.store.Delete(j.ID) // nothing else has seen this ID yet
		return job.Job{}, ErrQueueFull
	}
}

func (p *Pool) worker(id int) {
	defer p.workers.Done()
	log := p.log.With("worker", id)
	for jobID := range p.queue { // exits when the channel is closed and drained
		p.run(log, jobID)
	}
	log.Debug("worker exiting")
}

func (p *Pool) run(log *slog.Logger, jobID string) {
	// Forced shutdown: don't start new attempts, just mark what's left.
	if p.workCtx.Err() != nil {
		p.finish(jobID, job.StatusCancelled, nil, errors.New("cancelled: forced shutdown"))
		return
	}

	now := time.Now()
	j, err := p.store.Update(jobID, func(j *job.Job) {
		j.Status = job.StatusRunning
		j.Attempts++
		j.StartedAt = &now
		j.NextRunAt = nil
	})
	if err != nil {
		log.Warn("job vanished before run", "job", jobID)
		return
	}

	h, ok := p.handler(j.Type)
	if !ok { // handler was registered at submit time; defensive only
		p.finish(jobID, job.StatusFailed, nil, Permanent(ErrUnknownType))
		return
	}

	p.m.busy.Add(1)
	ctx, cancel := context.WithTimeout(p.workCtx, p.cfg.JobTimeout)
	ctx = context.WithValue(ctx, attemptKey{}, j.Attempts)
	start := time.Now()
	result, runErr := safeCall(ctx, log.With("job", jobID), h, j.Payload)
	if runErr == nil && ctx.Err() != nil {
		runErr = ctx.Err() // handler ignored ctx but we still blew the deadline
	}
	cancel()
	p.m.runNanos.Add(int64(time.Since(start)))
	p.m.runs.Add(1)
	p.m.busy.Add(-1)

	switch {
	case runErr == nil:
		p.finish(jobID, job.StatusSucceeded, result, nil)
		log.Debug("job succeeded", "job", jobID, "attempt", j.Attempts)

	case p.workCtx.Err() != nil:
		p.finish(jobID, job.StatusCancelled, nil, runErr)

	case IsPermanent(runErr) || j.Attempts > j.MaxRetries:
		p.finish(jobID, job.StatusFailed, nil, runErr)
		log.Info("job failed", "job", jobID, "attempts", j.Attempts, "err", runErr)

	default:
		p.scheduleRetry(log, j, runErr)
	}
}

// scheduleRetry parks the job on a timer instead of holding a worker,
// so a slow backoff never reduces throughput for healthy jobs.
func (p *Pool) scheduleRetry(log *slog.Logger, j job.Job, cause error) {
	select {
	case <-p.quit: // shutting down: don't start new timers
		p.finish(j.ID, job.StatusCancelled, nil, fmt.Errorf("shutdown before retry: %w", cause))
		return
	default:
	}

	delay := Backoff(j.Attempts, p.cfg.BaseBackoff, p.cfg.MaxBackoff)
	next := time.Now().Add(delay)
	p.store.Update(j.ID, func(j *job.Job) {
		j.Status = job.StatusRetrying
		j.LastError = cause.Error()
		j.NextRunAt = &next
	})
	p.m.retried.Add(1)
	log.Info("retry scheduled", "job", j.ID, "attempt", j.Attempts, "in", delay.Round(time.Millisecond), "err", cause)

	// Add happens while this worker is still counted in p.workers, and
	// Shutdown waits for workers before retries, so Add never races Wait.
	p.retries.Add(1)
	go func() {
		defer p.retries.Done()
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
			p.requeue(j.ID)
		case <-p.quit:
			p.finish(j.ID, job.StatusCancelled, nil, fmt.Errorf("shutdown during backoff: %w", cause))
		}
	}()
}

func (p *Pool) requeue(jobID string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		p.finish(jobID, job.StatusCancelled, nil, ErrShuttingDown)
		return
	}
	p.store.Update(jobID, func(j *job.Job) { j.Status = job.StatusQueued })
	select {
	case p.queue <- jobID: // blocks under backpressure; that's intended for retries
	case <-p.quit:
		p.finish(jobID, job.StatusCancelled, nil, ErrShuttingDown)
	}
}

func (p *Pool) finish(jobID string, st job.Status, result json.RawMessage, err error) {
	now := time.Now()
	p.store.Update(jobID, func(j *job.Job) {
		j.Status = st
		j.Result = result
		j.FinishedAt = &now
		j.NextRunAt = nil
		if err != nil {
			j.LastError = err.Error()
		}
	})
	switch st {
	case job.StatusSucceeded:
		p.m.succeeded.Add(1)
	case job.StatusFailed:
		p.m.failed.Add(1)
	case job.StatusCancelled:
		p.m.cancelled.Add(1)
	}
}

// safeCall turns a handler panic into an ordinary (retryable) error so
// one bad job can't take down a worker goroutine. The stack trace goes to
// the log only: the returned error is stored on the job and served over
// the API, so it must not carry internals.
func safeCall(ctx context.Context, log *slog.Logger, h Handler, payload json.RawMessage) (res json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("handler panic", "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, payload)
}

// Shutdown stops intake, drains the queue, and waits for workers.
// If ctx expires first, in-flight jobs are cancelled via their context,
// the rest of the queue is marked cancelled, and ctx.Err() is returned.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.quitOnce.Do(func() { close(p.quit) })

	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.workers.Wait() // no new retries can be scheduled after this
		p.retries.Wait() // pending timers exit via p.quit
		close(done)
	}()

	select {
	case <-done:
		p.cancelWork()
		p.log.Info("pool drained cleanly")
		return nil
	case <-ctx.Done():
		p.log.Warn("shutdown deadline hit, cancelling in-flight jobs")
		p.cancelWork()
		<-done
		return ctx.Err()
	}
}

func (p *Pool) Stats() Stats {
	s := Stats{
		Workers:    p.cfg.Workers,
		Busy:       p.m.busy.Load(),
		QueueDepth: len(p.queue),
		QueueCap:   cap(p.queue),
		Submitted:  p.m.submitted.Load(),
		Succeeded:  p.m.succeeded.Load(),
		Failed:     p.m.failed.Load(),
		Retried:    p.m.retried.Load(),
		Cancelled:  p.m.cancelled.Load(),
	}
	if n := p.m.runs.Load(); n > 0 {
		s.AvgAttemptMs = float64(p.m.runNanos.Load()) / float64(n) / 1e6
	}
	return s
}
