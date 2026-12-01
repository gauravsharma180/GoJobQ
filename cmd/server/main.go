// Command server runs the job queue with its REST API.
//
//	go run ./cmd/server -workers 8 -queue 500
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gaurav/gojobq/internal/api"
	"github.com/gaurav/gojobq/internal/handlers"
	"github.com/gaurav/gojobq/internal/pool"
	"github.com/gaurav/gojobq/internal/store"
)

func main() {
	var (
		addr         = flag.String("addr", ":8080", "HTTP listen address")
		workers      = flag.Int("workers", 4, "number of worker goroutines")
		queueSize    = flag.Int("queue", 100, "job queue (channel) capacity")
		retries      = flag.Int("retries", 3, "default max retries per job")
		jobTimeout   = flag.Duration("job-timeout", 30*time.Second, "per-attempt timeout")
		baseBackoff  = flag.Duration("backoff", 500*time.Millisecond, "base retry backoff")
		maxBackoff   = flag.Duration("max-backoff", 30*time.Second, "max retry backoff")
		drainTimeout = flag.Duration("drain-timeout", 20*time.Second, "how long shutdown waits for jobs")
		debug        = flag.Bool("debug", false, "debug logging")
	)
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	st := store.New()
	p := pool.New(pool.Config{
		Workers:           *workers,
		QueueSize:         *queueSize,
		JobTimeout:        *jobTimeout,
		DefaultMaxRetries: *retries,
		BaseBackoff:       *baseBackoff,
		MaxBackoff:        *maxBackoff,
		Logger:            log,
	}, st)
	handlers.RegisterAll(p)
	p.Start()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(p, st, log).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// ctx is cancelled on the first SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-errCh:
		log.Error("server error", "err", err)
		os.Exit(1)
	}
	stop() // restore default signal handling: a second Ctrl+C kills immediately

	// 1. Stop accepting HTTP requests, let in-flight requests finish.
	httpCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := srv.Shutdown(httpCtx); err != nil {
		log.Warn("http shutdown", "err", err)
	}
	cancel()

	// 2. Drain the job queue, then force-cancel whatever is left.
	drainCtx, cancel := context.WithTimeout(context.Background(), *drainTimeout)
	defer cancel()
	if err := p.Shutdown(drainCtx); err != nil {
		log.Warn("pool shutdown forced", "err", err)
	}
	log.Info("bye", "stats", p.Stats())
}
