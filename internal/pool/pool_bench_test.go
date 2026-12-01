package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gaurav/gojobq/internal/store"
)

// benchPool builds a pool whose single handler calls work() then marks
// the job done on wg, so the benchmark can time end-to-end completion.
func benchPool(b *testing.B, workers int, work func()) (*Pool, *sync.WaitGroup) {
	b.Helper()
	var wg sync.WaitGroup
	p := New(Config{Workers: workers, QueueSize: 1024}, store.New())
	p.Register("w", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		work()
		wg.Done()
		return nil, nil
	})
	p.Start()
	b.Cleanup(func() { p.Shutdown(context.Background()) })
	return p, &wg
}

// submit retries on backpressure so the benchmark measures the pool,
// not how often we hit a full channel.
func submit(b *testing.B, p *Pool) {
	for {
		_, err := p.Submit("w", nil, 0)
		if err == nil {
			return
		}
		if !errors.Is(err, ErrQueueFull) {
			b.Fatal(err)
		}
		runtime.Gosched()
	}
}

func runThroughput(b *testing.B, workers int, work func()) {
	p, wg := benchPool(b, workers, work)
	b.ReportAllocs()
	b.ResetTimer()
	wg.Add(b.N)
	for range b.N {
		submit(b, p)
	}
	wg.Wait()
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
}

// Pure overhead: channel send, store updates, context setup, metrics.
func BenchmarkThroughputNoop(b *testing.B) {
	for _, w := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			runThroughput(b, w, func() {})
		})
	}
}

// I/O-bound jobs (1ms sleep): throughput should scale ~linearly with
// workers because goroutines park instead of burning CPU.
func BenchmarkThroughputIO(b *testing.B) {
	for _, w := range []int{1, 8, 64, 256} {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			runThroughput(b, w, func() { time.Sleep(time.Millisecond) })
		})
	}
}

// CPU-bound jobs: throughput should plateau around GOMAXPROCS.
func BenchmarkThroughputCPU(b *testing.B) {
	spin := func() {
		x := 0
		for i := range 200_000 {
			x += i * i
		}
		_ = x
	}
	n := runtime.GOMAXPROCS(0)
	for _, w := range []int{1, n, 2 * n, 8 * n} {
		b.Run(fmt.Sprintf("workers=%d", w), func(b *testing.B) {
			runThroughput(b, w, spin)
		})
	}
}

// Contention on Submit from many producer goroutines at once.
func BenchmarkSubmitParallel(b *testing.B) {
	p, wg := benchPool(b, runtime.GOMAXPROCS(0), func() {})
	b.ReportAllocs()
	wg.Add(b.N)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			submit(b, p)
		}
	})
	wg.Wait()
}
