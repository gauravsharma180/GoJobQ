package store

import (
	"fmt"
	"sync"
	"testing"

	"github.com/gaurav/gojobq/internal/job"
)

func TestCreateGetUpdate(t *testing.T) {
	s := New()
	j := s.Create(job.Job{Type: "sleep"})
	if j.ID == "" || j.Status != job.StatusQueued {
		t.Fatalf("bad created job: %+v", j)
	}

	got, err := s.Get(j.ID)
	if err != nil || got.ID != j.ID {
		t.Fatalf("Get = %+v, %v", got, err)
	}

	up, err := s.Update(j.ID, func(j *job.Job) { j.Status = job.StatusRunning; j.Attempts++ })
	if err != nil || up.Status != job.StatusRunning || up.Attempts != 1 {
		t.Fatalf("Update = %+v, %v", up, err)
	}

	if _, err := s.Get("nope"); err != ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	s := New()
	j := s.Create(job.Job{Type: "x"})
	got, _ := s.Get(j.ID)
	got.Status = job.StatusFailed
	again, _ := s.Get(j.ID)
	if again.Status != job.StatusQueued {
		t.Fatal("mutating a returned job leaked into the store")
	}
}

func TestListFilterAndCounts(t *testing.T) {
	s := New()
	for i := range 10 {
		j := s.Create(job.Job{Type: "x"})
		if i%2 == 0 {
			s.Update(j.ID, func(j *job.Job) { j.Status = job.StatusSucceeded })
		}
	}
	if n := len(s.List(job.StatusSucceeded, 0)); n != 5 {
		t.Fatalf("want 5 succeeded, got %d", n)
	}
	if n := len(s.List("", 3)); n != 3 {
		t.Fatalf("limit not applied: %d", n)
	}
	c := s.Counts()
	if c[job.StatusSucceeded] != 5 || c[job.StatusQueued] != 5 {
		t.Fatalf("bad counts: %v", c)
	}
}

// Run with -race: hammering one job from many goroutines must not race
// and must not lose increments.
func TestConcurrentUpdates(t *testing.T) {
	s := New()
	j := s.Create(job.Job{Type: "x"})
	const g, n = 50, 200
	var wg sync.WaitGroup
	for range g {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range n {
				s.Update(j.ID, func(j *job.Job) { j.Attempts++ })
				s.Get(j.ID)
			}
		}()
	}
	wg.Wait()
	got, _ := s.Get(j.ID)
	if got.Attempts != g*n {
		t.Fatalf("lost updates: want %d, got %d", g*n, got.Attempts)
	}
}

func BenchmarkCreate(b *testing.B) {
	s := New()
	b.ReportAllocs()
	for b.Loop() {
		s.Create(job.Job{Type: "x"})
	}
}

// Mixed read-heavy workload, the typical pattern for status polling.
func BenchmarkGetParallel(b *testing.B) {
	s := New()
	ids := make([]string, 1000)
	for i := range ids {
		ids[i] = s.Create(job.Job{Type: fmt.Sprint(i)}).ID
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(ids[i%len(ids)])
			i++
		}
	})
}

func BenchmarkUpdateParallel(b *testing.B) {
	s := New()
	ids := make([]string, 1000)
	for i := range ids {
		ids[i] = s.Create(job.Job{Type: "x"}).ID
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Update(ids[i%len(ids)], func(j *job.Job) { j.Attempts++ })
			i++
		}
	})
}
