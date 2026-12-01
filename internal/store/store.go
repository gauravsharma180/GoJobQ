// Package store is an in-memory, concurrency-safe job registry.
//
// Jobs live in a map guarded by a sync.RWMutex: many API readers can
// look up status at once, while workers take the write lock briefly to
// move a job through its lifecycle.
package store

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/gaurav/gojobq/internal/job"
)

var ErrNotFound = errors.New("job not found")

type Store struct {
	mu   sync.RWMutex
	jobs map[string]*job.Job
	now  func() time.Time
}

func New() *Store {
	return &Store{jobs: make(map[string]*job.Job), now: time.Now}
}

// Create registers a new job in the queued state and returns a copy.
func (s *Store) Create(j job.Job) job.Job {
	now := s.now()
	j.ID = newID()
	j.Status = job.StatusQueued
	j.CreatedAt, j.UpdatedAt = now, now

	s.mu.Lock()
	s.jobs[j.ID] = &j
	s.mu.Unlock()
	return j
}

// Get returns a copy of the job so callers can't race with workers.
func (s *Store) Get(id string) (job.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return job.Job{}, ErrNotFound
	}
	return *j, nil
}

// Update applies fn to the stored job under the write lock, so a
// read-modify-write is atomic. It returns the updated copy.
func (s *Store) Update(id string, fn func(*job.Job)) (job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return job.Job{}, ErrNotFound
	}
	fn(j)
	j.UpdatedAt = s.now()
	return *j, nil
}

// List returns jobs newest first, optionally filtered by status.
// limit <= 0 means no limit.
func (s *Store) List(status job.Status, limit int) []job.Job {
	s.mu.RLock()
	out := make([]job.Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if status == "" || j.Status == status {
			out = append(out, *j)
		}
	}
	s.mu.RUnlock()

	sort.Slice(out, func(a, b int) bool {
		if out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].ID < out[b].ID
		}
		return out[a].CreatedAt.After(out[b].CreatedAt)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Counts returns the number of jobs in each status.
func (s *Store) Counts() map[job.Status]int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := make(map[job.Status]int, 6)
	for _, j := range s.jobs {
		c[j.Status]++
	}
	return c
}

// Delete removes a job. Used to roll back a submit that couldn't be queued.
func (s *Store) Delete(id string) {
	s.mu.Lock()
	delete(s.jobs, id)
	s.mu.Unlock()
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.jobs)
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand failing means the system is unusable
	}
	return hex.EncodeToString(b[:])
}
