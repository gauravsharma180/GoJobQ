package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gaurav/gojobq/internal/handlers"
	"github.com/gaurav/gojobq/internal/job"
	"github.com/gaurav/gojobq/internal/pool"
	"github.com/gaurav/gojobq/internal/store"
)

func setup(t *testing.T, cfg pool.Config) (*httptest.Server, *pool.Pool) {
	t.Helper()
	cfg.BaseBackoff, cfg.MaxBackoff = 5*time.Millisecond, 10*time.Millisecond
	st := store.New()
	p := pool.New(cfg, st)
	handlers.RegisterAll(p)
	p.Start()
	ts := httptest.NewServer(New(p, st, nil).Handler())
	t.Cleanup(func() {
		ts.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p.Shutdown(ctx)
	})
	return ts, p
}

func post(t *testing.T, url, body string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	return resp, m
}

func getJob(t *testing.T, base, id string) job.Job {
	t.Helper()
	resp, err := http.Get(base + "/jobs/" + id)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var j job.Job
	json.NewDecoder(resp.Body).Decode(&j)
	return j
}

func TestCreateAndPollJob(t *testing.T) {
	ts, _ := setup(t, pool.Config{Workers: 2})
	resp, body := post(t, ts.URL+"/jobs", `{"type":"flaky","payload":{"fail_times":1},"max_retries":2}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("want 202, got %d: %v", resp.StatusCode, body)
	}
	id := body["id"].(string)
	if loc := resp.Header.Get("Location"); loc != "/jobs/"+id {
		t.Fatalf("bad Location header %q", loc)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if j := getJob(t, ts.URL, id); j.Status == job.StatusSucceeded {
			if j.Attempts != 2 {
				t.Fatalf("want 2 attempts, got %d", j.Attempts)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("job never succeeded")
}

func TestValidation(t *testing.T) {
	ts, _ := setup(t, pool.Config{})
	cases := map[string]string{
		"bad json":      `{`,
		"missing type":  `{"payload":{}}`,
		"unknown type":  `{"type":"nope"}`,
		"unknown field": `{"type":"sleep","bogus":1}`,
		"retries range": `{"type":"sleep","max_retries":99}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			resp, _ := post(t, ts.URL+"/jobs", body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("want 400, got %d", resp.StatusCode)
			}
		})
	}
}

func TestNotFound(t *testing.T) {
	ts, _ := setup(t, pool.Config{})
	resp, _ := http.Get(ts.URL + "/jobs/doesnotexist")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("want 404, got %d", resp.StatusCode)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	ts, _ := setup(t, pool.Config{})
	req, _ := http.NewRequest(http.MethodDelete, ts.URL+"/jobs", nil)
	resp, _ := http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("want 405, got %d", resp.StatusCode)
	}
}

func TestQueueFullReturns429(t *testing.T) {
	ts, _ := setup(t, pool.Config{Workers: 1, QueueSize: 1})
	var got429 bool
	for range 10 {
		resp, _ := post(t, ts.URL+"/jobs", `{"type":"sleep","payload":{"ms":500}}`)
		if resp.StatusCode == http.StatusTooManyRequests {
			got429 = resp.Header.Get("Retry-After") != ""
			break
		}
	}
	if !got429 {
		t.Fatal("never got 429 with Retry-After")
	}
}

func TestShutdownReturns503(t *testing.T) {
	ts, p := setup(t, pool.Config{})
	p.Shutdown(context.Background())
	resp, _ := post(t, ts.URL+"/jobs", `{"type":"sleep"}`)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want 503, got %d", resp.StatusCode)
	}
}

func TestListAndStats(t *testing.T) {
	ts, _ := setup(t, pool.Config{Workers: 4})
	for range 5 {
		post(t, ts.URL+"/jobs", `{"type":"sleep","payload":{"ms":1}}`)
	}
	time.Sleep(100 * time.Millisecond)

	resp, _ := http.Get(ts.URL + "/jobs?status=succeeded&limit=3")
	var list struct {
		Count int       `json:"count"`
		Jobs  []job.Job `json:"jobs"`
	}
	json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	if list.Count != 3 {
		t.Fatalf("want 3 listed, got %d", list.Count)
	}

	resp, _ = http.Get(ts.URL + "/jobs?status=weird")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad status filter: want 400, got %d", resp.StatusCode)
	}

	resp, _ = http.Get(ts.URL + "/stats")
	var stats struct {
		Pool  pool.Stats     `json:"pool"`
		Count map[string]int `json:"jobs_by_status"`
	}
	json.NewDecoder(resp.Body).Decode(&stats)
	resp.Body.Close()
	if stats.Pool.Succeeded != 5 || stats.Count["succeeded"] != 5 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
