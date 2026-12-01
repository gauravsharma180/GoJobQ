// Package handlers provides demo job types for exercising the pool.
package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gaurav/gojobq/internal/pool"
)

// RegisterAll wires every demo handler into the pool.
func RegisterAll(p *pool.Pool) {
	p.Register("sleep", Sleep)
	p.Register("hash", Hash)
	p.Register("flaky", Flaky)
}

// Sleep simulates I/O-bound work. Payload: {"ms": 200}
func Sleep(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var in struct {
		MS int `json:"ms"`
	}
	if err := decode(raw, &in); err != nil {
		return nil, err
	}
	if in.MS < 0 || in.MS > 60_000 {
		return nil, pool.Permanent(errors.New("ms must be between 0 and 60000"))
	}
	t := time.NewTimer(time.Duration(in.MS) * time.Millisecond)
	defer t.Stop()
	select {
	case <-t.C:
		return json.Marshal(map[string]int{"slept_ms": in.MS})
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Hash simulates CPU-bound work: SHA-256 applied `rounds` times.
// Payload: {"input": "hello", "rounds": 100000}
func Hash(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var in struct {
		Input  string `json:"input"`
		Rounds int    `json:"rounds"`
	}
	if err := decode(raw, &in); err != nil {
		return nil, err
	}
	if in.Rounds <= 0 {
		in.Rounds = 1
	}
	if in.Rounds > 10_000_000 {
		return nil, pool.Permanent(errors.New("rounds too large"))
	}
	sum := sha256.Sum256([]byte(in.Input))
	for i := 1; i < in.Rounds; i++ {
		if i%10_000 == 0 && ctx.Err() != nil { // stay cancellable mid-loop
			return nil, ctx.Err()
		}
		sum = sha256.Sum256(sum[:])
	}
	return json.Marshal(map[string]any{"digest": hex.EncodeToString(sum[:]), "rounds": in.Rounds})
}

// Flaky fails its first `fail_times` attempts, then succeeds.
// Payload: {"fail_times": 2}. Good for watching retries happen.
func Flaky(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var in struct {
		FailTimes int `json:"fail_times"`
	}
	if err := decode(raw, &in); err != nil {
		return nil, err
	}
	attempt := pool.Attempt(ctx)
	if attempt <= in.FailTimes {
		return nil, fmt.Errorf("simulated failure on attempt %d", attempt)
	}
	return json.Marshal(map[string]int{"succeeded_on_attempt": attempt})
}

func decode(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return pool.Permanent(fmt.Errorf("invalid payload: %w", err))
	}
	return nil
}
