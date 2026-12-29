package protocol

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIdempotencyCacheHardCapEviction(t *testing.T) {
	cache := NewIdempotencyCache(60 * time.Second)

	const total = 700
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("idem-%04d", i)
		resp := OkResponse(fmt.Sprintf("req-%d", i), map[string]int{"i": i})
		if i%2 == 0 {
			cache.Put(key, resp)
		} else {
			cache.Set(key, resp)
		}
	}

	cache.mu.Lock()
	gotLen := len(cache.entries)
	gotOrderLen := cache.order.Len()
	cache.mu.Unlock()

	if gotLen != defaultIdemMaxEntries || gotOrderLen != defaultIdemMaxEntries {
		t.Fatalf("cache size = (%d, order=%d), want %d", gotLen, gotOrderLen, defaultIdemMaxEntries)
	}

	// Oldest (total - 512) entries must have been evicted even though unexpired.
	evictedCount := total - defaultIdemMaxEntries
	for i := 0; i < evictedCount; i++ {
		key := fmt.Sprintf("idem-%04d", i)
		if _, ok := cache.Get(key); ok {
			t.Fatalf("expected oldest key %q to be evicted", key)
		}
	}

	// Newest 512 entries must still be present with intact payloads.
	for i := evictedCount; i < total; i++ {
		key := fmt.Sprintf("idem-%04d", i)
		env, ok := cache.Get(key)
		if !ok {
			t.Fatalf("expected recent key %q to remain cached", key)
		}
		if env.ID != fmt.Sprintf("req-%d", i) {
			t.Fatalf("key %q: got ID %q, want req-%d", key, env.ID, i)
		}
	}
}

func TestIdempotencyCacheUpdateRefreshesOrderAndExpiry(t *testing.T) {
	cache := NewIdempotencyCache(50 * time.Millisecond)
	cache.maxEntries = 3

	cache.Set("k1", OkResponse("1", nil))
	cache.Set("k2", OkResponse("2", nil))
	cache.Set("k3", OkResponse("3", nil))
	// Refresh k1 so k2 becomes the oldest.
	cache.Set("k1", OkResponse("1-updated", nil))
	// Adding k4 should evict k2, keeping k1, k3, k4.
	cache.Set("k4", OkResponse("4", nil))

	if _, ok := cache.Get("k2"); ok {
		t.Fatal("expected k2 to be evicted as oldest")
	}
	if env, ok := cache.Get("k1"); !ok || env.ID != "1-updated" {
		t.Fatalf("expected refreshed k1, got ok=%v env=%+v", ok, env)
	}

	// Wait past TTL and confirm expiration.
	time.Sleep(70 * time.Millisecond)
	if _, ok := cache.Get("k1"); ok {
		t.Fatal("expected k1 to expire after TTL")
	}
}

func TestIdempotencyCacheBeginSingleflightConcurrent(t *testing.T) {
	cache := NewIdempotencyCache(60 * time.Second)

	const workers = 24
	var execCount atomic.Int32
	leaderEntered := make(chan struct{})
	releaseLeader := make(chan struct{})

	var wg sync.WaitGroup
	results := make([]*Envelope, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cached, finish := cache.Begin(context.Background(), "send-reply-42")
			if cached != nil {
				// Mutate returned struct to ensure callers get isolated copies (verified under -race).
				cached.ID = fmt.Sprintf("waiter-%d", idx)
				results[idx] = cached
				return
			}
			// Leader path.
			defer finish(nil) // Verify double-call safety after finish(&resp).
			if execCount.Add(1) == 1 {
				close(leaderEntered)
			}
			<-releaseLeader
			resp := OkResponse("leader-req", map[string]string{"status": "sent"})
			finish(&resp)
			results[idx] = &resp
		}(i)
	}

	<-leaderEntered
	// Give other goroutines a moment to pile up on the in-flight slot.
	time.Sleep(25 * time.Millisecond)
	close(releaseLeader)
	wg.Wait()

	if got := execCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 execution across %d concurrent callers, got %d", workers, got)
	}

	for i, env := range results {
		if env == nil {
			t.Fatalf("worker %d received nil response", i)
		}
		if env.OK == nil || !*env.OK {
			t.Fatalf("worker %d received non-OK response: %+v", i, env)
		}
		var payload map[string]string
		if err := json.Unmarshal(env.Result, &payload); err != nil || payload["status"] != "sent" {
			t.Fatalf("worker %d unexpected result: %s (%v)", i, string(env.Result), err)
		}
	}

	// Subsequent Begin call must hit completed cache immediately with nil finish.
	cached, finish := cache.Begin(context.Background(), "send-reply-42")
	if cached == nil || finish != nil {
		t.Fatalf("expected (cached, nil) on subsequent Begin, got cached=%v finish=%v", cached != nil, finish != nil)
	}
}

func TestIdempotencyCacheBeginEdgeCases(t *testing.T) {
	cache := NewIdempotencyCache(60 * time.Second)

	t.Run("empty_key_returns_noop", func(t *testing.T) {
		cached, finish := cache.Begin(context.Background(), "")
		if cached != nil {
			t.Fatalf("expected nil cached for empty key, got %+v", cached)
		}
		if finish == nil {
			t.Fatal("expected non-nil noop finish for empty key")
		}
		resp := OkResponse("x", nil)
		finish(&resp)
		finish(nil)
	})

	t.Run("leader_failure_wakes_waiter_to_retry", func(t *testing.T) {
		cached, finish1 := cache.Begin(context.Background(), "retry-key")
		if cached != nil || finish1 == nil {
			t.Fatalf("expected leader slot, got cached=%v hasFinish=%v", cached, finish1 != nil)
		}

		waiterDone := make(chan struct{})
		var waiterCached *Envelope
		var waiterFinish func(*Envelope)
		go func() {
			defer close(waiterDone)
			waiterCached, waiterFinish = cache.Begin(context.Background(), "retry-key")
		}()

		time.Sleep(15 * time.Millisecond)
		// Leader fails (e.g. error/panic) and calls finish(nil).
		finish1(nil)
		// Second call must be safe no-op.
		finish1(nil)

		select {
		case <-waiterDone:
		case <-time.After(2 * time.Second):
			t.Fatal("waiter did not wake up after leader called finish(nil)")
		}

		if waiterCached != nil || waiterFinish == nil {
			t.Fatalf("expected waiter to become new leader, got cached=%v hasFinish=%v", waiterCached, waiterFinish != nil)
		}
		resp := OkResponse("retry-ok", map[string]bool{"recovered": true})
		waiterFinish(&resp)

		got, ok := cache.Get("retry-key")
		if !ok || got.ID != "retry-ok" {
			t.Fatalf("expected recovered cached entry, got ok=%v env=%+v", ok, got)
		}
	})

	t.Run("waiter_context_cancelled", func(t *testing.T) {
		_, finish := cache.Begin(context.Background(), "slow-key")
		defer finish(nil)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()

		start := time.Now()
		cached, wFinish := cache.Begin(ctx, "slow-key")
		if cached != nil {
			t.Fatalf("expected nil cached on cancelled waiter, got %+v", cached)
		}
		if wFinish == nil {
			t.Fatal("expected non-nil noop finish on cancelled waiter")
		}
		wFinish(nil)
		if time.Since(start) > time.Second {
			t.Fatalf("cancelled waiter blocked too long: %v", time.Since(start))
		}
	})
}
