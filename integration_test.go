package valkeycache

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/valkey-io/valkey-go"
)

// TestLiveCache exercises the cache contract against a real backend.
func TestLiveCache(t *testing.T) {
	addr := os.Getenv("VALKEY_ADDR")
	if addr == "" {
		t.Skip("set VALKEY_ADDR for live integration")
	}
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}, Dialer: net.Dialer{Timeout: 3 * time.Second}})
	if err != nil {
		t.Fatalf("VALKEY_ADDR readiness: %v", err)
	}
	t.Cleanup(client.Close)
	c := New(client)
	readiness, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	if err := client.Do(readiness, client.B().Ping().Build()).Error(); err != nil {
		t.Fatalf("VALKEY_ADDR readiness: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	prefix := "hc-cache-test:" + rand.Text() + ":"
	keys := []string{"value", "counter", "expiring", "invalid", "missing"}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, key := range keys {
			liveMust(t, c.Delete(cleanup, prefix+key))
		}
	})
	key := prefix + "value"
	_, err = c.Get(ctx, key)
	liveError(t, err, cache.ErrNotFound)
	for _, ttl := range []time.Duration{0, time.Hour} {
		liveError(t, c.Expire(ctx, key, ttl), cache.ErrNotFound)
	}
	has, err := c.Has(ctx, key)
	liveMust(t, err)
	if has {
		t.Fatal("missing key exists")
	}
	liveMust(t, c.Delete(ctx, key))
	liveMust(t, c.Set(ctx, key, "old", time.Hour))
	liveMust(t, c.Set(ctx, key, "new", 0))
	value, err := c.Get(ctx, key)
	liveMust(t, err)
	if value != "new" {
		t.Fatalf("overwrite = %q", value)
	}
	liveError(t, c.Set(ctx, key, "bad", -time.Second), cache.ErrInvalidTTL)
	liveError(t, c.Expire(ctx, key, -time.Second), cache.ErrInvalidTTL)
	liveMust(t, c.Expire(ctx, key, time.Hour))
	liveMust(t, c.Expire(ctx, key, 0))
	liveMust(t, c.Expire(ctx, key, 0)) // Already persistent is still success.
	ttl, err := client.Do(ctx, client.B().Pttl().Key(key).Build()).ToInt64()
	liveMust(t, err)
	if ttl != -1 {
		t.Fatalf("zero TTL did not persist: %v", ttl)
	}
	liveMust(t, c.Set(ctx, prefix+"expiring", "value", 50*time.Millisecond))
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		_, err = c.Get(ctx, prefix+"expiring")
		if errors.Is(err, cache.ErrNotFound) {
			break
		}
		liveMust(t, err)
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("TTL did not expire")
		}
	}
	liveError(t, c.Expire(ctx, prefix+"expiring", 0), cache.ErrNotFound)
	// Expire also supports subsecond deadlines.
	liveMust(t, c.Expire(ctx, key, 50*time.Millisecond))
	for {
		_, err = c.Get(ctx, key)
		if errors.Is(err, cache.ErrNotFound) {
			break
		}
		liveMust(t, err)
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("Expire did not expire")
		}
	}
	n, err := c.Increment(ctx, prefix+"counter", 3)
	liveMust(t, err)
	if n != 3 {
		t.Fatalf("new increment = %d", n)
	}
	n, err = c.Increment(ctx, prefix+"counter", -5)
	liveMust(t, err)
	if n != -2 {
		t.Fatalf("negative increment = %d", n)
	}
	liveMust(t, c.Set(ctx, prefix+"counter", "0", 0))
	var wg sync.WaitGroup
	results := make(chan error, 16)
	for range 16 {
		wg.Go(func() {
			for range 10 {
				if _, err := c.Increment(ctx, prefix+"counter", 1); err != nil {
					results <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(results)
	for err := range results {
		liveMust(t, err)
	}
	value, err = c.Get(ctx, prefix+"counter")
	liveMust(t, err)
	if value != "160" {
		t.Fatalf("concurrent counter = %q", value)
	}
	liveMust(t, c.Set(ctx, prefix+"invalid", "abc", 0))
	if _, err := c.Increment(ctx, prefix+"invalid", 1); err == nil {
		t.Fatal("noninteger increment succeeded")
	}
	liveMust(t, c.Delete(ctx, prefix+"invalid"))
	_, err = c.Get(ctx, prefix+"invalid")
	liveError(t, err, cache.ErrNotFound)
}

func liveMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func liveError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}
