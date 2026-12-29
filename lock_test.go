package valkeycache

import (
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/cache/cachetest"
	"github.com/valkey-io/valkey-go"
)

// lockCache creates a caller-owned independent test client.
func lockCache(t *testing.T, server *miniredis.Miniredis) *Cache {
	t.Helper()
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{server.Addr()}, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return New(client)
}

// TestCacheLocks applies conformance through independent backend clients.
func TestCacheLocks(t *testing.T) {
	cachetest.RunLocks(t, func(t *testing.T) cachetest.LockFixture {
		t.Helper()
		s := miniredis.RunT(t)
		first := lockCache(t, s)
		second := lockCache(t, s)
		return cachetest.LockFixture{First: first, Second: second, Expire: func(key string) { s.SetTTL(lockPrefix+key, 0); s.Del(lockPrefix + key) }, CheckValueIsolation: func(key string) {
			for _, err := range []error{first.Set(t.Context(), key, "value", time.Hour), first.Expire(t.Context(), key, time.Millisecond), first.Delete(t.Context(), key)} {
				if err != nil {
					t.Fatal(err)
				}
			}
		}}
	})
}

// TestLockTTL checks upward rounding, renewed TTL and expired ownership.
func TestLockTTL(t *testing.T) {
	s := miniredis.RunT(t)
	c := lockCache(t, s)
	l, err := c.Lock(t.Context(), "key", time.Millisecond+1)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.TTL(lockPrefix + "key"); got != 2*time.Millisecond {
		t.Fatalf("TTL = %v", got)
	}
	if err := l.Renew(t.Context(), time.Second+1); err != nil {
		t.Fatal(err)
	}
	if got := s.TTL(lockPrefix + "key"); got != 1001*time.Millisecond {
		t.Fatalf("renewed TTL = %v", got)
	}
	s.FastForward(1001 * time.Millisecond)
	if err := l.Renew(t.Context(), time.Second); !errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("renew expired = %v", err)
	}
}

// TestLockBackendErrors keeps transport failures distinguishable from contention.
func TestLockBackendErrors(t *testing.T) {
	s := miniredis.RunT(t)
	c := lockCache(t, s)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	s.SetError("ERR lock backend unavailable")
	h, err := c.Lock(t.Context(), "other", time.Minute)
	if h != nil || err == nil || errors.Is(err, cache.ErrLockHeld) {
		t.Fatalf("failed acquisition = %v, %v", h, err)
	}
	if err := l.Release(t.Context()); err == nil || errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("failed release = %v", err)
	}
	if err := l.Renew(t.Context(), time.Minute); err == nil || errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("failed renew = %v", err)
	}
	s.SetError("")
	if err := l.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestLockClientOwnership proves lock cleanup leaves the injected client usable.
func TestLockClientOwnership(t *testing.T) {
	c := lockCache(t, miniredis.RunT(t))
	l, err := c.Lock(t.Context(), "key", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Renew(t.Context(), time.Minute); !errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("renew after release = %v", err)
	}
	if err := c.client.Do(t.Context(), c.client.B().Ping().Build()).Error(); err != nil {
		t.Fatal(err)
	}
}
