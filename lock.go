package valkeycache

import (
	"context"
	"crypto/rand"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/valkey-io/valkey-go"
)

// lockPrefix reserves ownership storage separately from ordinary logical keys.
const lockPrefix = "hypercube:cache:lock:"

// valkeyLock serializes ownership-checked operations for one acquisition.
type valkeyLock struct {
	// mu prevents renewal after confirmed release.
	mu sync.Mutex
	// store wraps the caller-owned client.
	store *Cache
	// key is the physical lock key.
	key string
	// owner is unique for each acquisition.
	owner string
	// released records a confirmed release.
	released bool
}

// Lock attempts immediate expiring ownership without creating a client or goroutine.
func (c *Cache) Lock(ctx context.Context, key string, ttl time.Duration) (cache.Lock, error) {
	if key == "" {
		return nil, cache.ErrInvalidLockKey
	}
	if ttl < time.Millisecond {
		return nil, cache.ErrInvalidLockTTL
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l := &valkeyLock{store: c, key: lockPrefix + key, owner: rand.Text()}
	err := c.client.Do(ctx, c.client.B().Arbitrary("SET").Keys(l.key).Args(l.owner, "NX", "PX", strconv.FormatInt(lockMillis(ttl), 10)).Build()).Error()
	if valkey.IsValkeyNil(err) {
		return nil, cache.ErrLockHeld
	}
	if err != nil {
		return nil, fmt.Errorf("valkey cache: acquire lock: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l, nil
}

// lockMillis rounds up without overflowing maximum time.Duration.
func lockMillis(ttl time.Duration) int64 {
	ms := int64(ttl / time.Millisecond)
	if ttl%time.Millisecond != 0 {
		ms++
	}
	return ms
}

// renewLockScript changes TTL only while the same acquisition is live.
var renewLockScript = valkey.NewLuaScript(`
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('PTTL',KEYS[1]) <= 0 then return 0 end
return redis.call('PEXPIRE',KEYS[1],ARGV[2])
`)

// releaseLockScript deletes only the same live acquisition.
var releaseLockScript = valkey.NewLuaScript(`
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('PTTL',KEYS[1]) <= 0 then return 0 end
return redis.call('DEL',KEYS[1])
`)

// Renew resets the live owner's expiry from backend execution time.
func (l *valkeyLock) Renew(ctx context.Context, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return cache.ErrInvalidLockTTL
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return cache.ErrLockLost
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := renewLockScript.Exec(ctx, l.store.client, []string{l.key}, []string{l.owner, strconv.FormatInt(lockMillis(ttl), 10)}).ToInt64()
	if err != nil {
		return fmt.Errorf("valkey cache: renew lock: %w", err)
	}
	if n == 0 {
		return cache.ErrLockLost
	}
	return nil
}

// Release removes the same live owner and remembers only confirmed success.
func (l *valkeyLock) Release(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := releaseLockScript.Exec(ctx, l.store.client, []string{l.key}, []string{l.owner}).ToInt64()
	if err != nil {
		return fmt.Errorf("valkey cache: release lock: %w", err)
	}
	if n == 0 {
		return cache.ErrLockLost
	}
	l.released = true
	return nil
}
