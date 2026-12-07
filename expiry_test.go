package valkeycache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/valkey-io/valkey-go"
)

// TestExpireContract is a service-free regression for zero TTL and missing keys.
func TestExpireContract(t *testing.T) {
	server := miniredis.RunT(t)
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{server.Addr()}, DisableCache: true})
	liveMust(t, err)
	t.Cleanup(client.Close)
	c := New(client)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, ttl := range []time.Duration{0, time.Second} {
		liveError(t, c.Expire(ctx, "missing", ttl), cache.ErrNotFound)
	}
	liveMust(t, c.Set(ctx, "key", "value", time.Second))
	liveMust(t, c.Expire(ctx, "key", 0))
	liveMust(t, c.Expire(ctx, "key", 0))
	server.FastForward(2 * time.Second)
	value, err := c.Get(ctx, "key")
	liveMust(t, err)
	if value != "value" {
		t.Fatalf("zero TTL removed value: %q", value)
	}
	liveError(t, c.Expire(ctx, "key", -time.Second), cache.ErrInvalidTTL)
	liveMust(t, c.Expire(ctx, "key", 50*time.Millisecond))
	server.FastForward(60 * time.Millisecond)
	_, err = c.Get(ctx, "key")
	liveError(t, err, cache.ErrNotFound)
	liveError(t, c.Expire(ctx, "key", time.Hour), cache.ErrNotFound)
}
