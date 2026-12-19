package app

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
)

func TestRedisEndpointRequired(t *testing.T) {
	for _, raw := range []string{
		"", "redis://", "redis:///0", "redis://:6379/", "rediss://user:secret@/1",
		"redis://:secret@cache:invalid", "unix://", "http://cache",
	} {
		if _, err := redisOptions(raw, time.Second); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("accepted incomplete endpoint or exposed credentials for %q", raw)
		}
	}
	for _, tc := range []struct{ raw, network, addr string }{
		{"redis://localhost", "tcp", "localhost:6379"},
		{"redis://auth-redis:6379/0", "tcp", "auth-redis:6379"},
		{"rediss://[::1]:6380", "tcp", "[::1]:6380"},
		{"unix:///run/redis.sock", "unix", "/run/redis.sock"},
	} {
		opts, err := redisOptions(tc.raw, time.Second)
		if err != nil || opts.Network != tc.network || opts.Addr != tc.addr {
			t.Errorf("unexpected endpoint for %s: %v", tc.raw, err)
		}
	}
}

func TestAccountCommandRejectsMissingRedisHost(t *testing.T) {
	// This command bypasses ReadConfig. Cancel first so even a regression
	// cannot reach an unrelated Redis instance on the test host.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	t.Setenv("QS_AUTH_REDIS_URL", "redis:///0")
	if err := setAccountEnabled(ctx, "test-user", false); !errors.Is(err, p.Invalid) {
		t.Fatalf("expected invalid configuration, got %v", err)
	}
}
