package app

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/auth"
)

// setAccountEnabled is a one-shot command in the Auth container. Access to
// Auth's Redis credentials is required. There is no gateway or RPC method.
func setAccountEnabled(ctx context.Context, uid string, enabled bool) error {
	opts, err := redisOptions(os.Getenv("QS_AUTH_REDIS_URL"), time.Second)
	if err != nil {
		return p.Invalid
	}
	client := redis.NewClient(opts)
	defer client.Close()
	s := auth.Service{Redis: client, Changed: func(uid string) {
		// A broker outage must not prevent a disable. The new generation
		// already applies to every subsequent session check.
		addr := os.Getenv("QS_NATS_URL")
		if addr == "" {
			return
		}
		bus, err := events.NewNATS(addr, nil)
		if err == nil {
			defer bus.Close()
			err = bus.Publish(uid, events.Hint{Kind: "session.changed", Time: p.Now()})
			if err == nil {
				err = bus.Flush(ctx)
			}
		}
		if err != nil {
			slog.Warn("account status persisted but notification unavailable")
		}
	}}
	return s.SetEnabled(ctx, uid, enabled)
}
