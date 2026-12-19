package app

import "testing"

func TestConfigBoundaries(t *testing.T) {
	for _, test := range []struct{ key, value string }{
		{"QS_MAX_MEMBERS", "2001"},
		{"QS_RECEIPT_BATCH", "129"},
		{"QS_RECEIPT_WINDOW", "51ms"},
		{"QS_RECEIPT_WINDOW", "-1ms"},
		{"QS_APPEND_BATCH", "65"},
		{"QS_APPEND_BATCH", "0"},
		{"QS_TRUSTED_PROXY_HOPS", "-1"},
		{"QS_TRACE_SAMPLE", "NaN"},
		{"QS_TRACE_SAMPLE", "1.1"},
		{"QS_BCRYPT_COST", "4"},
		{"QS_SNAPSHOT_TTL", "0s"},
		{"QS_ACCESS_TTL", "0s"},
		{"QS_REFRESH_TTL", "10s"},
		{"QS_TIMEOUT", "-1ms"},
		{"QS_AUTH_REDIS_URL", "redis:///0"},
		{"QS_REDIS_URL", "rediss://:6379"},
		{"QS_AUTO_MIGRATE", "sometimes"},
		{"QS_MYSQL_DSN", "user@tcp(db:3306)/shared"},
	} {
		t.Run(test.key+"-"+test.value, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := ReadConfig("local"); err == nil {
				t.Fatalf("accepted %s", test.key)
			}
		})
	}
}

func TestRoleConfiguration(t *testing.T) {
	t.Setenv("QS_NATS_URL", "")
	t.Setenv("QS_KAFKA_BROKERS", "")
	t.Setenv("QS_MYSQL_DSN", "")
	t.Setenv("QS_S3_ENDPOINT", "")
	t.Setenv("QS_DOMAIN", "")
	for _, role := range []string{"gateway", "push", "user", "auth", "friend", "conversation-projector", "message-store", "outbox-relay", "archive-worker"} {
		if _, err := ReadConfig(role); err == nil {
			t.Errorf("accepted incomplete %s config", role)
		}
	}
	for _, role := range []string{"local", "message"} {
		if _, err := ReadConfig(role); err != nil {
			t.Errorf("%s: %v", role, err)
		}
	}
	t.Setenv("QS_DOMAIN", "friend")
	t.Setenv("QS_MYSQL_DSN", "user@tcp(db:3306)/qs_friend")
	t.Setenv("QS_KAFKA_BROKERS", "kafka:9092")
	relay, err := ReadConfig("outbox-relay")
	if err != nil || len(relay.databases()) != 1 || relay.databases()[0] != "friend" {
		t.Fatal("relay must use only owning domain", err)
	}
}

func TestAuthOwnsNoSQL(t *testing.T) {
	t.Setenv("QS_NATS_URL", "nats://internal")
	t.Setenv("QS_MYSQL_DSN", "obsolete@tcp(db:3306)/qs_auth")
	t.Setenv("QS_AUTH_REDIS_URL", "")
	t.Setenv("QS_REDIS_URL", "redis://evictable:6379")
	t.Setenv("QS_CACHE_KEY", "must-stay-private")
	if _, err := ReadConfig("auth"); err == nil {
		t.Fatal("Auth must not use SQL or the evictable Redis in place of its primary")
	}
	t.Setenv("QS_AUTH_REDIS_URL", "redis://persistent:6379")
	c, err := ReadConfig("auth")
	if err != nil || c.Redis != "" || c.CacheKey != "" || c.AuthRedis == "" || c.DSN != "" || len(c.databases()) != 0 {
		t.Fatal("unexpected Auth storage configuration", err)
	}
	t.Setenv("QS_DOMAIN", "auth")
	t.Setenv("QS_KAFKA_BROKERS", "kafka:9092")
	if _, err := ReadConfig("outbox-relay"); err == nil {
		t.Fatal("obsolete auth relay still available")
	}
	if _, err := readConfig("auth", true); err == nil {
		t.Fatal("obsolete auth migration still available")
	}
	for _, role := range []string{"message", "gateway", "friend", "push"} {
		c, err := ReadConfig(role)
		if err != nil || c.AuthRedis != "" || c.CacheKey != "" || c.Redis != "" {
			t.Fatalf("unrelated Redis configuration on %s: %v", role, err)
		}
	}
}
