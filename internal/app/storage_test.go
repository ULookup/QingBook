package app

import (
	"strings"
	"testing"

	p "qingbook/internal/platform"
)

const testPrimaries = `["app:secret@tcp(db-a:3306)/store","app:secret@tcp(db-b:3306)/store"]`

func TestStorageConfigScopes(t *testing.T) {
	t.Setenv("QS_MESSAGE_PRIMARY_DSNS", testPrimaries)
	t.Setenv("QS_MESSAGE_TABLES", "4")
	t.Setenv("QS_MESSAGE_REPLICA_DSNS", `["watch@tcp(replica-a:3306)/","watch@tcp(replica-b:3306)/"]`)
	t.Setenv("QS_ASYNC_WRITES", "true")
	t.Setenv("QS_WRITE_KEYS", "v1:"+strings.Repeat("12", 32))
	t.Setenv("QS_DOMAIN", "message-store")
	t.Setenv("QS_MYSQL_DSN", "")
	t.Setenv("QS_KAFKA_BROKERS", "kafka:9092")
	t.Setenv("QS_S3_ENDPOINT", "test:9000")
	for _, role := range []string{"message", "message-store", "message-writer", "archive-worker", "outbox-relay"} {
		c, err := ReadConfig(role)
		if err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		if (role == "message" || role == "message-writer") != (c.AsyncWrites && c.WriteQueue.Keys != "") {
			t.Fatalf("%s: wrong Kafka write key scope", role)
		}
		if (role == "message-store") != (len(c.MessageReplicas) == 2) {
			t.Fatalf("%s: wrong monitor DSN scope", role)
		}
		if role == "message" {
			if len(c.MessagePrimaries) != 0 {
				t.Fatal("stateless producer received message database credentials")
			}
		} else if len(c.MessagePrimaries) != 2 || !strings.Contains(c.primaryDSNs()[0], "db-a") || c.MessageTables != 4 {
			t.Fatalf("%s: invalid storage order or table count", role)
		}
	}

	// A migration must not depend on any queue or DR credentials.
	t.Setenv("QS_WRITE_KEYS", "wrong")
	t.Setenv("QS_MESSAGE_REPLICA_DSNS", "wrong")
	t.Setenv("QS_KAFKA_BROKERS", "")
	c, err := readConfig("message-store", true)
	if err != nil || c.WriteQueue.Keys != "" || len(c.MessageReplicas) != 0 || len(c.MessagePrimaries) != 2 {
		t.Fatal("migration lost primary layout or requested runtime credentials", err)
	}
}

func TestInvalidStorageConfiguration(t *testing.T) {
	t.Setenv("QS_MESSAGE_TABLES", "4")
	t.Setenv("QS_MESSAGE_PRIMARY_DSNS", testPrimaries)
	t.Setenv("QS_MESSAGE_REPLICA_DSNS", `["watch@tcp(replica-a:3306)/","watch@tcp(replica-b:3306)/"]`)
	for _, test := range []struct{ name, value string }{
		{"QS_MESSAGE_PRIMARY_DSNS", "not-json-secret"},
		{"QS_MESSAGE_PRIMARY_DSNS", "[]"},
		{"QS_MESSAGE_PRIMARY_DSNS", "null"},
		{"QS_MESSAGE_PRIMARY_DSNS", `[""]`},
		{"QS_MESSAGE_PRIMARY_DSNS", `["app:secret@tcp(db:3306)/"]`},
		{"QS_MESSAGE_PRIMARY_DSNS", `["app:secret@tcp(db:3306)/a","other@tcp(db:3306)/a"]`},
		{"QS_MESSAGE_PRIMARY_DSNS", `["app@tcp(db:3306)/a","app@tcp(db:3306)/b","app@tcp(db:3306)/c"]`},
		{"QS_MESSAGE_REPLICA_DSNS", `["watch@tcp(replica-a:3306)/"]`},
		{"QS_MESSAGE_TABLES", "0"}, {"QS_MESSAGE_TABLES", "3"}, {"QS_MESSAGE_TABLES", "128"}, {"QS_MESSAGE_TABLES", "NaN"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.name, test.value)
			c := Config{Role: "message-store"}
			if err := c.readStorage(false); err == nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("invalid layout accepted or credentials leaked for %s", test.name)
			}
		})
	}
}

func TestWriteQueueConfigFailClosed(t *testing.T) {
	t.Setenv("QS_KAFKA_BROKERS", "kafka:9092")
	t.Setenv("QS_KAFKA_TOPIC", "events")
	t.Setenv("QS_WRITE_KEYS", "v1:"+strings.Repeat("34", 32))
	t.Setenv("QS_ASYNC_WRITES", "true")
	t.Setenv("QS_MESSAGE_PRIMARY_DSNS", testPrimaries)
	for _, test := range []struct{ name, value string }{
		{"QS_KAFKA_BROKERS", ""}, {"QS_WRITE_KEYS", "secret"}, {"QS_WRITE_TOPIC", "events"},
		{"QS_WRITE_TOPIC", "qs.events.v1"}, {"QS_WRITE_PARTITIONS", "0"}, {"QS_WRITE_MAX_LAG", "-1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.name, test.value)
			for _, role := range []string{"message", "message-writer"} {
				if _, err := ReadConfig(role); err == nil || strings.Contains(err.Error(), "secret") {
					t.Fatalf("%s accepted invalid %s or logged a secret", role, test.name)
				}
			}
		})
	}
	t.Setenv("QS_ASYNC_WRITES", "false")
	if _, err := ReadConfig("message-writer"); err == nil {
		t.Fatal("writer must not run as an idle consumer")
	}
	t.Setenv("QS_WRITE_KEYS", "ignored")
	if c, err := ReadConfig("message"); err != nil || c.WriteQueue.Keys != "" {
		t.Fatal("synchronous producer requested Kafka keys")
	}
}

func TestReadinessAcrossMessagePrimaries(t *testing.T) {
	c := Config{Role: "message-store", MessagePrimaries: []string{"", ""}, MessageTables: 2, DataDir: t.TempDir(), AutoMigrate: true}
	dbs, shards, err := c.openStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer closePrimaries(dbs)
	a := &Runtime{Config: c, DB: map[string]*p.DB{"message-store": dbs[0], "message-store-1": dbs[1]}, shards: shards}
	if !a.databasesReady(t.Context()) {
		t.Fatal("healthy shard set not ready")
	}
	if err := dbs[0].Close(); err != nil {
		t.Fatal(err)
	}
	if !a.databasesReady(t.Context()) {
		t.Fatal("unrelated conversations lost all RPC endpoints")
	}
	a.Config.Role = "local"
	if a.databasesReady(t.Context()) {
		t.Fatal("local process should require every domain")
	}
	a.Config.Role = "message-store"
	if err := dbs[1].Close(); err != nil {
		t.Fatal(err)
	}
	if a.databasesReady(t.Context()) {
		t.Fatal("all shards unavailable")
	}
}
