package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"

	p "qingbook/internal/platform"
	messagestore "qingbook/internal/services/message-store"
)

// Read only the credentials for the current role. Position in this array is
// persistent routing state. An explicitly empty list must never select SQLite.
func readDSNs(key string, primary bool) ([]string, error) {
	raw, present := os.LookupEnv(key)
	if !present {
		return nil, nil
	}
	invalid := fmt.Errorf("invalid %s", key)
	var entries []string
	if json.Unmarshal([]byte(raw), &entries) != nil || len(entries) < 1 || len(entries) > messagestore.MaxShardCount {
		return nil, invalid
	}
	seen := make(map[string]bool, len(entries))
	for _, dsn := range entries {
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil || dsn == "" || cfg.User == "" || primary && cfg.DBName == "" {
			return nil, invalid
		}
		k := cfg.Net + "\x00" + cfg.Addr + "\x00" + cfg.DBName
		if seen[k] {
			return nil, invalid
		}
		seen[k] = true
	}
	return entries, nil
}

func (c *Config) readStorage(migrateOnly bool) error {
	if !slices.Contains(c.databases(), "message-store") {
		return nil
	}
	var err error
	c.MessagePrimaries, err = readDSNs("QS_MESSAGE_PRIMARY_DSNS", true)
	if err != nil {
		return err
	}
	n := max(1, len(c.MessagePrimaries))
	c.MessageTables = 1
	if raw, ok := os.LookupEnv("QS_MESSAGE_TABLES"); ok {
		c.MessageTables, err = strconv.Atoi(raw)
		if err != nil {
			return errors.New("invalid QS_MESSAGE_TABLES")
		}
	}
	if err = messagestore.ValidateLayout(n, c.MessageTables); err != nil {
		return err
	}
	if !migrateOnly && (c.Role == "message-store" || c.Role == "local") {
		c.MessageReplicas, err = readDSNs("QS_MESSAGE_REPLICA_DSNS", false)
		if err != nil {
			return err
		}
		if len(c.MessageReplicas) != 0 && len(c.MessageReplicas) != n {
			return errors.New("expected one replica DSN per message primary")
		}
	}
	return nil
}

func (c Config) primaryDSNs() []string {
	if len(c.MessagePrimaries) != 0 {
		return c.MessagePrimaries
	}
	return []string{strings.ReplaceAll(c.DSN, "{domain}", "message_store")}
}

func openPrimaries(ctx context.Context, dsns []string, dataDir string, maxOpen int) ([]*p.DB, error) {
	primaries := make([]*p.DB, 0, len(dsns))
	for index, dsn := range dsns {
		domain := "message-store"
		if index > 0 {
			domain += "-" + strconv.Itoa(index)
		}
		db, err := p.Open(ctx, domain, dsn, dataDir, maxOpen)
		if err != nil {
			closePrimaries(primaries)
			// A driver diagnostic can include the connection address and user.
			return nil, fmt.Errorf("cannot connect to message primary %d", index)
		}
		primaries = append(primaries, db)
	}
	return primaries, nil
}

func closePrimaries(primaries []*p.DB) {
	for _, db := range primaries {
		_ = db.Close()
	}
}

// RPC, ingestion, relay, archive and migration use the exact same layout.
func (c Config) openStore(ctx context.Context) ([]*p.DB, *messagestore.Shards, error) {
	primaries, err := openPrimaries(ctx, c.primaryDSNs(), c.DataDir, c.MaxOpen)
	if err != nil {
		return nil, nil, err
	}
	shards, err := messagestore.OpenShards(ctx, primaries, max(1, c.MessageTables), c.AutoMigrate)
	if err != nil {
		closePrimaries(primaries)
		return nil, nil, err
	}
	return primaries, shards, nil
}

// This one-shot operation is deliberately separate from normal migrations.
// Validate both ends before opening any connection. No application worker,
// relay, Kafka producer or automatic cutover runs here.
func (c Config) reshard(ctx context.Context) (messagestore.Report, error) {
	var empty messagestore.Report
	dsns, err := readDSNs("QS_TARGET_PRIMARY_DSNS", true)
	tables, parseErr := strconv.Atoi(os.Getenv("QS_TARGET_TABLES"))
	if c.Role != "message-store" || err != nil || parseErr != nil || messagestore.ValidateLayout(len(dsns), tables) != nil {
		return empty, errors.New("reshard requires an empty target layout")
	}
	sources, err := openPrimaries(ctx, c.primaryDSNs(), c.DataDir, c.MaxOpen)
	if err != nil {
		return empty, err
	}
	defer closePrimaries(sources)
	targets, err := openPrimaries(ctx, dsns, c.DataDir, c.MaxOpen)
	if err != nil {
		return empty, err
	}
	defer closePrimaries(targets)
	return messagestore.Reshard(ctx, sources, c.MessageTables, targets, tables)
}
