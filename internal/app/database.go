package app

import (
	"context"
	"fmt"
	"strings"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

func (c Config) openDatabase(ctx context.Context, domain string) (*p.DB, error) {
	dsn := strings.ReplaceAll(c.DSN, "{domain}", strings.ReplaceAll(domain, "-", "_"))
	db, err := p.Open(ctx, domain, dsn, c.DataDir, c.MaxOpen)
	if err != nil {
		return nil, fmt.Errorf("database %s: %w", domain, err)
	}
	if c.Role == "memory-worker" {
		// Only Assistant owns the schema. In particular, do not run the
		// shared startup migrations with a narrowly scoped worker account.
		m := db.WithContext(ctx).Migrator()
		for _, model := range []any{&memory.Policy{}, &memory.Fact{}, &memory.Job{}, &memory.Evidence{}, &memory.SourceTurn{}} {
			if !m.HasTable(model) {
				_ = db.Close()
				return nil, fmt.Errorf("memory-worker cannot access %T, check assistant migrations and grants", model)
			}
		}
	} else if c.AutoMigrate {
		if err = db.Migrate(ctx, schemas[domain]); err != nil {
			db.Close()
			return nil, err
		}
	}
	return db, nil
}

// The one-shot command uses exactly the same models as normal startup,
// without opening listeners or connecting to any other service.
func (c Config) migrate(ctx context.Context) error {
	for _, domain := range c.databases() {
		if domain == "message-store" {
			primaries, _, err := c.openStore(ctx)
			if err != nil {
				return err
			}
			closePrimaries(primaries)
			continue
		}
		db, err := c.openDatabase(ctx, domain)
		if err != nil {
			return err
		}
		if err = db.Close(); err != nil {
			return err
		}
	}
	return nil
}
