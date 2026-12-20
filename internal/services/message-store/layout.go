package messagestore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// A single durable record per physical database ties its position to its
// peers. Never infer the identity or generation of a store from a DSN.
type ShardLayout struct {
	ID         int    `gorm:"column:id;type:int;primaryKey;autoIncrement:false"`
	Generation string `gorm:"column:generation;type:varchar(80);not null"`
	Route      string `gorm:"column:route;type:varchar(64);not null"`
	Database   int    `gorm:"column:db_index;type:int;not null"`
	Databases  int    `gorm:"column:db_count;type:int;not null"`
	Tables     int    `gorm:"column:table_count;type:int;not null"`
	Ready      bool   `gorm:"column:ready;not null"`
}

func (ShardLayout) TableName() string { return "message_store_layout" }

type storageModel interface{ TableName() string }

// No normal bootstrap, even with automatic migrations, may resume or
// activate a failed offline copy.
const copyingRoute = "copying"

// The first primary establishes a generation. Subsequent primaries may
// be added only during initial bootstrap. An accidentally empty replacement
// must never silently take traffic from a previously populated primary.
func (r *Shards) checkLayout(ctx context.Context, dbs []*p.DB, migrate bool) error {
	var first ShardLayout
	for i, db := range dbs {
		q := db.WithContext(ctx)
		// Never replace a missing Outbox or receipt table with an empty
		// one after a layout has been installed.
		if migrate && !first.Ready && !q.Migrator().HasTable(&ShardLayout{}) {
			if err := db.Migrate(ctx, []any{&ShardLayout{}}); err != nil {
				return fmt.Errorf("message-store primary %d schema: %w", i, err)
			}
		}
		tables, err := q.Migrator().GetTables()
		if err != nil {
			return fmt.Errorf("message-store primary %d inventory: %w", i, err)
		}
		names := make(map[string]bool, len(tables))
		for _, name := range tables {
			names[name] = true
		}
		for _, model := range []storageModel{ShardLayout{}, p.Outbox{}, p.Quota{}, p.CommandResult{}} {
			if !names[model.TableName()] {
				return fmt.Errorf("message-store primary %d missing %s, run migrate", i, model.TableName())
			}
		}

		var current ShardLayout
		key := p.Fields{"id": 1}
		err = q.Where(key).Take(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) && migrate && !first.Ready {
			// Existing unmarked releases use exactly one database and the
			// original table names. A new layout requires an offline copy.
			for _, model := range Models {
				if _, layout := model.(*ShardLayout); layout {
					continue
				}
				base := model.(storageModel).TableName()
				for name := range names {
					if (name == base && len(r.physical) > 1) || strings.HasPrefix(name, base+"_") {
						return fmt.Errorf("message-store primary %d has unmarked data tables, offline migration required", i)
					}
				}
			}
			want := ShardLayout{ID: 1, Route: routeVersion, Generation: first.Generation,
				Database: i, Databases: r.databases, Tables: r.tables}
			if i == 0 {
				want.Generation = p.ID("layout")
			}
			if err = p.InsertOnce(q, &want); err != nil {
				return fmt.Errorf("message-store primary %d bootstrap: %w", i, err)
			}
			// Another instance may have initialized the same empty layout.
			err = q.Where(key).Take(&current).Error
		}
		if err != nil {
			return fmt.Errorf("message-store primary %d missing layout, check primary order and migration: %w", i, err)
		}
		if i == 0 {
			first = current
		}
		if current.Route == copyingRoute {
			return fmt.Errorf("message-store primary %d holds an incomplete offline copy", i)
		}
		upgrade := migrate && current.Route == legacyRoute
		if current.Generation == "" || current.Generation != first.Generation || (!upgrade && current.Route != routeVersion) ||
			current.Database != i || current.Databases != r.databases || current.Tables != r.tables {
			return fmt.Errorf("message-store primary %d layout mismatch, check primary order or migrate data offline", i)
		}
		if (!migrate || first.Ready) && !current.Ready {
			return fmt.Errorf("message-store primary %d incomplete bootstrap, run migrate", i)
		}
		start := i * r.tables
		// An in-place metadata extension must never recreate missing original
		// data tables, and must not recreate lost extensions on later starts.
		if upgrade && current.Ready {
			for _, sh := range r.physical[start : start+r.tables] {
				for _, model := range Models {
					switch model.(type) {
					case *ShardLayout, *ChatUpload, *ChatPart, *ThreadReply:
						continue
					}
					name := sh.Name(model.(storageModel).TableName())
					if !names[name] {
						return fmt.Errorf("message-store primary %d missing %s, check restore", i, name)
					}
				}
			}
		}
		if err := ensureTables(ctx, db, r.physical[start:start+r.tables], names, upgrade || (migrate && !current.Ready)); err != nil {
			return fmt.Errorf("message-store primary %d: %w", i, err)
		}
		if upgrade {
			if err := q.Model(&ShardLayout{}).Where(p.Fields{"id": 1, "route": legacyRoute, "generation": current.Generation}).Update("route", routeVersion).Error; err != nil {
				return fmt.Errorf("message-store primary %d upgrade: %w", i, err)
			}
		}
	}

	// Publish the bootstrap marker on the first primary last so failed
	// initialization can be resumed without accepting a missing shard.
	if migrate && !first.Ready {
		for i := len(dbs) - 1; i >= 0; i-- {
			if err := dbs[i].WithContext(ctx).Model(&ShardLayout{}).
				Where(p.Fields{"id": 1, "generation": first.Generation}).Update("ready", true).Error; err != nil {
				return fmt.Errorf("message-store primary %d finish bootstrap: %w", i, err)
			}
		}
	}
	return nil
}

// Match platform.DB.Migrate: create only missing tables. SQLite index
// creation runs in the same transaction as table creation.
func ensureTables(ctx context.Context, db *p.DB, shards []Shard, names map[string]bool, migrate bool) error {
	create := func(tx *gorm.DB) error {
		for _, sh := range shards {
			for _, model := range Models {
				if _, layout := model.(*ShardLayout); layout {
					continue
				}
				name := sh.Name(model.(storageModel).TableName())
				if names[name] {
					continue
				}
				if !migrate {
					// A concurrent first bootstrap could have committed
					// between this instance's inventory and layout lookup.
					if tx.Migrator().HasTable(name) {
						continue
					}
					return fmt.Errorf("missing table %s in existing layout, check restore", name)
				}
				q := tx.Table(name)
				if tx.Dialector.Name() == "mysql" {
					q = q.Set("gorm:table_options", "ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_bin")
				}
				m := q.Migrator()
				if err := m.CreateTable(model); err != nil {
					var conflict *mysql.MySQLError
					if errors.As(err, &conflict) && conflict.Number == 1050 && m.HasTable(model) {
						continue
					}
					return fmt.Errorf("create %s: %w", name, err)
				}
			}
		}
		return ctx.Err()
	}
	q := db.WithContext(ctx)
	if migrate && q.Dialector.Name() == "sqlite" {
		return q.Transaction(create)
	}
	return create(q)
}
