package platform

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/protobuf/proto"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type DB struct {
	*gorm.DB
	pool   *sql.DB
	Domain string
}

func (d *DB) Close() error                          { return d.pool.Close() }
func (d *DB) Stats() sql.DBStats                    { return d.pool.Stats() }
func (d *DB) PingContext(ctx context.Context) error { return d.pool.PingContext(ctx) }

func Open(ctx context.Context, domain, dsn, dir string, maxOpen int) (*DB, error) {
	var db *sql.DB
	var err error
	if dsn != "" {
		cfg, e := mysql.ParseDSN(dsn)
		if e != nil {
			return nil, fmt.Errorf("invalid mysql DSN for %s", domain)
		}
		if cfg.DBName == "" {
			return nil, errors.New("database name required")
		}
		cfg.InterpolateParams = true
		cfg.Timeout = 3 * time.Second
		cfg.ReadTimeout = 10 * time.Second
		cfg.WriteTimeout = 10 * time.Second
		cfg.MultiStatements = false
		conn, e := mysql.NewConnector(cfg)
		if e != nil {
			return nil, e
		}
		db = sql.OpenDB(conn)
		db.SetMaxOpenConns(maxOpen)
		db.SetMaxIdleConns(max(1, maxOpen/2))
		db.SetConnMaxLifetime(3 * time.Minute)
	} else {
		if dir == "" {
			return nil, errors.New("missing MySQL DSN or local data dir")
		}
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		path := filepath.Join(dir, domain+".db")
		db, err = sql.Open("sqlite3", "file:"+path+"?_journal_mode=WAL&_busy_timeout=5000&_txlock=immediate&_foreign_keys=on&_synchronous=FULL")
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
	}
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	var dialect gorm.Dialector = sqlite.Dialector{Conn: db}
	if dsn != "" {
		dialect = gormmysql.New(gormmysql.Config{Conn: db, SkipInitializeWithVersion: true})
	}
	orm, err := gorm.Open(dialect, &gorm.Config{
		// Transactions are explicit. Never log statements containing credentials,
		// message bodies or model prompts, including on errors.
		SkipDefaultTransaction: true,
		DisableAutomaticPing:   true,
		TranslateError:         true,
		Logger:                 logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &DB{DB: orm, pool: db, Domain: domain}, nil
}

// Migrate bootstraps missing tables only. Existing installations may use
// different index names and must never be rebuilt during service startup.
func (d *DB) Migrate(ctx context.Context, models []any) error {
	create := func(tx *gorm.DB) error {
		if tx.Dialector.Name() == "mysql" {
			tx = tx.Set("gorm:table_options", "ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_bin")
		}
		for _, group := range [][]any{sharedModels, models} {
			for _, model := range group {
				m := tx.Migrator()
				if m.HasTable(model) {
					continue
				}
				if err := m.CreateTable(model); err != nil {
					// Another replica may have won MySQL's atomic table creation.
					var e *mysql.MySQLError
					if errors.As(err, &e) && e.Number == 1050 && m.HasTable(model) {
						continue
					}
					return fmt.Errorf("%s schema %T: %w", d.Domain, model, err)
				}
			}
		}
		return ctx.Err()
	}
	tx := d.WithContext(ctx)
	if d.Dialector.Name() == "sqlite" {
		// SQLite creates secondary indexes separately.
		return tx.Transaction(create)
	}
	return create(tx)
}

func (d *DB) Write(ctx context.Context, fn func(*gorm.DB) error) error {
	tx := d.WithContext(ctx)
	if d.Dialector.Name() == "mysql" {
		return tx.Transaction(fn, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	}
	return tx.Transaction(fn)
}

func (d *DB) Snapshot(ctx context.Context, fn func(*gorm.DB) error) error {
	return d.WithContext(ctx).Transaction(fn, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

func Unique(err error) bool { return errors.Is(err, gorm.ErrDuplicatedKey) }

// CommandKey is a stable storage key. Its value can be routed during an
// offline migration without retaining the original user or operation ID.
func CommandKey(uid, kind, id string) string {
	return Hash([]byte(uid + "\x00" + kind + "\x00" + id))
}

// ReserveCommand binds the request digest and locks its receipt for tx.
// A nil Result is only a reservation. It never attests to a committed effect.
func (d *DB) ReserveCommand(ctx context.Context, tx *gorm.DB, kind, id string, req proto.Message) (*CommandResult, error) {
	if !ValidID(id) {
		return nil, Invalid
	}
	key := CommandKey(UID(ctx), kind, id)
	digest := Digest(req)
	if err := InsertOnce(tx, &CommandResult{CmdKey: key, Digest: digest}); err != nil {
		return nil, err
	}
	var prev CommandResult
	if err := Lock(tx).Where(Fields{"cmd_key": key}).Take(&prev).Error; err != nil {
		return nil, err
	}
	if prev.Digest != digest {
		return nil, Duplicate
	}
	return &prev, nil
}

// Command reserves an operation in the same transaction as its effect. Only
// non-sensitive response metadata may be stored in command_results.
func (d *DB) Command(ctx context.Context, tx *gorm.DB, kind, id string, req, reply proto.Message, fn func() error) error {
	prev, err := d.ReserveCommand(ctx, tx, kind, id, req)
	if err != nil {
		return err
	}
	if prev.Result != nil {
		Count("idempotent_replay")
		return proto.Unmarshal(prev.Result, reply)
	}
	if err := fn(); err != nil {
		return err
	}
	data, err := proto.Marshal(reply)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		data = []byte{}
	}
	return tx.Model(prev).Update("result", data).Error
}
