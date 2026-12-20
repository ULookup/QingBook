package messagestore

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// The hash, slot count and mapping are persistent data formats. A change
// requires an explicit offline data migration, including command receipts.
const (
	legacyRoute   = "fnv1a32-4096-v1"
	routeVersion  = legacyRoute + "-media1"
	slotCount     = 4096
	MaxShardCount = 64
)

var (
	shardOperations = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "qs_store_shard_operations_total", Help: "Completed MessageStore database operations by primary.",
	}, []string{"shard", "operation", "result"})
	shardPending = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "qs_store_shard_pending", Help: "Pending Outbox entries per MessageStore primary, capped at the admission threshold.",
	}, []string{"shard"})
)

// Shard is a physical table family within a primary database. The shared
// command_results and outbox tables use the same transaction without a suffix.
type Shard struct {
	DB              *p.DB
	Database, Table int
	suffix          string
	overloaded      *atomic.Bool
}

func (sh Shard) label() string { return strconv.Itoa(sh.Database) }

// Name accepts only static model names. No part of a user-supplied ID enters SQL.
func (sh Shard) Name(base string) string { return base + sh.suffix }

func (sh Shard) On(tx *gorm.DB, model interface{ TableName() string }) *gorm.DB {
	return tx.Table(sh.Name(model.TableName()))
}

func (sh Shard) observe(operation string, err error) {
	result := "ok"
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		result = "error"
	}
	shardOperations.WithLabelValues(sh.label(), operation, result).Inc()
}

func (sh Shard) write(ctx context.Context, operation string, fn func(*gorm.DB) error) error {
	err := sh.DB.Write(ctx, fn)
	sh.observe(operation, err)
	return err
}

// Shards is immutable once all primaries have passed the layout check.
type Shards struct {
	databases, tables int
	physical          []Shard
}

func (r *Shards) All() []Shard { return slices.Clone(r.physical) }

func Slot(cid string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(cid))
	return h.Sum32() % slotCount
}

func (r *Shards) Route(cid string) Shard {
	slot := int(Slot(cid))
	db := slot % r.databases
	table := (slot / r.databases) % r.tables
	return r.physical[db*r.tables+table]
}

// In-process fixtures may still supply just the original single DB.
func (s *Service) Route(cid string) Shard {
	if s.Shards == nil {
		return Shard{DB: s.DB, overloaded: &s.overloaded}
	}
	return s.Shards.Route(cid)
}

func (s *Service) all() []Shard {
	if s.Shards == nil {
		return []Shard{s.Route("")}
	}
	return s.Shards.physical
}

func ValidateLayout(databases, tables int) error {
	valid := func(n int) bool { return n > 0 && n <= MaxShardCount && n&(n-1) == 0 }
	if !valid(databases) || !valid(tables) {
		return fmt.Errorf("message-store database and table counts must be powers of two between 1 and %d", MaxShardCount)
	}
	return nil
}

// OpenShards never owns or closes the supplied primary connections. All
// application roles including archival and Outbox relay must agree on order.
func OpenShards(ctx context.Context, primaries []*p.DB, tables int, migrate bool) (*Shards, error) {
	r, err := newShards(primaries, tables)
	if err != nil {
		return nil, err
	}
	if err := r.checkLayout(ctx, primaries, migrate); err != nil {
		p.Count("store_layout_failure")
		return nil, err
	}
	return r, nil
}

func newShards(primaries []*p.DB, tables int) (*Shards, error) {
	if err := ValidateLayout(len(primaries), tables); err != nil {
		return nil, err
	}
	r := &Shards{databases: len(primaries), tables: tables}
	seen := make(map[*p.DB]bool)
	for i, db := range primaries {
		if db == nil || seen[db] {
			return nil, fmt.Errorf("message-store invalid or duplicate primary %d", i)
		}
		seen[db] = true
		budget := new(atomic.Bool)
		for j := range tables {
			sh := Shard{DB: db, Database: i, Table: j, overloaded: budget}
			if tables > 1 {
				sh.suffix = fmt.Sprintf("_%02d", j)
			}
			r.physical = append(r.physical, sh)
		}
	}
	return r, nil
}
