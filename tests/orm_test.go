package tests

import (
	"errors"
	"sync/atomic"
	"testing"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// The caller owns this fixture's database. Keep the callback installed and
// disarm it atomically so it cannot race with a concurrent RPC.
func failUpdate(t *testing.T, db *p.DB, table, column string, match func(any) bool) func() {
	t.Helper()
	var enabled atomic.Bool
	enabled.Store(true)
	err := db.Callback().Update().Before("gorm:update").Register("test:lose_update", func(tx *gorm.DB) {
		if !enabled.Load() || tx.Statement.Table != table {
			return
		}
		values, ok := tx.Statement.Dest.(p.Fields)
		if !ok {
			return
		}
		if v, found := values[column]; found && match(v) {
			tx.AddError(errors.New("simulated lost acknowledgement"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() { enabled.Store(false) }
}

// Keep the table intact and simulate a storage failure for just this model.
func failReads(t *testing.T, db *p.DB, model interface{ TableName() string }) func() {
	t.Helper()
	var offline atomic.Bool
	offline.Store(true)
	table := model.TableName()
	err := db.Callback().Query().Before("gorm:query").Register("test:unavailable_"+table, func(tx *gorm.DB) {
		if offline.Load() && tx.Statement.Table == table {
			tx.AddError(errors.New("read unavailable"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() { offline.Store(false) }
}
