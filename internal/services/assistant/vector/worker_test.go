package vector

import (
	"testing"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/personal"
)

func checkError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openDatabase(t *testing.T, dsn string) *p.DB {
	t.Helper()
	db, err := p.Open(t.Context(), "assistant", dsn, t.TempDir(), 4)
	checkError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	checkError(t, db.Migrate(t.Context(), []any{&memory.Policy{}, &memory.Fact{}, &memory.Evidence{}, &memory.Job{}, &memory.SourceTurn{}}))
	return db
}

func addPreference(t *testing.T, db *p.DB, uid, text string) memory.Fact {
	t.Helper()
	var f memory.Fact
	checkError(t, db.Write(t.Context(), func(tx *gorm.DB) error {
		state, err := memory.Lock(tx, uid)
		if err != nil {
			return err
		}
		if err = state.Change(tx, true); err != nil {
			return err
		}
		if err = state.Start(tx, nil); err != nil {
			return err
		}
		op, at := p.Random(10), p.Now()
		if err := tx.Create(&memory.SourceTurn{UID: uid, Operation: op, Thread: "personal", RecordedAt: at}).Error; err != nil {
			return err
		}
		rows, err := state.Save(tx, state.Sequence, "personal", op, at, []personal.Fact{{Key: "food.avoid.spicy", Topic: "food", Text: text}})
		if err == nil && len(rows) == 1 {
			f = rows[0]
		}
		return err
	}))
	if f.ID == "" {
		t.Fatal("expected a new personal fact")
	}
	return f
}

func disable(t *testing.T, db *p.DB, uid string) {
	t.Helper()
	checkError(t, db.Write(t.Context(), func(tx *gorm.DB) error {
		state, err := memory.Lock(tx, uid)
		if err != nil {
			return err
		}
		return state.Change(tx, false)
	}))
}
