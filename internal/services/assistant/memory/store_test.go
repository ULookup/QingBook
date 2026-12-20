package memory

import (
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/personal"
)

func memoryDB(t *testing.T) *p.DB {
	t.Helper()
	db, err := p.Open(t.Context(), "assistant", "", t.TempDir(), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err = db.Migrate(t.Context(), []any{&Policy{}, &Fact{}, &Evidence{}, &Job{}, &SourceTurn{}}); err != nil {
		t.Fatal(err)
	}
	return db
}

func change(t *testing.T, db *p.DB, fn func(*gorm.DB, *Policy) error) Policy {
	t.Helper()
	var state Policy
	err := db.Write(t.Context(), func(tx *gorm.DB) error {
		var err error
		if state, err = Lock(tx, "owner"); err != nil {
			return err
		}
		if !state.Enabled {
			if err = state.Change(tx, true); err != nil {
				return err
			}
		}
		return fn(tx, &state)
	})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func save(t *testing.T, db *p.DB, key, value string, at int64) Fact {
	t.Helper()
	var rows []Fact
	change(t, db, func(tx *gorm.DB, s *Policy) error {
		if err := s.Start(tx, nil); err != nil {
			return err
		}
		op := p.Random(8)
		if err := tx.Create(&SourceTurn{UID: s.UID, Operation: op, Thread: "thread", RecordedAt: at}).Error; err != nil {
			return err
		}
		var err error
		rows, err = s.Save(tx, s.Sequence, "thread", op, at, []personal.Fact{{Key: key, Topic: "food", Text: value}})
		return err
	})
	if len(rows) != 1 {
		t.Fatal("missing saved fact")
	}
	return rows[0]
}

func count(t *testing.T, db *p.DB, row any, want int64) {
	t.Helper()
	var n int64
	if err := db.Model(row).Count(&n).Error; err != nil || n != want {
		t.Fatalf("%T: got %d, want %d, err %v", row, n, want, err)
	}
}

func TestPolicyNoticeDefaultsOnlyOnFreshGrant(t *testing.T) {
	db := memoryDB(t)
	for i, step := range []struct {
		enabled bool
		notice  int
		want    int
	}{
		{true, 1, 1},
		{true, 0, 1},
		{false, 0, 0},
		{true, 0, NoticeVersion},
	} {
		err := db.Write(t.Context(), func(tx *gorm.DB) error {
			s, err := Lock(tx, "owner")
			if err != nil {
				return err
			}
			if step.notice == 0 {
				return s.Change(tx, step.enabled)
			}
			return s.Consent(tx, step.enabled, step.notice)
		})
		if err != nil {
			t.Fatal(err)
		}
		s, err := Read(db.DB, "owner")
		if err != nil || s.Enabled != step.enabled || s.Notice != step.want {
			t.Fatalf("step %d: enabled=%t notice=%d, err=%v", i, s.Enabled, s.Notice, err)
		}
	}
}

func TestMemoryOwnerCapExpiryAndEvidence(t *testing.T) {
	db := memoryDB(t)
	now := p.Now() - time.Hour.Milliseconds()
	pending := change(t, db, func(tx *gorm.DB, s *Policy) error { return s.Start(tx, nil) })
	for i := 0; i <= Limit; i++ {
		save(t, db, fmt.Sprintf("food.%03d", i), "我不吃香菜", now+int64(i))
	}
	for _, row := range []any{&Fact{}, &Evidence{}, &Job{}} {
		count(t, db, row, Limit)
	}
	state, err := Read(db.DB, "owner")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := state.Facts(db.DB)
	if err != nil || len(rows) != Limit || rows[Limit-1].Field != "food.001" {
		t.Fatal("wrong eviction order", err)
	}
	if state.accepts("food.000", pending.Sequence) || !state.accepts("food.other", pending.Sequence) {
		t.Fatal("eviction lost the ordering boundary or blocked an unrelated field")
	}
	deps := map[string]int64{rows[0].ID: rows[0].Version}
	if ok, err := state.Current(db.DB, deps); !ok || err != nil {
		t.Fatal("active dependency missing", err)
	}
	// A delayed extraction can affirm the oldest current fact and add a
	// new field in one batch. Evict a different fact, keeping both sources.
	change(t, db, func(tx *gorm.DB, s *Policy) error {
		if err := tx.Create(&SourceTurn{UID: s.UID, Operation: "late", Thread: "other", RecordedAt: now}).Error; err != nil {
			return err
		}
		_, err := s.Save(tx, pending.Sequence, "other", "late", now, []personal.Fact{
			{Key: "food.001", Topic: "food", Text: "我不吃香菜"},
			{Key: "food.other", Topic: "food", Text: "我不吃辣"},
		})
		return err
	})
	count(t, db, &Fact{}, Limit)
	count(t, db, &Evidence{}, Limit+1)
	if err = db.Where(p.Fields{"fact_id": rows[0].ID}).Delete(&Evidence{}).Error; err != nil {
		t.Fatal(err)
	}
	if ok, err := state.Current(db.DB, deps); ok || err != nil {
		t.Fatal("orphan accepted", err)
	}
	if eligible, err := state.Facts(db.DB); len(eligible) != Limit-1 || err != nil {
		t.Fatal("orphan entered prompt", err)
	}
	for _, remaining := range []int64{100, 0} {
		if err = db.Write(t.Context(), func(tx *gorm.DB) error { return Expire(tx, p.Now()+Lifetime.Milliseconds()) }); err != nil {
			t.Fatal(err)
		}
		count(t, db, &Fact{}, remaining)
	}
	count(t, db, &Evidence{}, 0)
	count(t, db, &Job{}, 0)
	state, err = Read(db.DB, "owner")
	if err != nil || len(state.Cutoffs) > Limit || state.accepts("food.000", pending.Sequence) || state.accepts("food.001", pending.Sequence) {
		t.Fatal("expiry or cutoff compaction allowed an older statement", err)
	}
}

func TestMemoryRemovingLastSourceOnlyOrdersItsOwnField(t *testing.T) {
	db := memoryDB(t)
	pending := change(t, db, func(tx *gorm.DB, s *Policy) error { return s.Start(tx, nil) })
	deleted := save(t, db, "food.cooking", "我常做家常菜", p.Now())
	if err := db.Write(t.Context(), func(tx *gorm.DB) error { return ClearThread(tx, "owner", "thread") }); err != nil {
		t.Fatal(err)
	}
	change(t, db, func(tx *gorm.DB, state *Policy) error {
		if state.accepts(deleted.Field, deleted.LastSeq) || !state.accepts("food.cooking.duration", pending.Sequence) {
			t.Error("removing a field must block its replay but leave independent subfields alone")
		}
		rows, err := state.Save(tx, pending.Sequence, "other", "slow", p.Now(), []personal.Fact{{Key: deleted.Field, Topic: "food", Text: "我很少做饭"}})
		if len(rows) != 0 {
			t.Error("delayed extraction revived a superseded value")
		}
		return err
	})
	for _, row := range []any{&Fact{}, &Evidence{}, &Job{}} {
		count(t, db, row, 0)
	}
	fresh := save(t, db, deleted.Field, deleted.Text, p.Now())
	if fresh.ID == deleted.ID {
		t.Fatal("new declaration reused the retired identity")
	}
}

func TestMemoryOrderingAndForgettingPersist(t *testing.T) {
	db := memoryDB(t)
	now := p.Now()
	old := save(t, db, "food.avoid.spicy", "我不吃辣", now)
	saved := save(t, db, "food.avoid.spicy", "我只吃微辣", now+1)
	if saved.ID == old.ID || saved.LastSeq <= old.LastSeq {
		t.Fatal("reused an invalidated fact ID")
	}
	change(t, db, func(tx *gorm.DB, state *Policy) error { return state.Start(tx, []string{"food.avoid"}) })
	change(t, db, func(tx *gorm.DB, state *Policy) error {
		if state.accepts("food.avoid.spicy", old.LastSeq) || !state.accepts("food.drink", old.LastSeq) {
			t.Error("stale or unrelated category was misclassified")
		}
		rows, err := state.Save(tx, old.LastSeq, "old-thread", "late", now, []personal.Fact{{Key: "food.avoid.spicy", Topic: "food", Text: "我不吃辣"}})
		if len(rows) > 0 {
			t.Error("late answer resurrected an erased value")
		}
		return err
	})
	count(t, db, &Fact{}, 0)
	fresh := save(t, db, "food.avoid.spicy", "我又喜欢吃辣了", now+2)
	if fresh.ID == saved.ID || fresh.ID == old.ID {
		t.Fatal("reused stale ID after re-learning")
	}
}

func TestMemoryJobLeasesAndRetryLimit(t *testing.T) {
	db, ctx := memoryDB(t), t.Context()
	change(t, db, func(tx *gorm.DB, s *Policy) error {
		if err := s.Start(tx, nil); err != nil {
			return err
		}
		return QueueLearning(tx, *s, s.Sequence, 1, "room", "op", "origin")
	})
	first, err := Claim(ctx, db, Learn)
	if err != nil || first == nil || first.Attempts != 1 {
		t.Fatal("first lease", err)
	}
	if duplicate, err := Claim(ctx, db, Learn); err != nil || duplicate != nil {
		t.Fatal("double claim", err)
	}
	for attempt := 2; attempt <= 5; attempt++ {
		if err = db.Model(&Job{}).Where(p.Fields{"job_id": first.ID}).Update("due_at", p.Now()-1).Error; err != nil {
			t.Fatal(err)
		}
		job, err := Claim(ctx, db, Learn)
		if err != nil || job == nil || job.Lease == first.Lease || job.Attempts != attempt {
			t.Fatal("new lease", err)
		}
		if err = first.Complete(db.DB); err != nil {
			t.Fatal(err)
		}
		if live, err := job.Live(db.DB); err != nil || !live {
			t.Fatal("old worker removed current lease", err)
		}
		if err = job.Retry(db.DB); err != nil {
			t.Fatal(err)
		}
		if next, err := Claim(ctx, db, Learn); err != nil || next != nil {
			t.Fatal("retry backoff ignored", err)
		}
	}
	count(t, db, &Job{}, 0)
}
