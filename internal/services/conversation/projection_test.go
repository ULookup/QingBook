package conversation

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// Use an isolated MySQL database when supplied, otherwise test the local engine.
func projectionStore(t *testing.T) *Service {
	t.Helper()
	db, err := p.Open(t.Context(), "conversation", os.Getenv("QS_TEST_CONVERSATION_MYSQL_DSN"), t.TempDir(), 8)
	if err != nil {
		t.Fatal("cannot open projection test database")
	}
	t.Cleanup(func() { db.Close() })
	if err = db.Migrate(t.Context(), Models); err != nil {
		t.Fatal(err)
	}
	return &Service{DB: db}
}

func checkIndex(t *testing.T, s *Service, ids []string, want map[string]int64) {
	t.Helper()
	var rows []ConversationIndex
	if err := s.DB.Where(p.Fields{"cid": ids}).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int64)
	for _, row := range rows {
		got[row.CID] = row.Seq
	}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestProjectHeadsRollback(t *testing.T) {
	ctx := t.Context()
	s := projectionStore(t)
	prefix := p.ID("g")
	a, b, c := prefix+"a", prefix+"b", prefix+"c"
	ids := []string{a, b, c}
	before := map[string]int64{a: 3, b: 7}
	if err := s.ProjectHeads(ctx, before); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("fail after updating existing heads")
	var batches [][]string
	if err := s.DB.Callback().Create().After("gorm:create").Register("fail_second_batch", func(tx *gorm.DB) {
		if rows, ok := tx.Statement.Dest.(*[]ConversationIndex); ok {
			var order []string
			for _, row := range *rows {
				order = append(order, row.CID)
			}
			batches = append(batches, order)
			if len(batches) == 2 {
				tx.AddError(injected)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	next := map[string]int64{c: 1, b: 4, a: 8}
	if err := s.ProjectHeads(ctx, next); !errors.Is(err, injected) {
		t.Fatalf("expected rollback, got %v", err)
	}
	if len(batches) != 2 || !slices.Equal(batches[0], ids) || !slices.Equal(batches[1], []string{a}) {
		t.Fatal("expected sorted bulk creation followed by only advancing existing rows", batches)
	}
	checkIndex(t, s, ids, before)
	if err := s.ProjectHeads(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := s.Project(ctx, p.Event{Kind: "conversation.changed", CID: c, Seq: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.ProjectHeads(ctx, nil); err != nil {
		t.Fatal(err)
	}
	checkIndex(t, s, ids, map[string]int64{a: 8, b: 7, c: 2})
}

func TestProjectHeadsConcurrentReplay(t *testing.T) {
	s := projectionStore(t)
	ctx := t.Context()
	prefix := p.ID("g")
	const workers, rounds = 8, 8
	want := make(map[string]int64)
	for i := range 24 {
		want[fmt.Sprintf("%s-%d", prefix, i)] = workers*rounds + int64(i)
	}
	done := make(chan error, workers)
	for w := range workers {
		go func() {
			for r := rounds; r > 0; r-- {
				batch := make(map[string]int64)
				for cid, v := range want {
					batch[cid] = v - int64((workers-1-w)*rounds+rounds-r)
				}
				if err := s.ProjectHeads(ctx, batch); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	for range workers {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	checkIndex(t, s, slices.Collect(maps.Keys(want)), want)
}
