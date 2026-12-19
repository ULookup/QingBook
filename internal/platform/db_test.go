package platform

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	commonpb "qingbook/internal/rpc/proto"
)

func TestDatabaseOpenRejectsIncompleteSettings(t *testing.T) {
	const secret = "sensitive-test-value"
	for _, dsn := range []string{"", "user:" + secret + "@tcp(127.0.0.1:3306)", "user:" + secret + "@tcp(127.0.0.1:3306)/"} {
		db, err := Open(t.Context(), "space", dsn, "", 1)
		if err == nil {
			db.Close()
			t.Fatal("accepted an incomplete database configuration")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatal("database error exposed a credential")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Open(ctx, "space", "", t.TempDir(), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("opening with canceled context: %v", err)
	}
}

func TestCommandReplayAndRollback(t *testing.T) {
	ctx := WithIdentity(t.Context(), Identity{UID: "alice"})
	db, err := Open(ctx, "commands", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}

	var attempts int
	run := func(target string, fail bool) error {
		return db.Write(ctx, func(tx *gorm.DB) error {
			return db.Command(ctx, tx, "change", "same-id", &commonpb.UserID{UserId: target}, &commonpb.Empty{}, func() error {
				attempts++
				if err := TakeQuota(tx, "one", time.Minute, 1); err != nil {
					return err
				}
				if err := Emit(ctx, tx, Event{Kind: "test", Key: target}); err != nil {
					return err
				}
				if fail {
					return Unavailable
				}
				return nil
			})
		})
	}
	if err = run("bob", true); !errors.Is(err, Unavailable) {
		t.Fatal(err)
	}
	for _, model := range sharedModels {
		var count int64
		if err = db.Model(model).Count(&count).Error; err != nil || count != 0 {
			t.Fatalf("%T survived rollback: %d, %v", model, count, err)
		}
	}
	for range 2 {
		if err = run("bob", false); err != nil {
			t.Fatal(err)
		}
	}
	if err = run("other", false); !errors.Is(err, Duplicate) {
		t.Fatalf("unexpected replay error: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("empty response replay ran %d attempts", attempts)
	}
	var command CommandResult
	if err = db.Take(&command).Error; err != nil || command.Result == nil || len(command.Result) != 0 {
		t.Fatal("empty protobuf must be distinguishable from an uncommitted result", err)
	}
}
