package app

import (
	"slices"
	"testing"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/space"
)

func TestServiceMigration(t *testing.T) {
	t.Setenv("QS_AUTO_MIGRATE", "false")
	t.Setenv("QS_DATA_DIR", t.TempDir())
	t.Setenv("QS_MYSQL_DSN", "")
	t.Setenv("QS_S3_ENDPOINT", "")
	ctx := t.Context()
	c, err := readConfig("local", true)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// Restart with runtime migration disabled, then verify every domain in isolation.
	c.AutoMigrate = false
	for domain, models := range schemas {
		t.Run(domain, func(t *testing.T) {
			db, err := c.openDatabase(ctx, domain)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var expected []string
			for _, model := range append([]any{&p.Outbox{}, &p.CommandResult{}, &p.Quota{}}, models...) {
				stmt := &gorm.Statement{DB: db.DB}
				if err := stmt.Parse(model); err != nil {
					t.Fatal(err)
				}
				expected = append(expected, stmt.Table)
				if len(stmt.Schema.PrimaryFields) == 0 {
					t.Errorf("%s has no primary key", stmt.Table)
				}
				if _, ok := model.(*space.Notification); ok && !slices.Equal(stmt.Schema.PrimaryFieldDBNames, []string{"uid", "notice_id"}) {
					t.Errorf("incompatible notification primary key: %v", stmt.Schema.PrimaryFieldDBNames)
				}
				for _, idx := range stmt.Schema.ParseIndexes() {
					if !db.Migrator().HasIndex(model, idx.Name) {
						t.Errorf("%s missing index %s", stmt.Table, idx.Name)
					}
				}
			}
			tables, err := db.Migrator().GetTables()
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(expected)
			slices.Sort(tables)
			if !slices.Equal(tables, expected) {
				t.Fatalf("got %v, want %v", tables, expected)
			}
		})
	}

	db, err := c.openDatabase(ctx, "space")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Create(&space.Notification{UID: "a", NoticeID: "shared", Seen: true}).Error; err != nil {
		t.Fatal(err)
	}
	if err = c.migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err = db.Create(&space.Notification{UID: "b", NoticeID: "shared"}).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.Create(&space.Notification{UID: "a", NoticeID: "shared"}).Error; !p.Unique(err) {
		t.Fatalf("lost primary key or row on restart: %v", err)
	}
	var row space.Notification
	if err = db.Where(p.Fields{"uid": "a", "notice_id": "shared"}).Take(&row).Error; err != nil || !row.Seen || row.CreatedAt != 0 {
		t.Fatalf("unexpected notification after migration: %+v, %v", row, err)
	}
}

func TestOneShotMigrationRequiresOnlyOwnerDatabase(t *testing.T) {
	t.Setenv("QS_MYSQL_DSN", "user@tcp(db:3306)/qs_space")
	t.Setenv("QS_S3_ENDPOINT", "")
	t.Setenv("QS_AUTO_MIGRATE", "false")
	// A one-shot migration must not parse unrelated runtime settings.
	t.Setenv("QS_TIMEOUT", "unused")
	c, err := readConfig("space", true)
	if err != nil || !c.AutoMigrate || !slices.Equal(c.databases(), []string{"space"}) {
		t.Fatalf("migration config: %v", err)
	}
	for _, role := range []string{"gateway", "message", "space-projector", "local"} {
		if _, err = readConfig(role, true); err == nil {
			t.Errorf("accepted %s migration with one service DSN", role)
		}
	}
	t.Setenv("QS_DB_MAX_OPEN", "0")
	if _, err = readConfig("space", true); err == nil {
		t.Fatal("accepted invalid database pool size")
	}
	t.Setenv("QS_DB_MAX_OPEN", "1")
	t.Setenv("QS_MYSQL_DSN", "")
	if _, err = readConfig("space", true); err == nil {
		t.Fatal("accepted missing service DSN")
	}
}
