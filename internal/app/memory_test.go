package app

import (
	"net/http"
	"slices"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/vector"
)

func TestMemoryConfigIsScoped(t *testing.T) {
	t.Setenv("QS_AUTO_MIGRATE", "true")
	t.Setenv("QS_MYSQL_DSN", "user@tcp(db:3306)/qs_assistant")
	t.Setenv("QS_MEMORY_QDRANT_URL", "http://index:6333")
	t.Setenv("QS_MEMORY_ENCODER_URL", "http://encoder:8080")
	t.Setenv("QS_MEMORY_ENCODER_KEY", p.Random(24))
	t.Setenv("QS_MEMORY_QDRANT_KEY", "")
	t.Setenv("QS_CONFIG_READ_TOKEN", p.Random(24))
	t.Setenv("QS_CONFIG_ADMIN_TOKEN", p.Random(24))
	for _, role := range []string{"assistant", "memory-worker"} {
		if _, err := ReadConfig(role); err == nil {
			t.Fatalf("incomplete memory configuration accepted on %s", role)
		}
	}
	t.Setenv("QS_MEMORY_QDRANT_KEY", p.Random(24))
	for _, role := range []string{"assistant", "memory-worker", "calendar", "config-center", "message"} {
		c, err := ReadConfig(role)
		if err != nil {
			t.Fatal(role, err)
		}
		if role != "assistant" && role != "memory-worker" {
			if c.Memory != (vector.Config{}) {
				t.Fatalf("memory credentials on unrelated role %s", role)
			}
			continue
		}
		if !slices.Equal(c.databases(), []string{"assistant"}) || !c.Memory.Enabled() {
			t.Fatal("wrong data boundary", role)
		}
		if c.ConfigAdminToken != "" || (role == "memory-worker") != (c.ConfigReadToken == "") {
			t.Fatal("unexpected chat model privileges", role)
		}
		if c.AutoMigrate != (role == "assistant") {
			t.Fatal("only the assistant may bootstrap tables")
		}
	}
	if _, err := readConfig("memory-worker", true); err == nil {
		t.Fatal("only Assistant should own schema migrations")
	}
}

func TestMemoryWorkerNeverBootstrapsAssistant(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	worker := Config{Role: "memory-worker", DataDir: dir, MaxOpen: 1, AutoMigrate: true}
	if db, err := worker.openDatabase(ctx, "assistant"); err == nil {
		_ = db.Close()
		t.Fatal("worker started without assistant migrations")
	}
	db, err := p.Open(ctx, "assistant", "", dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if db.Migrator().HasTable(&memory.Policy{}) || db.Migrator().HasTable(&memory.SourceTurn{}) {
		t.Fatal("worker must not create owner tables even when auto migration is configured")
	}
}

// The production role needs no Auth, cache, broker or model endpoint. Use
// the same directory in two processes' place so cleanup is independently
// observable from a second connection even without an encoder or Qdrant.
func TestStandaloneMemoryWorkerExpiresWithoutVectorService(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	owner := Config{Role: "assistant", DataDir: dir, MaxOpen: 2, AutoMigrate: true}
	db, err := owner.openDatabase(ctx, "assistant")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	f := memory.Fact{ID: p.Random(16), UID: "owner", Field: "food", Epoch: 1, ExpiresAt: p.Now() - 1}
	if err := db.Create(&f).Error; err != nil {
		t.Fatal(err)
	}
	w, err := Start(ctx, Config{Role: "memory-worker", DataDir: dir, MaxOpen: 2, AdminAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.PublicURL != "" || w.Assistant != nil || w.Gateway != nil || len(w.conns) != 0 || len(w.servers) != 0 || w.MemoryWorker == nil || w.MemoryWorker.Client != nil || len(w.DB) != 1 {
		t.Fatal("a standalone worker must only own the maintenance loop")
	}
	resp, err := http.Get(w.AdminURL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal("worker not ready")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		var n int64
		if err = db.Model(&memory.Fact{}).Count(&n).Error; err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("expiry worker did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
