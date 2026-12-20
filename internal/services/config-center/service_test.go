package configcenter

import (
	"encoding/base64"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

func TestBootstrapCredentials(t *testing.T) {
	admin, reader := p.Random(32), p.Random(32)
	master := base64.StdEncoding.EncodeToString([]byte(p.Random(16)))
	for _, keys := range [][3]string{{"", admin, reader}, {master, "", reader}, {master, admin, ""}, {master, reader, reader}, {master, master, reader}, {master, admin, master}, {master, "short", reader}} {
		if _, err := New(nil, keys[0], keys[1], keys[2], false); err == nil {
			t.Error("incomplete or shared credentials accepted")
		}
	}
}

func TestAgentDefaultsAcrossSavedSnapshots(t *testing.T) {
	ctx := t.Context()
	db, err := p.Open(ctx, "config-center", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	master := base64.StdEncoding.EncodeToString([]byte(p.Random(16)))
	admin, reader := p.Random(32), p.Random(32)
	open := func() *Service {
		t.Helper()
		s, err := New(db, master, admin, reader, false)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	check := func(v *configcenterpb.ModelConfig, want bool) {
		t.Helper()
		cfg := v.Settings
		if cfg.GetRollingSummary() != want || cfg.GetHistorySearch() != want ||
			cfg.GetHistoryCrossThread() != want || cfg.GetHistoryPlanning() != want {
			t.Fatalf("wrong agent options at version %d", cfg.Version)
		}
		fields := view(v).(map[string]any)["settings"].(map[string]any)
		for _, field := range []string{"rolling_summary", "history_search", "history_cross_thread", "history_planning"} {
			if fields[field] != want {
				t.Fatalf("missing or wrong management field %s", field)
			}
		}
	}
	s := open()
	old := modelconfig.Defaults()
	check(&configcenterpb.ModelConfig{Settings: old}, true)
	old.Version, old.Enabled, old.Model, old.Endpoint = 1, true, "chat", "https://model.example/chat"
	old.RollingSummary, old.HistorySearch, old.HistoryCrossThread, old.HistoryPlanning = nil, nil, nil, nil
	old.RecentTurns, old.ToolRounds = 0, 0
	raw, err := proto.Marshal(&configcenterpb.ModelConfig{Settings: old, ApiKey: "test-credential"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&ModelConfig{SlotID: 1, Enabled: true, Version: 1, Sealed: s.aead.Seal(nil, nil, raw, aad(1))}).Error; err != nil {
		t.Fatal(err)
	}
	read := func() *configcenterpb.ModelConfig {
		t.Helper()
		cfg, err := open().ReadModelConfig(ctx, &configcenterpb.ModelAccess{Token: reader})
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	cfg := read()
	check(cfg, true)
	if cfg.Settings.Version != 1 || cfg.Settings.ToolRounds != 0 || cfg.Settings.RecentTurns != 0 {
		t.Fatal("defaulting changed the version or explicit zero limits")
	}
	save := func(body string) {
		t.Helper()
		req := httptest.NewRequest("PUT", "/admin/v1/ai", strings.NewReader(body))
		if _, err := s.save(req); err != nil {
			t.Fatal(err)
		}
	}
	save(`{"expected_version":1,"settings":{"enabled":true,"model":"chat","endpoint":"https://model.example/chat",
		"rolling_summary":false,"history_search":false,"history_cross_thread":false,"history_planning":false}}`)
	check(read(), false)
	save(`{"expected_version":2,"settings":{"enabled":true,"model":"chat","endpoint":"https://model.example/chat"}}`)
	check(read(), true)
}
