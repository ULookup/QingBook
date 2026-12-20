package assistant

import (
	"encoding/json"
	"strings"
	"testing"

	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/config-center/modelconfig"
)

func TestTurnLinksCoverFittedInputsAcrossToolRounds(t *testing.T) {
	memories := []*assistantpb.Memory{
		{MemoryId: "one", Version: 4, Text: "红茶"},
		{MemoryId: "two", Version: 2, Text: "乌龙茶"},
		{MemoryId: "three", Version: 8, Text: strings.Repeat("不应发送", 100)},
	}
	f := &frame{memory: memories, recent: []Turn{
		{Question: "饮品", Answer: "茶", Sources: &TurnMemory{Links: []memoryLink{
			{ID: "inherited", Version: 6, ProvidedAt: 1}, {ID: "one", Version: 4, ProvidedAt: 1},
		}}},
	}}
	cfg := modelconfig.Defaults()
	cfg.ContextBytes = 512
	in, err := f.build(cfg)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(in)
	body := string(data)
	if !strings.Contains(body, "乌龙茶") || strings.Contains(body, "不应发送") || strings.Contains(body, "two") {
		t.Fatal("sent truncated candidate or internal memory metadata")
	}
	// A later tool exchange can shrink the available budget. Neither that
	// round nor an internal trial build may replace the earlier disclosure.
	f.exchange = []message{{Role: "tool", Content: strings.Repeat("x", 310)}}
	if _, err := f.build(cfg); err != nil {
		t.Fatal(err)
	}
	links := f.links()
	if len(links) != 3 || links[0].ID != "one" || links[0].ProvidedAt == 0 || links[1].ID != "two" ||
		links[1].Version != 2 || links[1].ProvidedAt == 0 || links[2].ID != "inherited" || links[2].ProvidedAt != 0 {
		t.Fatalf("unexpected retained references: %+v", links)
	}
	next := TurnMemory{Links: links}
	if next.allowed(map[string]int64{"one": 4, "two": 2}) || next.allowed(map[string]int64{"one": 2, "two": 2, "inherited": 6}) || !next.allowed(dependencies(links)) {
		t.Fatal("invalid dependency filtering")
	}
}
