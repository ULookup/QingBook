package gateway

import (
	"bytes"
	"encoding/json"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	assistantpb "qingbook/internal/services/assistant/proto"
)

// Keep the established ProtoJSON defaults (including string int64s), but
// never serialize the deprecated memory property, even when it is empty.
// This boundary is shared by HTTP, WS, stored replies and stream finals.
func marshalPublic(out proto.Message) (json.RawMessage, error) {
	wire, err := (protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}).Marshal(out)
	if err != nil {
		return nil, err
	}
	switch out.(type) {
	case *assistantpb.AssistantTurn, *assistantpb.AssistantHistory, *assistantpb.ActionResult:
	default:
		return wire, nil
	}
	// Ordinary text-only turns and histories need no second JSON pass.
	if !bytes.Contains(wire, []byte("memory")) {
		return wire, nil
	}
	var root map[string]any
	if err := json.Unmarshal(wire, &root); err != nil {
		return nil, err
	}
	stripLegacyAction(root)
	if turns, ok := root["turns"].([]any); ok {
		for _, turn := range turns {
			if item, ok := turn.(map[string]any); ok {
				stripLegacyAction(item)
			}
		}
	}
	return json.Marshal(root)
}

func stripLegacyAction(item map[string]any) {
	if action, ok := item["action"].(map[string]any); ok {
		if action["kind"] == "save_memory" || action["kind"] == "prepare_memory" {
			item["action"] = nil
		} else {
			delete(action, "memory")
		}
	}
	if tools, ok := item["tools"].([]any); ok {
		item["tools"] = slices.DeleteFunc(tools, func(tool any) bool { return tool == "prepare_memory" || tool == "save_memory" })
	}
}
