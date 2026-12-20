package assistant

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"strings"
	"time"
	"unicode/utf8"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

type emitUpdate func(*assistantpb.AssistantUpdate) error

// The turn goroutine owns progress. The SSE parser cannot announce tools
// before their complete arguments and the entire batch have been checked.
func (emit emitUpdate) stage(name string) error {
	if emit == nil {
		return nil
	}
	return emit(&assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Progress{Progress: name}})
}

// Only visible text starts writing. A new model round may follow a reset.
// History selection stays private until the server has verified its sources.
func (emit emitUpdate) roundPreview(private bool) emitUpdate {
	if emit == nil {
		return nil
	}
	if private {
		return func(*assistantpb.AssistantUpdate) error { return nil }
	}
	writing := false
	return func(u *assistantpb.AssistantUpdate) error {
		if !writing && strings.TrimSpace(u.GetDelta()) != "" {
			if err := emit.stage("writing"); err != nil {
				return err
			}
			writing = true
		}
		return emit(u)
	}
}

func (s *Service) generateStream(ctx context.Context, c *configcenterpb.ModelConfig, in request, emit emitUpdate) (message, error) {
	start := time.Now()
	defer func() { p.Observe("model_api", time.Since(start)) }()
	in.Stream = true
	resp, err := s.requestModel(ctx, c, in)
	if err != nil {
		return message{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "text/event-stream" {
		return message{}, failed
	}
	return readStream(ctx, resp.Body, c.ApiKey, emit)
}

// SSE accepts LF, CRLF and bare CR. Dispatch a CR immediately, even when
// the next byte is in another network packet or the provider is idle.
func splitStreamLines() bufio.SplitFunc {
	var afterCR bool
	var scanned int
	return func(data []byte, _ bool) (int, []byte, error) {
		start := 0
		if afterCR && len(data) > 0 && data[0] == '\n' {
			start = 1
		}
		scanned = max(scanned, start)
		next := bytes.IndexAny(data[scanned:], "\r\n")
		if next < 0 {
			scanned = len(data)
			return 0, nil, nil
		}
		at := scanned + next
		scanned = 0
		afterCR = data[at] == '\r'
		return at + 1, data[start:at], nil
	}
}

const maxStream = 8 << 20

// Both an unfinished event at EOF and an otherwise valid finish_reason
// without a complete [DONE] event are truncations.
func readStream(ctx context.Context, src io.Reader, key string, emit emitUpdate) (message, error) {
	scan := bufio.NewScanner(io.LimitReader(src, maxStream))
	scan.Split(splitStreamLines())
	scan.Buffer(make([]byte, 4096), maxResponse+2)
	round := streamRound{key: key, emit: emit}
	var data bytes.Buffer
	size := 0
	first := true
	for scan.Scan() {
		if ctx.Err() != nil {
			return message{}, modelFailure(ctx)
		}
		line := scan.Bytes()
		if first {
			line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
			first = false
		}
		size += len(line) + 1
		if size > maxResponse || !utf8.Valid(line) {
			return message{}, failed
		}
		if len(line) == 0 {
			size = 0
			payload := bytes.TrimSpace(data.Bytes())
			if bytes.Equal(payload, []byte("[DONE]")) {
				return round.complete()
			}
			if len(payload) != 0 {
				if err := round.accept(payload); err != nil {
					return message{}, err
				}
			}
			data.Reset()
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "data":
			data.Write(value)
			data.WriteByte('\n')
		case "event":
			if string(value) == "error" {
				return message{}, failed
			}
		}
	}
	return message{}, modelFailure(ctx)
}

type callFragment struct {
	Index *int `json:"index"`
	toolCall
}

// Bound array decoding before allocation. The extra element detects
// overflow, even if an event contains thousands of empty objects.
type streamChunk struct {
	Choices [2]json.RawMessage `json:"choices"`
	Usage   *json.RawMessage   `json:"usage"`
	Error   *json.RawMessage   `json:"error"`
}

type streamChoice struct {
	Index int `json:"index"`
	Delta struct {
		Role      string                            `json:"role"`
		Content   string                            `json:"content"`
		Reasoning string                            `json:"reasoning_content"`
		Calls     [maxToolCalls + 1]json.RawMessage `json:"tool_calls"`
		CallID    string                            `json:"tool_call_id"`
	} `json:"delta"`
	Finish string `json:"finish_reason"`
}

type streamRound struct {
	key               string
	emit              emitUpdate
	content           strings.Builder
	calls             []toolCall
	arguments         [maxToolCalls]strings.Builder
	finished          bool
	size, runes, sent int
}

func (r *streamRound) accept(payload []byte) error {
	var chunk streamChunk
	if len(r.key) >= 8 && bytes.Contains(payload, []byte(r.key)) ||
		json.Unmarshal(payload, &chunk) != nil || chunk.Error != nil {
		return failed
	}
	if chunk.Choices[0] == nil && chunk.Usage != nil {
		return nil
	}
	var c streamChoice
	if r.finished || chunk.Choices[1] != nil || bytes.Equal(chunk.Choices[0], []byte("null")) ||
		json.Unmarshal(chunk.Choices[0], &c) != nil {
		return failed
	}
	d := c.Delta
	if c.Index != 0 || d.Role != "" && d.Role != "assistant" || d.CallID != "" ||
		strings.ContainsRune(d.Content, 0) || d.Calls[maxToolCalls] != nil {
		return failed
	}
	// Validate the finish reason before releasing any part of this event.
	// A provider can attach content_filter to the same packet as the text.
	if c.Finish != "" {
		hasTools := len(r.calls) > 0 || d.Calls[0] != nil
		if !hasTools && c.Finish != "stop" || hasTools && c.Finish != "tool_calls" {
			return failed
		}
	}
	r.size += len(d.Content) + len(d.Reasoning) + len(d.Role)
	r.runes += utf8.RuneCountInString(d.Content)
	if r.size > maxResponse || r.runes > maxReplyRunes || r.content.Len()+len(d.Content) > maxReplyBytes {
		return failed
	}
	if err := appendChecked(&r.content, d.Content, r.key); err != nil {
		return err
	}
	if d.Calls[0] != nil {
		first := len(r.calls) == 0
		for _, raw := range d.Calls {
			if raw == nil {
				break
			}
			var fragment callFragment
			if json.Unmarshal(raw, &fragment) != nil {
				return failed
			}
			if err := r.addTool(fragment); err != nil {
				return err
			}
		}
		if first && r.sent != 0 {
			if err := r.emit(&assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Reset_{Reset_: true}}); err != nil {
				return err
			}
		}
	}
	if len(r.calls) == 0 && d.Content != "" {
		if err := r.preview(false); err != nil {
			return err
		}
	}
	r.finished = c.Finish != ""
	return nil
}

// Arguments may arrive interleaved. Indexes are bounded before allocation.
// A missing slot or conflicting identity invalidates the entire round.
func (r *streamRound) addTool(part callFragment) error {
	if part.Index == nil || *part.Index < 0 || *part.Index >= maxToolCalls {
		return toolRejected
	}
	for len(r.calls) <= *part.Index {
		r.calls = append(r.calls, toolCall{})
	}
	call := &r.calls[*part.Index]
	args := &r.arguments[*part.Index]
	r.size += len(part.ID) + len(part.Type) + len(part.Function.Name) + len(part.Function.Arguments)
	if r.size > maxResponse || part.Type != "" && part.Type != "function" ||
		part.ID != "" && call.ID != "" && call.ID != part.ID ||
		len(call.Function.Name)+len(part.Function.Name) > 80 ||
		args.Len()+len(part.Function.Arguments) > maxToolArgs {
		return toolRejected
	}
	if part.ID != "" {
		if !p.ValidID(part.ID) {
			return toolRejected
		}
		call.ID = part.ID
	}
	if part.Type != "" {
		call.Type = part.Type
	}
	call.Function.Name += part.Function.Name
	return appendChecked(args, part.Function.Arguments, r.key)
}

// Search the newly decoded bytes plus the overlap where a key could
// straddle packets. Protect hidden tool arguments as soon as they arrive.
func appendChecked(dst *strings.Builder, next, key string) error {
	if next == "" {
		return nil
	}
	start := max(0, dst.Len()-len(key)+1)
	dst.WriteString(next)
	if strings.Contains(dst.String()[start:], key) {
		return failed
	}
	return nil
}

// Hold only the longest suffix that could still become the credential.
// Configured keys are printable ASCII, so each cut is a UTF-8 boundary.
func (r *streamRound) preview(final bool) error {
	text := r.content.String()
	end := len(text)
	if !final {
		end = max(r.sent, len(text)-len(r.key)+1)
		for end < len(text) && !strings.HasPrefix(r.key, text[end:]) {
			end++
		}
	}
	if end == r.sent {
		return nil
	}
	delta := text[r.sent:end]
	r.sent = end
	return r.emit(&assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Delta{Delta: delta}})
}

func (r *streamRound) complete() (message, error) {
	if !r.finished {
		return message{}, failed
	}
	for i, call := range r.calls {
		r.calls[i].Function.Arguments = r.arguments[i].String()
		if call.ID == "" || call.Type != "function" || call.Function.Name == "" {
			return message{}, toolRejected
		}
	}
	m, err := checkedMessage(message{Role: "assistant", Content: r.content.String(), Calls: r.calls}, r.key)
	if err != nil {
		return message{}, err
	}
	if len(r.calls) == 0 {
		if err := r.preview(true); err != nil {
			return message{}, err
		}
	}
	return m, nil
}
