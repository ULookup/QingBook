package assistant

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

const (
	streamKey  = "test-no-network"
	streamDone = "data: [DONE]\n\n"
)

func streamEvent(delta, finish string) string {
	return fmt.Sprintf(`data: {"choices":[{"index":0,"delta":%s,"finish_reason":%q}]}`+"\n\n", delta, finish)
}

func streamText(text, finish string) string {
	return streamEvent(fmt.Sprintf(`{"content":%q}`, text), finish)
}

func streamCalls(calls, finish string) string {
	return streamEvent(`{"tool_calls":[`+calls+`]}`, finish)
}

type previews []string

func (events *previews) emit(u *assistantpb.AssistantUpdate) error {
	switch {
	case u.GetDelta() != "":
		*events = append(*events, u.GetDelta())
	case u.GetReset_():
		*events = append(*events, "<reset>")
	case u.GetProgress() != "":
		*events = append(*events, "<"+u.GetProgress()+">")
	default:
		return p.Invalid
	}
	return nil
}

func TestRoundPreviewOnlyAnnouncesVisibleText(t *testing.T) {
	body := streamText(" ", "") + streamText("你", "") + streamText("好", "stop") + streamDone
	for _, private := range []bool{false, true} {
		var events previews
		send := emitUpdate(events.emit).roundPreview(private)
		m, err := readStream(t.Context(), strings.NewReader(body), streamKey, send)
		want := []string{" ", "<writing>", "你", "好"}
		if private {
			want = nil
		}
		if err != nil || m.Content != " 你好" || !slices.Equal(events, want) {
			t.Fatalf("private=%t got %q, %v, %v", private, events, m, err)
		}
	}
}

func TestStreamEventFraming(t *testing.T) {
	body := "\xef\xbb\xbf: 心跳\r\nid: a\r\n\r\n" +
		streamEvent(`{"role":"assistant","reasoning_content":"never show","content":null}`, "") +
		"data: {\"choices\": [\rdata: {\"delta\":{\"content\":\"     你\"}}]}\r\r" +
		streamText("好\n", "") +
		streamText(" 🌞 ", "stop") +
		`data: {"choices":[],"usage":{"completion_tokens":50}}` + "\n\n" + streamDone
	for _, r := range []io.Reader{
		iotest.OneByteReader(strings.NewReader(body)),
		iotest.DataErrReader(strings.NewReader(strings.ReplaceAll(strings.ReplaceAll(body, "\r\n", "\n"), "\n", "\r\n"))),
	} {
		var events previews
		m, err := readStream(t.Context(), r, streamKey, events.emit)
		if err != nil || m.Role != "assistant" || m.Content != "     你好\n 🌞 " || !slices.Equal(events, []string{"     你", "好\n", " 🌞 "}) {
			t.Fatalf("framing %q, %v, %v", events, m, err)
		}
	}
}

func TestStreamGuardsCredentialAcrossChunks(t *testing.T) {
	for i := 1; i < len(streamKey); i++ {
		var events previews
		body := streamText("结果"+streamKey[:i], "") + streamText(streamKey[i:], "stop") + streamDone
		if _, err := readStream(t.Context(), strings.NewReader(body), streamKey, events.emit); err != failed || !slices.Equal(events, []string{"结果"}) {
			t.Fatalf("credential split %d exposed %q, %v", i, events, err)
		}
	}
	var events previews
	body := streamText("答test-", "") + streamText("通过test", "stop") + streamDone
	m, err := readStream(t.Context(), strings.NewReader(body), streamKey, events.emit)
	if err != nil || m.Content != "答test-通过test" || !slices.Equal(events, []string{"答", "test-通过", "test"}) {
		t.Fatalf("safe prefixes %q, %v, %v", events, m, err)
	}
	events = nil
	body = streamCalls(`{"index":0,"id":"p","type":"function","function":{"name":"prepare_schedule","arguments":"{\"title\":\"test-no-"}}`, "") +
		streamCalls(`{"index":0,"function":{"arguments":"\\u006eetwork\"}"}}`, "tool_calls") + streamDone
	if _, err := readStream(t.Context(), strings.NewReader(body), streamKey, events.emit); err != failed || len(events) != 0 {
		t.Fatalf("escaped tool echo %q, %v", events, err)
	}
}

func TestStreamBlocksToolEchoBeforeFinish(t *testing.T) {
	var events previews
	round := streamRound{key: streamKey, emit: events.emit}
	start := `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call","type":"function","function":{"name":"prepare_schedule","arguments":"test-no-"}}]}}]}`
	end := `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"network"}}]}}]}`
	if err := round.accept([]byte(start)); err != nil {
		t.Fatal(err)
	}
	if err := round.accept([]byte(end)); err != failed || len(events) != 0 {
		t.Fatalf("echo was not blocked immediately, events %q, %v", events, err)
	}
}

func TestStreamRejectsIncompleteOrUnsafeRounds(t *testing.T) {
	stop := streamText("好", "stop")
	part := streamText("部分", "")
	call := `{"index":0,"type":"function","id":"t","function":{"name":"current_time","arguments":"{}"}}`
	for name, body := range map[string]string{
		"no finish":          part + streamDone,
		"truncated event":    stop + "data: [DONE]\n",
		"no marker":          stop,
		"early marker":       streamDone,
		"repeated finish":    stop + stop + streamDone,
		"late content":       stop + part + streamDone,
		"empty":              streamText(" \n", "stop") + streamDone,
		"nul":                streamEvent(`{"content":"\u0000"}`, "stop") + streamDone,
		"role":               streamEvent(`{"role":"system"}`, "") + stop + streamDone,
		"cut":                streamText("缺", "length") + streamDone,
		"filtered":           streamText("缺", "content_filter") + streamDone,
		"provider error":     `data: {"error":{"message":"secret"}}` + "\n\n" + stop + streamDone,
		"event error":        "event: error\n\n" + stop + streamDone,
		"malformed":          "data: x\n\n" + stop + streamDone,
		"invalid UTF-8":      "data: \xff\n\n" + stop + streamDone,
		"multiple":           `data: {"choices":[{},{}]}` + "\n\n" + stop + streamDone,
		"another index":      `data: {"choices":[{"index":1}]}` + "\n\n" + stop + streamDone,
		"wrong finish":       streamCalls(call, "stop") + streamDone,
		"missing tool":       streamText("ok", "tool_calls") + streamDone,
		"missing index":      streamCalls(strings.Replace(call, `"index":0,`, "", 1), "tool_calls") + streamDone,
		"index gap":          streamCalls(strings.Replace(call, "0", "2", 1), "tool_calls") + streamDone,
		"index overflow":     streamCalls(strings.Replace(call, "0", "1000000", 1), "tool_calls") + streamDone,
		"tool identity":      streamCalls(call, "") + streamCalls(`{"index":0,"id":"other"}`, "tool_calls") + streamDone,
		"overlong arguments": streamCalls(strings.Replace(call, "{}", strings.Repeat("x", maxToolArgs+1), 1), "tool_calls") + streamDone,
		"overlong answer":    streamText(strings.Repeat("字", maxReplyRunes+1), "stop") + streamDone,
		"overlong event":     strings.Repeat(":", maxResponse) + "\n\n" + stop + streamDone,
		"overlong aggregate": strings.Repeat(streamEvent(`{"reasoning_content":"`+strings.Repeat("r", maxResponse/2)+`"}`, ""), 2) + stop + streamDone,
		"overlong wire":      strings.Repeat(strings.Repeat(":", maxResponse/2)+"\n\n", 16) + stop + streamDone,
	} {
		t.Run(name, func(t *testing.T) {
			var events previews
			if _, err := readStream(t.Context(), strings.NewReader(body), streamKey, events.emit); err == nil {
				t.Fatal("accepted unsafe stream")
			}
			switch name {
			case "filtered", "cut", "wrong finish", "missing tool":
				if len(events) > 0 {
					t.Fatal("released part of a rejected event")
				}
			}
		})
	}
}

type streamAuth struct{ authpb.AuthClient }

func (streamAuth) CheckSession(ctx context.Context, _ *commonpb.Empty, _ ...grpc.CallOption) (*commonpb.Empty, error) {
	return &commonpb.Empty{}, ctx.Err()
}

type streamConfig struct{ cfg *configcenterpb.ModelConfig }

func (m streamConfig) ReadModelConfig(ctx context.Context, _ *configcenterpb.ModelAccess, _ ...grpc.CallOption) (*configcenterpb.ModelConfig, error) {
	return m.cfg, ctx.Err()
}

func localStreamModel(t *testing.T, serve http.HandlerFunc) (*Service, *configcenterpb.ModelConfig) {
	t.Helper()
	server := httptest.NewServer(serve)
	t.Cleanup(server.Close)
	c := &configcenterpb.ModelConfig{Settings: modelconfig.Defaults(), ApiKey: streamKey}
	c.Settings.Enabled = true
	c.Settings.Version = 1
	c.Settings.Model = "deepseek-flash"
	c.Settings.Endpoint = server.URL + "/chat/completions"
	s := New(nil, Clients{Auth: streamAuth{}, ConfigCenter: streamConfig{c}}, "test", true, 1)
	t.Cleanup(s.Close)
	return s, c
}

func TestStreamHTTPStatusAndType(t *testing.T) {
	for _, tc := range []struct {
		code  int
		media string
	}{{400, "text/event-stream"}, {429, "text/event-stream"}, {200, "application/json"}, {200, "text/event-stream-broken"}} {
		s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", tc.media)
			w.WriteHeader(tc.code)
			_, _ = io.WriteString(w, streamText("不可见", "stop")+streamDone)
		})
		var events previews
		if _, err := s.generateStream(t.Context(), c, request{Stream: true}, events.emit); err != failed || len(events) != 0 {
			t.Errorf("accepted %+v, %q, %v", tc, events, err)
		}
	}
}
