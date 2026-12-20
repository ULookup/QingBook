package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	authpb "qingbook/internal/services/auth/proto"
)

type streamProbe struct {
	assistantpb.UnimplementedAssistantServer
	ask func(*assistantpb.AssistantRequest, assistantpb.Assistant_AskAssistantStreamServer) error
}

func TestAssistantProgressUsesServerStages(t *testing.T) {
	for _, name := range []string{"tool", "thinking", "searching", "checking_calendar", "preparing_schedule", "verifying", "writing", "search_history", "raw args", ""} {
		part, err := decodePart(&assistantpb.AssistantRequest{}, &assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Progress{Progress: name}})
		switch name {
		case "search_history", "raw args", "":
			if err != p.Unavailable {
				t.Errorf("unexpected stage %q accepted", name)
			}
		default:
			if err != nil || part.kind != "progress" || part.value != name {
				t.Errorf("stage %q: %v, %v", name, part, err)
			}
		}
		_, err = decodePart(&assistantpb.GroupQuestion{}, &assistantpb.GroupUpdate{Body: &assistantpb.GroupUpdate_Progress{Progress: name}})
		if (err == nil) != (name == "searching" || name == "verifying") {
			t.Errorf("group stage %q: %v", name, err)
		}
	}
}

func (s streamProbe) AskAssistantStream(req *assistantpb.AssistantRequest, stream assistantpb.Assistant_AskAssistantStreamServer) error {
	return s.ask(req, stream)
}

func (s streamProbe) AskGroupStream(req *assistantpb.GroupQuestion, stream assistantpb.Assistant_AskGroupStreamServer) error {
	for _, stage := range []string{"searching", "verifying"} {
		if err := stream.Send(&assistantpb.GroupUpdate{Body: &assistantpb.GroupUpdate_Progress{Progress: stage}}); err != nil {
			return err
		}
	}
	return stream.Send(&assistantpb.GroupUpdate{Body: &assistantpb.GroupUpdate_FinalRecord{FinalRecord: &assistantpb.AIRecord{
		Kind: "question", MembershipEpoch: req.MembershipEpoch, ConversationId: req.ConversationId, Answer: "查证后答复",
	}}})
}

func streamGateway(t *testing.T, probe streamProbe) *Gateway {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.StreamInterceptor(p.StreamBoundary))
	assistantpb.RegisterAssistantServer(server, probe)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	g := testGateway(t, validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
		sessions := make([]*authpb.Session, len(tokens))
		for i, token := range tokens {
			sessions[i] = session(token)
		}
		return sessions, nil
	}}, events.Memory())
	for _, operation := range []string{"AskAssistantStream", "AskGroupStream"} {
		rt := g.routes[operation]
		if !rt.auth || !rt.stream {
			t.Fatalf("incorrect stream route %s", operation)
		}
		rt.conn = conn
		g.routes[operation] = rt
	}
	return g
}

func openTestSocket(t *testing.T, g *Gateway) *websocket.Conn {
	t.Helper()
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", http.Header{"Authorization": {"Bearer desktop"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var hello events.Hint
	if err := conn.ReadJSON(&hello); err != nil || hello.Kind != "sync.required" {
		t.Fatalf("handshake: %s, %v", hello.Kind, err)
	}
	return conn
}

func streamCommand(t *testing.T, ws *websocket.Conn, id, op, payload string) {
	t.Helper()
	if err := ws.WriteJSON(Command{Version: 1, ID: id, Operation: op, Payload: json.RawMessage(payload), Trace: "forged"}); err != nil {
		t.Fatal(err)
	}
}

func streamFrame(t *testing.T, ws *websocket.Conn) map[string]any {
	t.Helper()
	for {
		var frame map[string]any
		if err := ws.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		if frame["kind"] != nil {
			continue
		}
		_, event := frame["event"]
		_, code := frame["code"]
		_, seq := frame["seq"].(float64)
		if event == code || event != seq || frame["protocol_version"] != float64(1) || frame["trace_id"] == nil || frame["trace_id"] == "forged" {
			t.Fatalf("bad wire envelope %v", frame)
		}
		return frame
	}
}

func testDelta(text string) *assistantpb.AssistantUpdate {
	return &assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Delta{Delta: text}}
}

func testFinal(req *assistantpb.AssistantRequest) *assistantpb.AssistantUpdate {
	return &assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_FinalTurn{FinalTurn: &assistantpb.AssistantTurn{
		ThreadId: req.ThreadId, OperationId: req.OperationId, Answer: "完整答复", CreatedAt: 9007199254740993,
		Action: &assistantpb.AssistantAction{Kind: "create_schedule"},
	}}}
}

const testQuestion = `{"operation_id":"op","thread_id":"a","text":"早上好"}`
const testCancel = `{"target_request_id":"r","operation_id":"op"}`

func TestStreamBoundaries(t *testing.T) {
	g := streamGateway(t, streamProbe{ask: func(req *assistantpb.AssistantRequest, stream assistantpb.Assistant_AskAssistantStreamServer) error {
		ctx := stream.Context()
		who := p.Who(ctx)
		if who.UID != "user" || who.Device != "desktop" || who.Session != "s-desktop" || who.Trace == "" || who.Trace == "forged" {
			t.Error("missing trusted stream identity")
		}
		if end, ok := ctx.Deadline(); !ok || time.Until(end) < 40*time.Second {
			t.Error("incorrect model budget")
		}
		for _, msg := range []*assistantpb.AssistantUpdate{
			testDelta(" 预览\n"),
			{Body: &assistantpb.AssistantUpdate_Reset_{Reset_: true}},
			{Body: &assistantpb.AssistantUpdate_Progress{Progress: "tool"}},
			testDelta("新答复"),
			testFinal(req),
		} {
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
		return nil
	}})
	for _, op := range []string{"AskAssistantStream", "AskGroupStream", "CancelAIStream", "ListMemories", "SaveMemory", "GetTurnMemories", "DeleteMemory"} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/api/command", strings.NewReader(`{"request_id":"r","operation":"`+op+`","payload":`+testQuestion+`}`))
		r.Header.Set("Authorization", "Bearer desktop")
		g.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), `"code":"INVALID_ARGUMENT"`) {
			t.Fatalf("unexpected HTTP route for %s: %d %s", op, w.Code, w.Body)
		}
	}
	ws := openTestSocket(t, g)
	streamCommand(t, ws, "r", "AskAssistantStream", testQuestion)
	var trace any
	for i, kind := range []string{"delta", "reset", "progress", "delta"} {
		frame := streamFrame(t, ws)
		if i == 0 {
			trace = frame["trace_id"]
		}
		if frame["event"] != kind || frame["seq"] != float64(i+1) || frame["trace_id"] != trace || frame["request_id"] != "r" || frame["operation"] != "AskAssistantStream" {
			t.Fatalf("wrong preview %v", frame)
		}
		payload := frame["payload"].(map[string]any)
		if i == 0 && payload["text"] != " 预览\n" || i == 1 && len(payload) != 0 || i == 2 && payload["stage"] != "tool" || i == 3 && payload["text"] != "新答复" {
			t.Fatalf("wrong preview body %v", payload)
		}
	}
	final := streamFrame(t, ws)
	payload := final["payload"].(map[string]any)
	if final["code"] != "OK" || final["trace_id"] != trace || payload["created_at"] != "9007199254740993" || payload["answer"] != "完整答复" {
		t.Fatalf("wrong final %v", final)
	}
	if _, exists := payload["action"].(map[string]any)["memory"]; exists {
		t.Fatal("memory key leaked in stream")
	}
	streamCommand(t, ws, "g", "AskGroupStream", `{"operation_id":"g","conversation_id":"group","membership_epoch":"42"}`)
	for i, stage := range []string{"searching", "verifying"} {
		frame := streamFrame(t, ws)
		if frame["request_id"] != "g" || frame["seq"] != float64(i+1) || frame["event"] != "progress" || frame["payload"].(map[string]any)["stage"] != stage {
			t.Fatalf("group preview contains more than progress %v", frame)
		}
	}
	if frame := streamFrame(t, ws); frame["code"] != "OK" || frame["payload"].(map[string]any)["membership_epoch"] != "42" {
		t.Fatalf("group final %v", frame)
	}
}

func TestStreamNeedsOneFinalAndCleanEOF(t *testing.T) {
	g := streamGateway(t, streamProbe{ask: func(req *assistantpb.AssistantRequest, stream assistantpb.Assistant_AskAssistantStreamServer) error {
		final := testFinal(req)
		switch req.OperationId {
		case "missing":
			return nil
		case "duplicate":
			if err := stream.Send(final); err != nil {
				return err
			}
			return stream.Send(final)
		case "late":
			if err := stream.Send(final); err != nil {
				return err
			}
			return stream.Send(testDelta("late"))
		case "failure":
			if err := stream.Send(final); err != nil {
				return err
			}
			return errors.New("private")
		case "mismatch":
			final.GetFinalTurn().ThreadId = "another"
			return stream.Send(final)
		case "stage":
			return stream.Send(&assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_Progress{Progress: "private"}})
		case "header":
			if err := stream.SetHeader(metadata.Pairs("x-qingbook-ai-version", "-1")); err != nil {
				return err
			}
			return stream.Send(final)
		case "denied":
			return p.Forbidden
		case "replay":
			return stream.Send(final)
		}
		t.Error("invalid payload reached model")
		return nil
	}})
	ws := openTestSocket(t, g)
	for _, op := range []string{"missing", "duplicate", "late", "failure", "mismatch", "stage", "header", "denied", "replay", ""} {
		streamCommand(t, ws, "r", "AskAssistantStream", `{"operation_id":"`+op+`","thread_id":"thread"}`)
		frame := streamFrame(t, ws)
		want := "UNAVAILABLE"
		switch op {
		case "replay":
			want = "OK"
		case "denied":
			want = "FORBIDDEN"
		case "":
			want = "INVALID_ARGUMENT"
		}
		if frame["request_id"] != "r" || frame["code"] != want || want != "OK" && frame["payload"] != nil {
			t.Fatalf("%s: delivered invalid final or preview %v", op, frame)
		}
	}
}

func TestStreamCancelScopeAndDisconnect(t *testing.T) {
	stopped := make(chan string, 3)
	g := streamGateway(t, streamProbe{ask: func(req *assistantpb.AssistantRequest, stream assistantpb.Assistant_AskAssistantStreamServer) error {
		if err := stream.Send(testDelta("preview")); err != nil {
			return err
		}
		<-stream.Context().Done()
		stopped <- req.OperationId
		return stream.Context().Err()
	}})
	ws := openTestSocket(t, g)
	for _, id := range []string{"r", "second", "third"} {
		streamCommand(t, ws, id, "AskAssistantStream", testQuestion)
		if frame := streamFrame(t, ws); frame["request_id"] != id || frame["event"] != "delta" || frame["seq"] != float64(1) {
			t.Fatalf("wrong initial preview %v", frame)
		}
	}
	streamCommand(t, ws, "fourth", "AskAssistant", testQuestion)
	if frame := streamFrame(t, ws); frame["code"] != "AI_BUSY" {
		t.Fatalf("unary model request bypassed slots %v", frame)
	}
	streamCommand(t, ws, "r", "GetPersonalAI", "{}")
	if frame := streamFrame(t, ws); frame["code"] != "INVALID_ARGUMENT" || frame["request_id"] != nil {
		t.Fatalf("duplicate id confused the active stream %v", frame)
	}
	streamCommand(t, ws, "ordinary", "GetPersonalAI", "{}")
	if frame := streamFrame(t, ws); frame["code"] != "RATE_LIMITED" {
		t.Fatalf("ordinary request did not reach its RPC %v", frame)
	}
	other := openTestSocket(t, g)
	for _, tc := range []struct {
		ws   *websocket.Conn
		body string
	}{{other, testCancel}, {ws, `{"target_request_id":"r","operation_id":"wrong"}`}} {
		streamCommand(t, tc.ws, "cancel", "CancelAIStream", tc.body)
		if frame := streamFrame(t, tc.ws); frame["code"] != "OK" || frame["payload"].(map[string]any)["accepted"] != false {
			t.Fatalf("wrong cancellation scope %v", frame)
		}
	}
	streamCommand(t, ws, "cancel", "CancelAIStream", testCancel)
	ack, terminal := streamFrame(t, ws), streamFrame(t, ws)
	if ack["request_id"] != "cancel" || ack["code"] != "OK" || ack["payload"].(map[string]any)["accepted"] != true ||
		terminal["request_id"] != "r" || terminal["code"] != "CANCELED" {
		t.Fatalf("bad cancellation %v %v", ack, terminal)
	}
	streamCommand(t, ws, "again", "CancelAIStream", testCancel)
	if frame := streamFrame(t, ws); frame["payload"].(map[string]any)["accepted"] != false {
		t.Fatalf("repeated stop %v", frame)
	}
	_ = ws.Close()
	for range 3 {
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Fatal("stop or disconnect failed to cancel upstream")
		}
	}
}

func TestStreamRevocationDuringPush(t *testing.T) {
	blocked, release := make(chan struct{}), make(chan struct{})
	g := streamGateway(t, streamProbe{ask: func(_ *assistantpb.AssistantRequest, stream assistantpb.Assistant_AskAssistantStreamServer) error {
		if err := stream.SetHeader(metadata.Pairs("x-qingbook-ai-version", "2")); err != nil {
			return err
		}
		if err := stream.Send(testDelta("must not arrive")); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}})
	g.pushAuth = newValidator(validationProbe{lookup: func(ctx context.Context, tokens []string) ([]*authpb.Session, error) {
		select {
		case <-blocked:
		default:
			close(blocked)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []*authpb.Session{session(tokens[0])}, nil
	}})
	ws := openTestSocket(t, g)
	streamCommand(t, ws, "r", "AskAssistantStream", testQuestion)
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("preview skipped session validation")
	}
	for _, version := range []int64{3, 1} {
		if err := g.hub.bus.Publish("user", events.Hint{Kind: "assistant.authorization", Revision: version}); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	for _, id := range []string{"r", "late"} {
		if id == "late" {
			streamCommand(t, ws, id, "AskAssistantStream", testQuestion)
		}
		if frame := streamFrame(t, ws); frame["code"] != "AI_CONTEXT_STALE" || frame["request_id"] != id {
			t.Fatalf("stale preview reached socket %v", frame)
		}
	}
}

func TestStreamMergeAndBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &client{replies: make(chan Response, 8)}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &aiStream{ctx: ctx, cancel: cancel}
		updates := make(chan streamPart)
		done := make(chan error, 1)
		go func() {
			_, err := c.forward(ctx, s, Response{}, updates, 0)
			done <- err
		}()
		start := time.Now()
		expect := func(seq int, text string, elapsed time.Duration) {
			t.Helper()
			event := (<-c.replies).preview
			if event.Seq != seq || event.Payload["text"] != text || time.Since(start) != elapsed {
				t.Fatalf("incorrect merge: %v after %v", event, time.Since(start))
			}
			close(event.written)
		}
		updates <- streamPart{kind: "delta", value: "first"}
		expect(1, "first", 0)
		updates <- streamPart{kind: "delta", value: "换行"}
		updates <- streamPart{kind: "delta", value: "\n "}
		expect(2, "换行\n ", 50*time.Millisecond)
		updates <- streamPart{kind: "delta", value: "private"}
		updates <- streamPart{kind: "reset"}
		expect(3, "", 50*time.Millisecond)
		updates <- streamPart{kind: "delta", value: "new"}
		synctest.Wait()
		if len(c.replies) != 1 {
			t.Fatal("first replacement preview delayed")
		}
		err := <-done
		event := (<-c.replies).preview
		if !errors.Is(err, context.Canceled) || time.Since(start) != 2050*time.Millisecond || event.ctx.Err() == nil || t.Context().Err() != nil {
			t.Fatalf("blocked preview was not invalidated in isolation: %v", err)
		}
	})
}

func TestPublicAssistantAction(t *testing.T) {
	var legacy, current assistantpb.AssistantTurn
	if err := protojson.Unmarshal([]byte(`{"action":{"kind":"save_memory","memory":"private","result_id":"legacy-id"},"tools":["prepare_memory","save_memory"]}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if err := protojson.Unmarshal([]byte(`{"action":{"kind":"create_schedule","version":"9007199254740993","memory":"private"}}`), &current); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []proto.Message{
		&legacy, &current, &assistantpb.AssistantHistory{Turns: []*assistantpb.AssistantTurn{&legacy, &current}},
		&assistantpb.ActionResult{Action: legacy.Action}, &assistantpb.ActionResult{Action: current.Action},
	} {
		wire, err := marshalPublic(msg)
		if err != nil || strings.Contains(string(wire), "memory") || strings.Contains(string(wire), "private") || strings.Contains(string(wire), "legacy-id") {
			t.Fatalf("legacy action data exposed: %s, %v", wire, err)
		}
		if strings.Contains(string(wire), "create_schedule") && !strings.Contains(string(wire), `"version":"9007199254740993"`) {
			t.Fatal("lost int64 wire format")
		}
	}
}

func TestStreamRegistrationAndVersionScope(t *testing.T) {
	g := testGateway(t, nil, events.Memory())
	c := &client{hints: newHintQueue()}
	claim := func(id, method, body string) *aiStream {
		t.Helper()
		cmd := parsedCommand{Command: Command{ID: id, Operation: method, Payload: json.RawMessage(body)}}
		if !c.reserve(t.Context(), &cmd, g.routes[method]) || cmd.stream == nil {
			t.Fatal("stream not registered before model work")
		}
		t.Cleanup(func() { cmd.stream.cancel(nil) })
		return cmd.stream
	}
	stop := func(want string) {
		t.Helper()
		got, err := c.stopStream(json.RawMessage(testCancel), nil)
		if err != nil || string(got) != want {
			t.Fatalf("stop %s, %v", got, err)
		}
	}
	original := claim("r", "AskAssistantStream", testQuestion)
	stop(`{"accepted":true}`)
	stop(`{"accepted":false}`)
	if !errors.Is(original.ctx.Err(), context.Canceled) {
		t.Fatal("immediate stop missed the pending stream")
	}
	c.release("r")
	current := claim("r", "AskAssistantStream", `{"operation_id":"other","thread_id":"b"}`)
	stop(`{"accepted":false}`)
	old := claim("old", "AskAssistantStream", testQuestion)
	group := claim("group", "AskGroupStream", `{"operation_id":"group","conversation_id":"cid","membership_epoch":"7"}`)
	if c.bindVersion(old, 3) != nil || c.bindVersion(current, 4) != nil {
		t.Fatal("valid grant rejected")
	}
	hint := func(kind string, version int64) {
		c.enqueue(events.Hint{Kind: kind, Revision: version})
		c.hints.take(<-c.hints.ready)
	}
	hint("assistant.changed", 100)
	hint("assistant.authorization", 2)
	if old.ctx.Err() != nil || current.ctx.Err() != nil {
		t.Fatal("unrelated change or delayed notification canceled valid work")
	}
	hint("assistant.authorization", 4)
	if p.Code(context.Cause(old.ctx)) != "AI_CONTEXT_STALE" || current.ctx.Err() != nil || group.ctx.Err() != nil {
		t.Fatal("authorization change reached a different scope")
	}
}

func TestStreamGroupAuthorizationBeforeAndAfterMetadata(t *testing.T) {
	g := testGateway(t, nil, events.Memory())
	c := &client{hints: newHintQueue()}
	claim := func(id, cid string) *aiStream {
		t.Helper()
		cmd := parsedCommand{Command: Command{ID: id, Operation: "AskGroupStream", Payload: json.RawMessage(`{"operation_id":"` + id + `","conversation_id":"` + cid + `","membership_epoch":"7"}`)}}
		if !c.reserve(t.Context(), &cmd, g.routes[cmd.Operation]) || cmd.stream == nil {
			t.Fatal("missing group reservation")
		}
		t.Cleanup(func() { cmd.stream.cancel(nil) })
		return cmd.stream
	}
	hint := func(cid string, revision int64) {
		c.enqueue(events.Hint{Kind: "group_ai.changed", CID: cid, Revision: revision})
		c.hints.take(<-c.hints.ready)
	}
	active, pending, fresh := claim("a", "g-one"), claim("b", "g-one"), claim("c", "g-one")
	other := claim("d", "g-two")
	if c.bindVersion(active, 3) != nil || c.bindVersion(other, 1) != nil {
		t.Fatal("initial group versions rejected")
	}
	c.authorizationChanged("", 100)
	hint("g-one", 3)
	hint("g-two", 0) // Older publishers can send an unversioned refresh.
	if active.ctx.Err() != nil || other.ctx.Err() != nil {
		t.Fatal("personal or late group update interrupted valid work")
	}
	hint("g-one", 5)
	hint("g-one", 2)
	if p.Code(context.Cause(active.ctx)) != "AI_CONTEXT_STALE" || other.ctx.Err() != nil {
		t.Fatal("group notification did not target the right in-flight work")
	}
	if p.Code(c.bindVersion(pending, 4)) != "AI_CONTEXT_STALE" || c.bindVersion(fresh, 5) != nil {
		t.Fatal("earlier notification was lost or a new grant was interrupted")
	}
	hint("g-two", 2)
	if p.Code(context.Cause(other.ctx)) != "AI_CONTEXT_STALE" || fresh.ctx.Err() != nil || c.authorization != 100 {
		t.Fatal("group revisions were mixed")
	}
}
