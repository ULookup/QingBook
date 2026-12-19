package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"qingbook/internal/app"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
)

func (d device) socket(url string) *websocket.Conn {
	d.t.Helper()
	h := http.Header{"Authorization": []string{"Bearer " + d.token}}
	c, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(url, "http")+"/ws", h)
	if e != nil {
		d.t.Fatal(e)
	}
	d.t.Cleanup(func() { c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(15 * time.Second))
	var ready events.Hint
	if e = c.ReadJSON(&ready); e != nil {
		d.t.Fatal(e)
	}
	check(d.t, ready.Kind, "sync.required")
	return c
}

func awaitHint(t *testing.T, c *websocket.Conn, kind string) events.Hint {
	t.Helper()
	for {
		_, data, e := c.ReadMessage()
		if e != nil {
			t.Fatal(e)
		}
		if bytes.Contains(data, []byte("不应推送正文")) || bytes.Contains(data, []byte("sender_id")) {
			t.Fatal("payload in online hint")
		}
		var h events.Hint
		if e = json.Unmarshal(data, &h); e != nil {
			t.Fatal(e)
		}
		if h.Kind == kind {
			return h
		}
	}
}

func TestTwoGatewaysAndRevocation(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register()
	pc := b.desktop()
	s := a.connect(b)
	second := os.Getenv("QS_TEST_HTTP2")
	if f.app != nil {
		g, e := f.app.NewGateway()
		if e != nil {
			t.Fatal(e)
		}
		srv := httptest.NewServer(g.Handler())
		t.Cleanup(srv.Close)
		second = srv.URL
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			g.Drain(ctx)
		})
	}
	if second == "" {
		t.Fatal("missing second gateway URL")
	}
	phone := b.socket(f.url)
	desktop := pc.socket(second)
	same := pc.socket(f.url)
	msg := a.send(s, "不应推送正文")
	for _, ws := range []*websocket.Conn{phone, desktop, same} {
		h := awaitHint(t, ws, "conversation.changed")
		check(t, h.CID, s["conversation_id"])
		check(t, h.Seq, msg["seq"])
	}
	if e := phone.WriteJSON(obj{"request_id": "ws-1", "operation": "PullTimeline", "payload": s}); e != nil {
		t.Fatal(e)
	}
	for {
		var reply obj
		if e := phone.ReadJSON(&reply); e != nil {
			t.Fatal(e)
		}
		if reply["request_id"] == "ws-1" {
			check(t, reply["code"], "OK")
			check(t, one(t, reply["payload"].(obj), "messages")["text"], "不应推送正文")
			break
		}
	}
	b.do("RevokeSession", obj{"session_id": pc.sid})
	a.send(s, "second")
	for _, ws := range []*websocket.Conn{desktop, same} {
		for {
			var h events.Hint
			e := ws.ReadJSON(&h)
			if e != nil {
				if !websocket.IsCloseError(e, 1008, 1006, 1000) {
					t.Fatal(e)
				}
				break
			}
			if h.Kind == "conversation.changed" && h.Seq == 2 {
				t.Fatal("revoked connection still notified")
			}
		}
	}
	check(t, awaitHint(t, phone, "conversation.changed").Seq, 2)
	if f.app != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		f.app.Gateway.Drain(ctx)
		awaitHint(t, phone, "reconnect")
		if e := b.request("GetHistory", s).err; e == nil {
			t.Fatal("gateway accepted traffic after drain")
		}
		b.url = second
		check(t, len(items(b.do("GetHistory", s), "messages")), 2)
	}
}

func TestOutboxFailureAndDedup(t *testing.T) {
	f := start(t, false, func(c *app.Config) {})
	a, b := f.register(), f.register()
	s := a.connect(b)
	cid := s["conversation_id"].(string)
	a.send(s, "不应推送正文")
	var captured []p.Event
	r := &events.Relay{DB: f.app.DB["message-store"], Deliver: func(ctx context.Context, b []p.Event) error {
		captured = b
		return errors.New("simulated broker outage")
	}}
	ctx := context.Background()
	if _, err := r.Pump(ctx); err == nil {
		t.Fatal("expected publish failure")
	}
	check(t, len(captured), 1)
	check(t, captured[0].CID, cid)
	bytes, _ := json.Marshal(captured)
	if strings.Contains(string(bytes), "不应推送正文") {
		t.Fatal("event contains body")
	}
	check(t, one(t, b.do("GetHistory", s), "messages")["text"], "不应推送正文")
	check(t, b.overview(cid)["unread"], 1)
	e := r.DB.Model(&p.Outbox{}).Where(p.Fields{"published_at": 0}).Update("lease_until", 0).Error
	if e != nil {
		t.Fatal(e)
	}
	r.Deliver = func(ctx context.Context, batch []p.Event) error {
		check(t, batch[0].ID, captured[0].ID)
		return f.app.Project(ctx, batch)
	}
	if n, err := r.Pump(ctx); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := r.Pump(ctx); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	twice := &events.Relay{DB: f.app.DB["friend"], Deliver: func(ctx context.Context, batch []p.Event) error {
		if err := f.app.Project(ctx, batch); err != nil {
			return err
		}
		return f.app.Project(ctx, batch)
	}}
	if n, err := twice.Pump(ctx); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	check(t, len(items(b.do("PullChanges", nil), "changes")), 2)
}

func TestBrowserAuthFrameAndSessionBinding(t *testing.T) {
	f := start(t, true)
	a := f.register()
	url := "ws" + strings.TrimPrefix(f.url, "http") + "/ws"
	_, denied, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {"https://other.invalid"}})
	if err == nil || denied == nil || denied.StatusCode != http.StatusForbidden {
		t.Fatal("cross-origin upgrade accepted")
	}
	denied.Body.Close()
	ws, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {f.url}})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	if err = ws.WriteJSON(obj{"access_token": a.token}); err != nil {
		t.Fatal(err)
	}
	awaitHint(t, ws, "sync.required")
	for _, tc := range []struct{ op, code string }{
		{"Login", "FORBIDDEN"},
		{"ValidateSession", "INVALID_ARGUMENT"},
		{"ListSessions", "OK"},
	} {
		if err = ws.WriteJSON(obj{"protocol_version": 1, "request_id": "ws-" + tc.op, "operation": tc.op}); err != nil {
			t.Fatal(err)
		}
		for {
			var reply obj
			if err = ws.ReadJSON(&reply); err != nil {
				t.Fatal(err)
			}
			if reply["code"] != nil {
				check(t, reply["request_id"], "ws-"+tc.op)
			}
			if reply["request_id"] == "ws-"+tc.op {
				check(t, reply["code"], tc.code)
				if tc.op == "ListSessions" {
					check(t, one(t, reply["payload"].(obj), "sessions")["user_id"], a.uid)
				}
				break
			}
		}
	}
}

func TestHTTPCommandEnvelope(t *testing.T) {
	f := start(t, false)
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"request_id":"r","protocol_version":2,"operation":"ListSessions"}`, 400},
		{`{"request_id":"r","operation":"ListSessions","user_id":"forged"}`, 400},
		{`{"request_id":"r","operation":"Register"}{}`, 400},
		{`{"request_id":"r","operation":"ListSessions"}`, 401},
		{strings.Repeat("x", 1536*1024+1), 413},
	} {
		req, err := http.NewRequest("POST", f.url+"/api/command", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("qs-user", "forged")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		check(t, resp.StatusCode, tc.status)
		check(t, resp.Header.Get("Cache-Control"), "no-store")
	}
}

func TestSocketSelfRevocationAcknowledged(t *testing.T) {
	f := start(t, true)
	for _, op := range []string{"Logout", "RevokeSession"} {
		d := f.register()
		conn := d.socket(d.url)
		payload := obj{}
		if op == "RevokeSession" {
			payload["session_id"] = d.sid
		}
		if err := conn.WriteJSON(obj{"request_id": "end-1", "operation": op, "payload": payload}); err != nil {
			t.Fatal(err)
		}
		var reply obj
		if err := conn.ReadJSON(&reply); err != nil {
			t.Fatalf("%s ack: %v", op, err)
		}
		check(t, reply["request_id"], "end-1")
		check(t, reply["code"], "OK")
		if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
			t.Fatal("expected clean close after logout", err)
		}
		d.expect("UNAUTHENTICATED", "ListSessions", nil)
	}
}
