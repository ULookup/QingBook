// Package tests exercises the public protocol through a real HTTP server and
// loopback gRPC. Set QS_TEST_HTTP to reuse the tests against an isolated stack.
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"qingbook/internal/app"
	"qingbook/internal/gateway"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/vector"
)

type (
	obj     = map[string]any
	fixture struct {
		t   *testing.T
		app *app.Runtime
		url string
	}
)

type device struct {
	*fixture
	uid, account, token, refresh, sid string
}
type answer struct {
	code, trace string
	data        obj
	err         error
}

func start(t *testing.T, auto bool, configure ...func(*app.Config)) *fixture {
	t.Helper()
	if url := os.Getenv("QS_TEST_HTTP"); url != "" {
		if len(configure) != 0 {
			t.Skip("[requires:local] requires local worker controls")
		}
		return &fixture{t: t, url: url}
	}
	// A developer's ES endpoint must never receive integration-test data.
	// Real-engine fixtures opt in below with a private index prefix.
	t.Setenv("QS_SEARCH_ENABLED", "false")
	c, err := app.ReadConfig("local")
	if err != nil {
		t.Fatal(err)
	}
	c.DataDir = t.TempDir()
	c.HTTPAddr = "127.0.0.1:0"
	c.AdminAddr = "127.0.0.1:0"
	c.DSN = ""
	c.NATS = ""
	c.Kafka = ""
	c.S3Endpoint = ""
	c.AuthRedis = "redis://" + miniredis.RunT(t).Addr()
	c.Redis = ""
	c.CacheKey = ""
	c.Origin = ""
	c.ConfigMasterKey, c.ConfigAdminToken, c.ConfigReadToken, c.ModerationToken = "", "", "", ""
	c.AllowModelLoopback = false
	c.Memory = vector.Config{}
	c.BcryptCost = 4
	c.RegisterLimit = 200
	c.ManualWorkers = !auto
	c.Timeout = 10 * time.Second
	c.AutoMigrate = true
	for _, fn := range configure {
		fn(&c)
	}
	a, err := app.Start(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t, a, a.PublicURL}
	t.Cleanup(func() {
		if f.app != nil {
			f.app.Close()
		}
	})
	return f
}

var client = &http.Client{Timeout: 15 * time.Second}

func (d device) request(op string, data obj) answer {
	if data == nil {
		data = obj{}
	}
	requestID := p.ID("req")
	b, err := json.Marshal(obj{"protocol_version": 1, "request_id": requestID, "operation": op, "payload": data})
	if err != nil {
		return answer{err: err}
	}
	req, err := http.NewRequest("POST", d.url+"/api/command", bytes.NewReader(b))
	if err != nil {
		return answer{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if d.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return answer{err: err}
	}
	defer resp.Body.Close()
	var reply gateway.Response
	if err = json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return answer{err: fmt.Errorf("%d: %w", resp.StatusCode, err)}
	}
	if reply.ID != requestID || reply.Trace == "" || (reply.Code == "OK") != (resp.StatusCode == 200) {
		return answer{err: fmt.Errorf("bad envelope %s/%d", reply.Code, resp.StatusCode)}
	}
	var payload obj
	if len(reply.Payload) > 0 {
		err = json.Unmarshal(reply.Payload, &payload)
	}
	return answer{code: reply.Code, trace: reply.Trace, data: payload, err: err}
}

func (d device) expect(want, op string, args obj) obj {
	d.t.Helper()
	a := d.request(op, args)
	if a.err != nil || a.code != want {
		d.t.Fatalf("%s: want %s, got %s, error %v", op, want, a.code, a.err)
	}
	return a.data
}
func (d device) do(op string, args obj) obj { d.t.Helper(); return d.expect("OK", op, args) }
func (f *fixture) register() device {
	f.t.Helper()
	return f.login("Register", "acct_"+p.Random(6), "phone")
}

func (f *fixture) login(op, name, id string) device {
	f.t.Helper()
	d := device{fixture: f, account: name}
	result := d.do(op, obj{"account": name, "password": "Test-Password-4", "device_id": id, "device_name": "测试设备"})
	d.uid = result["user_id"].(string)
	d.token = result["access_token"].(string)
	d.refresh = result["refresh_token"].(string)
	d.sid = result["session_id"].(string)
	return d
}
func (d device) desktop() device { return d.login("Login", d.account, "desktop") }

// Keep the same account and token, alternating public entrypoints when a
// second gateway is available. Never mutate a shared fixture in a writer.
func (d device) viaGateway(index int) device {
	if other := os.Getenv("QS_TEST_HTTP2"); d.app == nil && other != "" && index%2 == 1 {
		f := *d.fixture
		f.url = other
		d.fixture = &f
	}
	return d
}

func check(t *testing.T, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func items(o obj, key string) []any {
	v, ok := o[key].([]any)
	if !ok {
		panic(fmt.Sprintf("expected list %q in response", key))
	}
	return v
}

func one(t *testing.T, o obj, key string) obj {
	t.Helper()
	v := items(o, key)
	check(t, len(v), 1)
	return v[0].(obj)
}

func (o device) overview(cid string) obj {
	o.t.Helper()
	for _, v := range items(o.do("SyncOverview", nil), "conversations") {
		if v.(obj)["grant"].(obj)["conversation_id"] == cid {
			return v.(obj)
		}
	}
	o.t.Fatal("missing conversation")
	return nil
}

func with(scope obj, args obj) obj {
	out := obj{}
	for k, v := range scope {
		out[k] = v
	}
	for k, v := range args {
		out[k] = v
	}
	return out
}
func operation(data obj) obj { return with(data, obj{"operation_id": p.ID("op")}) }
func (d device) connect(b device) obj {
	d.t.Helper()
	app := d.do("ApplyFriend", operation(obj{"user_id": b.uid}))
	v := b.do("DecideFriend", operation(obj{"user_id": d.uid, "id": app["application_id"], "decision": "accept"}))
	return obj{"conversation_id": v["conversation_id"]}
}

func (d device) send(scope obj, text string) obj {
	d.t.Helper()
	return d.do("SendMessage", with(scope, obj{"client_msg_id": p.ID("c"), "type": "text", "text": text}))
}

func (d device) viewed(scope obj, msg ...obj) obj {
	d.t.Helper()
	ids := []any{}
	for _, m := range msg {
		ids = append(ids, m["message_id"])
	}
	return d.do("ReportViewed", with(scope, obj{"message_ids": ids}))
}

func (d device) readers(scope, msg obj) obj {
	return d.do("GetReaders", with(scope, obj{"message_id": msg["message_id"]}))
}

func race(calls ...func() answer) []answer {
	out := make([]answer, len(calls))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, call := range calls {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; out[i] = call() }()
	}
	close(start)
	wg.Wait()
	return out
}

func requireOK(t *testing.T, r answer) obj {
	t.Helper()
	if r.err != nil || r.code != "OK" {
		t.Fatalf("unexpected result %s, %v", r.code, r.err)
	}
	return r.data
}

func TestSessionAndDispatch(t *testing.T) {
	f := start(t, false)
	a := f.register()
	b := a.desktop()
	other := f.register()
	check(t, b.uid, a.uid)
	check(t, len(items(a.do("ListSessions", nil), "sessions")), 2)
	a.expect("ACCOUNT_UNAVAILABLE", "Register", obj{"account": a.account, "password": "another-password", "device_id": "pc"})
	a.expect("INVALID_CREDENTIALS", "Login", obj{"account": a.account, "password": "another-password", "device_id": "pc"})
	a.expect("INVALID_ARGUMENT", "Append", obj{})
	a.expect("INVALID_ARGUMENT", "ValidateSession", nil)
	a.expect("INVALID_ARGUMENT", "ListSessions", obj{"user_id": other.uid})
	other.do("RevokeSession", obj{"session_id": a.sid})
	a.do("ListSessions", nil)
	refresh := b.do("RefreshSession", obj{"refresh_token": b.refresh})
	b.expect("UNAUTHENTICATED", "ListSessions", nil)
	b.expect("UNAUTHENTICATED", "RefreshSession", obj{"refresh_token": b.refresh})
	b.token = refresh["access_token"].(string)
	b.do("ListSessions", nil)
	a.do("RevokeSession", obj{"session_id": b.sid})
	b.expect("UNAUTHENTICATED", "GetProfile", nil)
	b.expect("UNAUTHENTICATED", "RefreshSession", obj{"refresh_token": refresh["refresh_token"]})
	a.do("Logout", nil)
	a.expect("UNAUTHENTICATED", "ListSessions", nil)
	if f.app != nil {
		for _, path := range []string{"/readyz", "/livez", "/metrics"} {
			resp, e := client.Get(f.app.AdminURL + path)
			if e != nil {
				t.Fatal(e)
			}
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			check(t, resp.StatusCode, 200)
			if strings.Contains(string(data), a.uid) || strings.Contains(string(data), a.token) {
				t.Fatal("leaked credentials or identity")
			}
			resp, e = client.Get(f.url + path)
			if e != nil {
				t.Fatal(e)
			}
			resp.Body.Close()
			check(t, resp.StatusCode, 404)
		}
	}
}

func TestConcurrentGreetingAndPrivacy(t *testing.T) {
	f := start(t, false)
	a := f.register()
	pc := a.desktop()
	b := f.register()
	a.do("UpdateProfile", obj{"nickname": "小叶", "fields": obj{"school": "学校", "zodiac": "天秤座", "birthday": "2000-09-27"}, "visibility": obj{"school": "friends", "zodiac": "public"}})
	check(t, len(a.do("GetProfile", obj{"preview_as": "public"})["fields"].(obj)), 1)
	results := race(
		func() answer {
			return a.request("SendGreeting", operation(obj{"user_id": b.uid, "text": "你好", "source": "group"}))
		},
		func() answer {
			return pc.request("SendGreeting", operation(obj{"user_id": b.uid, "text": "嗨", "source": "profile"}))
		},
	)
	first := requireOK(t, results[0])
	second := requireOK(t, results[1])
	check(t, first["greeting_id"], second["greeting_id"])
	pending := b.do("GetContact", obj{"user_id": a.uid})
	check(t, pending["greeting_status"], "pending")
	id := pending["greeting_id"]
	s := obj{"conversation_id": pending["conversation_id"]}
	msg := one(t, b.do("GetHistory", s), "messages")
	check(t, msg["type"], "greeting")
	a.expect("GREETING_PENDING", "SendMessage", with(s, obj{"client_msg_id": "blocked", "text": "second"}))
	a.expect("CONTACT_RESTRICTED", "ApplyFriend", operation(obj{"user_id": b.uid, "text": "additional text"}))
	a.expect("CONTACT_RESTRICTED", "Recall", operation(with(s, obj{"message_id": msg["message_id"]})))
	a.expect("GREETING_PENDING", "SetReaction", operation(with(s, obj{"message_id": msg["message_id"], "emoji": "👍"})))
	b.do("ReportGreeting", obj{"user_id": a.uid, "greeting_id": id, "reason": "测试举报"})
	res := b.do("DecideGreeting", operation(obj{"user_id": a.uid, "id": id, "decision": "accept"}))
	check(t, res["friends"], false)
	check(t, res["direct_allowed"], true)
	a.send(s, "现在能聊天")
	check(t, len(b.do("GetProfile", obj{"user_id": a.uid})["fields"].(obj)), 1)
	app := a.do("ApplyFriend", operation(obj{"user_id": b.uid, "text": "已开通私聊，申请好友"}))
	check(t, b.do("GetContact", obj{"user_id": a.uid})["verification"], "已开通私聊，申请好友")
	rejected := b.do("DecideFriend", operation(obj{"user_id": a.uid, "id": app["application_id"], "decision": "reject"}))
	check(t, rejected["verification"], "")
	a.send(s, "仍可发送")
	check(t, a.connect(b)["conversation_id"], s["conversation_id"])
	check(t, len(b.do("GetProfile", obj{"user_id": a.uid})["fields"].(obj)), 2)
	rel := b.do("GetContact", obj{"user_id": a.uid})
	blocked := b.do("ChangeContact", operation(obj{"user_id": a.uid, "action": "block", "expected_version": rel["version"]}))
	otherGroup := a.create()
	a.expect("CONTACT_RESTRICTED", "ChangeMember", otherGroup.change(a, "invite", b))
	a.expect("CONTACT_RESTRICTED", "SendMessage", with(s, obj{"client_msg_id": "blocked", "text": "test"}))
	b.do("ChangeContact", operation(obj{"user_id": a.uid, "action": "unblock", "expected_version": blocked["version"]}))
	a.expect("CONTACT_RESTRICTED", "SendMessage", with(s, obj{"client_msg_id": "blocked", "text": "test"}))
	b.expect("VERSION_CONFLICT", "DecideGreeting", operation(obj{"user_id": a.uid, "id": id, "decision": "accept"}))
	check(t, len(items(a.do("GetHistory", s), "messages")), 3)
}
