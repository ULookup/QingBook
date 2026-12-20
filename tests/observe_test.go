//go:build observe

package tests

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func grafanaGet(t *testing.T, path string) *http.Response {
	t.Helper()
	req, err := http.NewRequest("GET", "http://127.0.0.1:13000/api/"+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	password := os.Getenv("QS_GRAFANA_PASSWORD")
	if password == "" {
		password = "local-observe-only"
	}
	req.SetBasicAuth("admin", password)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func traceSpans(t *testing.T, id string, forbidden ...string) map[string]bool {
	t.Helper()
	resp := grafanaGet(t, "datasources/proxy/uid/qingbook-tempo/api/traces/"+id)
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil // The collector may not have exported this batch yet.
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Tempo proxy returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range forbidden {
		if bytes.Contains(data, []byte(value)) {
			t.Fatal("trace contains private request data")
		}
	}
	var trace struct {
		Batches []struct {
			ScopeSpans []struct {
				Spans []struct{ Name string }
			}
		}
	}
	if err = json.Unmarshal(data, &trace); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, batch := range trace.Batches {
		for _, scope := range batch.ScopeSpans {
			for _, span := range scope.Spans {
				seen[span.Name] = true
			}
		}
	}
	return seen
}

func TestObserveTrace(t *testing.T) {
	if os.Getenv("QS_TEST_HTTP") != "http://127.0.0.1:18080" || os.Getenv("QS_TEST_HTTP2") != "http://127.0.0.1:18081" {
		t.Fatal("use make trace with the local observability stack")
	}
	f := start(t, true)
	sender, reader := f.register(), f.register()
	scope := sender.connect(reader)
	socket := reader.socket(os.Getenv("QS_TEST_HTTP2"))
	body := p.ID("private")
	answer := sender.request("SendMessage", with(scope, obj{"text": body, "client_msg_id": p.ID("c")}))
	commit := requireOK(t, answer)
	hint := awaitHint(t, socket, "conversation.changed")
	check(t, hint.Seq, commit["seq"])
	check(t, hint.Trace, answer.trace)
	check(t, hint.Parent, "")
	required := []string{
		"gateway.SendMessage",
		strings.TrimPrefix(messagepb.Message_SendMessage_FullMethodName, "/"),
		strings.TrimPrefix(messagestorepb.MessageStore_Append_FullMethodName, "/"),
		"outbox.publish", "qs-push.consume", "gateway.hint",
		"qs-conversation-projector.consume", "conversation.project",
		"qs-space-projector.consume", "space.project", "qs-calendar-projector.consume", "calendar.project",
	}
	requireTrace(t, answer.trace, required, sender.uid, reader.uid, body, sender.token, reader.token)
}

func TestObserveAsync(t *testing.T) {
	f := asyncStack(t)
	sender, reader := f.register(), f.register()
	scope := sender.connect(reader)
	socket := reader.socket(os.Getenv("QS_TEST_HTTP2"))
	body, key := p.ID("private"), p.ID("client")
	args := with(scope, obj{"text": body, "client_msg_id": key})
	response := sender.request("EnqueueMessage", args)
	lookup := ticket(t, args, requireOK(t, response))
	commit := finalResult(t, sender, lookup)
	check(t, commit["status"], "COMMITTED")
	hint := awaitHint(t, socket, "conversation.changed")
	check(t, hint.Seq, commit["seq"])
	check(t, hint.Trace, response.trace)
	required := []string{
		"gateway.EnqueueMessage",
		strings.TrimPrefix(messagepb.Message_EnqueueMessage_FullMethodName, "/"),
		"write_queue.publish", "message-writer.append", "outbox.publish",
		"qs-push.consume", "gateway.hint", "qs-conversation-projector.consume", "conversation.project",
	}
	requireTrace(t, response.trace, required, sender.uid, reader.uid, body, key,
		sender.token, reader.token, lookup["receipt_token"].(string))
	// The SQL writer re-checks accounts over gRPC even for a plain message.
	// The call must be observable independently of the trace sample rate.
	query := `sum(qs_rpc_client_requests_total{service="message-writer",destination="auth",operation="ExistingUsers",code="OK"}) > 0`
	until := time.Now().Add(30 * time.Second)
	for time.Now().Before(until) {
		result := grafanaJSON(t, "datasources/proxy/uid/qingbook-prom/api/v1/query?query="+url.QueryEscape(query))
		if len(items(result["data"].(obj), "result")) > 0 {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("missing message-writer authorization RPC metric")
}

func requireTrace(t *testing.T, trace string, required []string, forbidden ...string) {
	t.Helper()
	var missing []string
	until := time.Now().Add(45 * time.Second)
	for time.Now().Before(until) {
		seen := traceSpans(t, trace, forbidden...)
		missing = nil
		for _, name := range required {
			if !seen[name] {
				missing = append(missing, name)
			}
		}
		if len(missing) == 0 {
			t.Log("verified trace", trace)
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("missing spans for %s: %s. Start with QS_TRACE_SAMPLE=1 and observability enabled", trace, strings.Join(missing, ", "))
}

func TestObserveModulePrivacy(t *testing.T) {
	if os.Getenv("QS_TEST_HTTP") != "http://127.0.0.1:18080" {
		t.Fatal("use make trace with the local observability stack")
	}
	a := start(t, true).register()
	post, title, note, settingID := p.ID("post-text"), p.ID("title"), p.ID("note"), p.ID("private-setting")
	commands := []struct {
		fullMethod string
		args       obj
	}{
		{spacepb.Space_CreatePost_FullMethodName, operation(obj{"visibility": "private", "text": post})},
		{calendarpb.Calendar_CreateSchedule_FullMethodName, operation(obj{"appointment": appointment(p.Now()+60*minute, title), "preferences": obj{"note": note}})},
		{assistantpb.Assistant_SetPersonalAI_FullMethodName, obj{"operation_id": settingID, "enabled": true, "expected_version": 0}},
	}
	traces := map[string]string{}
	for _, c := range commands {
		result := a.request(path.Base(c.fullMethod), c.args)
		requireOK(t, result)
		traces[result.trace] = strings.TrimPrefix(c.fullMethod, "/")
	}
	until := time.Now().Add(45 * time.Second)
	for len(traces) > 0 && time.Now().Before(until) {
		for trace, method := range traces {
			spans := traceSpans(t, trace, a.uid, a.token, post, title, note, settingID)
			if spans[method] && spans["outbox.publish"] && spans["qs-push.consume"] {
				delete(traces, trace)
			}
		}
		if len(traces) > 0 {
			time.Sleep(time.Second)
		}
	}
	if len(traces) > 0 {
		t.Fatalf("missing module traces: %v", traces)
	}
}

func grafanaJSON(t *testing.T, path string) obj {
	t.Helper()
	resp := grafanaGet(t, path)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Grafana %s: HTTP %d", path, resp.StatusCode)
	}
	var result obj
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

// Execute provisioned PromQL through Grafana's actual datasource. A panel may
// be empty in Compose (e.g. kube-state-metrics) but a broken query must fail.
func TestObserveDashboard(t *testing.T) {
	const prometheus = "datasources/proxy/uid/qingbook-prom/api/v1/"
	loaded := grafanaJSON(t, "dashboards/uid/qingbook-im")
	panels := items(loaded["dashboard"].(obj), "panels")
	queries := 0
	for _, raw := range panels {
		for _, target := range items(raw.(obj), "targets") {
			expr := target.(obj)["expr"].(string)
			result := grafanaJSON(t, prometheus+"query?query="+url.QueryEscape(expr))
			check(t, result["status"], "success")
			queries++
		}
	}
	if len(panels) < 36 || queries < 53 {
		t.Fatalf("incomplete dashboard: %d panels, %d queries", len(panels), queries)
	}

	// Allow the first scrape and rule evaluation to complete on a new stack.
	until := time.Now().Add(45 * time.Second)
	for {
		services := map[string]bool{}
		targets, writers := 0, 0
		active := grafanaJSON(t, prometheus+"targets?state=active")["data"].(obj)
		for _, raw := range items(active, "activeTargets") {
			target := raw.(obj)
			labels := target["labels"].(obj)
			if labels["job"] == "qingbook" && target["health"] == "up" {
				service := labels["service"].(string)
				services[service] = true
				targets++
				if service == "message-writer" {
					writers++
				}
			}
		}
		healthy := 0
		rules := grafanaJSON(t, prometheus+"rules?type=alert")["data"].(obj)
		for _, raw := range items(rules, "groups") {
			group := raw.(obj)
			if group["name"] != "qingbook" {
				continue
			}
			for _, rule := range items(group, "rules") {
				if rule.(obj)["health"] == "ok" {
					healthy++
				}
			}
		}
		ok := len(services) >= 30 && healthy >= 25
		if os.Getenv("QS_TEST_ASYNC") == "1" {
			wantWriters, _ := strconv.Atoi(os.Getenv("QS_ASYNC_WRITERS"))
			wantTargets := 30 + max(1, wantWriters)
			if os.Getenv("QS_ASYNC_REPLICAS") == "1" {
				wantTargets += 4
			}
			ok = ok && writers >= max(1, wantWriters) && targets >= wantTargets
			for query, minSeries := range map[string]int{
				"max by(partition) (qs_write_partition_oldest_seconds)":  8,
				"max by(partition) (qs_write_partition_lag)":             8,
				"max by(partition) (qs_write_partition_stalled_seconds)": 8,
				"max by(shard) (qs_mysql_replica_gtid_pending)":          2,
				"max by(shard) (qs_mysql_replica_gtid_unreceived)":       2,
				"max by(group) (qs_kafka_committed_lag_valid == 1)":      4,
			} {
				result := grafanaJSON(t, prometheus+"query?query="+url.QueryEscape(query))
				ok = ok && len(items(result["data"].(obj), "result")) >= minSeries
			}
		}
		if ok {
			t.Logf("%d panels, %d queries, %d scraped targets including %d writers and %d evaluated alerts", len(panels), queries, targets, writers, healthy)
			return
		}
		if time.Now().After(until) {
			t.Fatalf("missing metrics or incomplete scrape: %d healthy targets, %d writers, %d healthy alert rules", targets, writers, healthy)
		}
		time.Sleep(time.Second)
	}
}
