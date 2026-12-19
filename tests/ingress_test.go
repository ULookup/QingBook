package tests

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
)

// Set QS_EDGE_ADDR, QS_EDGE_HOST and QS_EDGE_CA to exercise a port-forwarded
// Istio ingress. The certificate is checked against the real virtual host.
func TestTLSIngress(t *testing.T) {
	addr, host, ca := os.Getenv("QS_EDGE_ADDR"), os.Getenv("QS_EDGE_HOST"), os.Getenv("QS_EDGE_CA")
	if addr == "" {
		t.Skip("[requires:ingress] no TLS ingress configured")
	}
	cert, err := os.ReadFile(ca)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		t.Fatal("failed to load test CA")
	}
	config := &tls.Config{ServerName: host, RootCAs: roots, MinVersion: tls.VersionTLS12}
	tr := &http.Transport{TLSClientConfig: config}
	defer tr.CloseIdleConnections()
	cli := http.Client{Timeout: 10 * time.Second, Transport: tr}
	request := func(method, path string, cmd obj) *http.Response {
		var body io.Reader
		if cmd != nil {
			b, _ := json.Marshal(cmd)
			body = bytes.NewReader(b)
		}
		req, e := http.NewRequest(method, "https://"+addr+path, body)
		if e != nil {
			t.Fatal(e)
		}
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		resp, e := cli.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		return resp
	}
	denied := request("GET", "/metrics", nil)
	_, _ = io.Copy(io.Discard, denied.Body)
	denied.Body.Close()
	if denied.StatusCode != http.StatusNotFound && denied.StatusCode != http.StatusForbidden {
		t.Fatalf("unexpected response for management route: HTTP %d", denied.StatusCode)
	}
	resp := request("POST", "/api/command", obj{"request_id": "edge", "operation": "Register", "payload": obj{"account": "qa_" + p.Random(7), "password": p.Random(12), "device_id": "test"}})
	defer resp.Body.Close()
	var res obj
	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		t.Fatalf("registration HTTP %d: %v", resp.StatusCode, err)
	}
	check(t, res["code"], "OK")
	token := res["payload"].(obj)["access_token"].(string)
	dial := websocket.Dialer{TLSClientConfig: config, HandshakeTimeout: 8 * time.Second}
	c, _, err := dial.Dial("wss://"+addr+"/ws", http.Header{"Host": {host}, "Authorization": {"Bearer " + token}, "Origin": {"https://" + host}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var h events.Hint
	if err = c.ReadJSON(&h); err != nil {
		t.Fatal(err)
	}
	check(t, h.Kind, "sync.required")
	if err = c.WriteJSON(obj{"request_id": "edge-2", "operation": "ListSessions"}); err != nil {
		t.Fatal(err)
	}
	for {
		var out obj
		if err = c.ReadJSON(&out); err != nil {
			t.Fatal(err)
		}
		if out["request_id"] == "edge-2" {
			check(t, out["code"], "OK")
			check(t, one(t, out["payload"].(obj), "sessions")["device_id"], "test")
			break
		}
	}
}
