package assistant

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

type unavailableSettings struct{}

func (unavailableSettings) ReadModelConfig(ctx context.Context, _ *configcenterpb.ModelAccess, _ ...grpc.CallOption) (*configcenterpb.ModelConfig, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBoundedConfigurationLookup(t *testing.T) {
	db, err := p.Open(t.Context(), "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(t.Context(), Models); err != nil {
		t.Fatal(err)
	}
	s := New(db, Clients{ConfigCenter: unavailableSettings{}}, "test-reader", false, 1)
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.AskAssistant(ctx, &assistantpb.AssistantRequest{ThreadId: "one", OperationId: "one", Text: "读取配置"})
		done <- err
	}()
	for len(s.slots) == 0 && ctx.Err() == nil {
		select {
		case err := <-done:
			t.Fatalf("lookup ended too soon: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	if _, err := s.AskAssistant(ctx, &assistantpb.AssistantRequest{ThreadId: "two", OperationId: "two", Text: "并发"}); err != busy {
		t.Fatalf("admission error %v", err)
	}
	select {
	case err := <-done:
		if err != p.Unavailable || len(s.slots) != 0 {
			t.Errorf("unavailable configuration result %v, occupied slots %d", err, len(s.slots))
		}
	case <-time.After(3 * time.Second):
		t.Error("lookup consumed the inference budget")
	}
}

func TestModelTLSAndDestinationGuard(t *testing.T) {
	key := p.Random(32)
	var count atomic.Int32
	h := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		var payload request
		if r.TLS == nil || r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+key || json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Model != "contract" || len(payload.Messages) != 1 {
			t.Error("unexpected provider request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"连接成功"},"finish_reason":"stop"}]}`)
	}))
	h.Config.ErrorLog = log.New(io.Discard, "", 0)
	h.StartTLS()
	defer h.Close()
	cfg := &configcenterpb.ModelConfig{Settings: modelconfig.Defaults(), ApiKey: key}
	cfg.Settings.Enabled = true
	cfg.Settings.Endpoint = h.URL + "/v1/chat/completions"
	cfg.Settings.Model = "contract"
	in := request{Model: "contract", MaxTokens: 32, Messages: []message{{Role: "user", Content: "验证"}}}
	for _, tc := range []struct{ loopback, trust, success bool }{{false, true, false}, {true, false, false}, {true, true, true}} {
		s := New(nil, Clients{}, "", tc.loopback, 1)
		if tc.trust {
			roots := x509.NewCertPool()
			roots.AddCert(h.Certificate())
			s.client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		got, err := s.generate(ctx, cfg, in)
		cancel()
		s.Close()
		if tc.success {
			if err != nil || got.Content != "连接成功" {
				t.Errorf("trusted request failed: %v", err)
			}
		} else if err != failed {
			t.Error("nonpublic or untrusted endpoint accepted")
		}
	}
	if count.Load() != 1 {
		t.Fatalf("unexpected provider request count %d", count.Load())
	}
}

func TestFlashRequestBudget(t *testing.T) {
	for _, name := range []string{"deepseek-flash", "compatible-chat"} {
		c := modelconfig.Defaults()
		c.Model = name
		in, err := jsonRequest(c, "only JSON", map[string]string{"text": "测试"})
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(in)
		if err != nil || !fits(in, int32(len(body))) || fits(in, int32(len(body)-1)) {
			t.Fatalf("incorrect wire budget for %s", name)
		}
		var payload map[string]any
		if json.Unmarshal(body, &payload) != nil || payload["model"] != name {
			t.Fatalf("invalid provider request for %s", name)
		}
		mode, ok := payload["thinking"].(map[string]any)
		if name == "deepseek-flash" && mode["type"] != "disabled" || name != "deepseek-flash" && ok {
			t.Fatalf("wrong reasoning mode for %s", name)
		}
	}
}
