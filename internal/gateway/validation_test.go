package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc"
	authpb "qingbook/internal/services/auth/proto"
)

type validationProbe struct {
	authpb.AuthClient
	lookup func(context.Context, []string) ([]*authpb.Session, error)
}

func (v validationProbe) ValidateSession(ctx context.Context, in *authpb.Token, _ ...grpc.CallOption) (*authpb.Session, error) {
	values, err := v.lookup(ctx, []string{in.AccessToken})
	if err != nil {
		return nil, err
	}
	return values[0], nil
}
func (v validationProbe) BatchValidateSessions(ctx context.Context, in *authpb.SessionTokens, _ ...grpc.CallOption) (*authpb.Sessions, error) {
	values, err := v.lookup(ctx, in.AccessTokens)
	return &authpb.Sessions{Sessions: values}, err
}

func session(token string) *authpb.Session {
	return &authpb.Session{UserId: "user", SessionId: "s-" + token, DeviceId: token}
}

func TestValidatorSealsBatchesAtLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sizes := make(chan int, 8)
		v := newValidator(validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
			sizes <- len(tokens)
			results := make([]*authpb.Session, len(tokens))
			for i, token := range tokens {
				results[i] = session(token)
			}
			return results, nil
		}})
		var wg sync.WaitGroup
		for i := range 2*validationLimit + 1 {
			token := fmt.Sprintf("token-%d", i)
			wg.Go(func() {
				got, err := v.validate(t.Context(), token, session(token), time.Second)
				if err != nil || got.GetDeviceId() != token {
					t.Errorf("wrong session for %d: %v, %v", i, got, err)
				}
			})
		}
		wg.Wait()
		synctest.Wait()
		close(sizes)
		counts := make(map[int]int)
		for n := range sizes {
			counts[n]++
		}
		if len(counts) != 2 || counts[validationLimit] != 2 || counts[1] != 1 || len(v.admitted) != 0 || len(v.active) != 0 {
			t.Fatalf("unexpected batch sizes or outstanding requests: %v", counts)
		}
	})
}

func TestValidatorIsolatesRevokedDuplicateAndCanceledTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lookups atomic.Int32
		v := newValidator(validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
			lookups.Add(1)
			if len(tokens) != 2 {
				t.Errorf("unexpected tokens %v", tokens)
			}
			results := make([]*authpb.Session, len(tokens))
			for i, token := range tokens {
				switch token {
				case "revoked":
					results[i] = &authpb.Session{}
				case "ok":
					results[i] = session("ok")
				default:
					t.Errorf("unexpected token %q", token)
				}
			}
			return results, nil
		}})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := v.validate(ctx, "gone", nil, time.Second); !errors.Is(err, context.Canceled) {
				t.Errorf("wrong canceled outcome %v", err)
			}
		})
		for _, tc := range []struct {
			token, bound string
			want         error
		}{
			{"revoked", "revoked", p.Unauthorized},
			{"ok", "ok", nil},
			{"ok", "other", p.Unauthorized},
		} {
			wg.Go(func() {
				if _, err := v.validate(t.Context(), tc.token, session(tc.bound), time.Second); !errors.Is(err, tc.want) {
					t.Errorf("wrong validation for %v: %v", tc, err)
				}
			})
		}
		synctest.Wait()
		cancel()
		wg.Wait()
		if lookups.Load() != 1 {
			t.Fatal("duplicate validation")
		}
	})
}

func TestValidatorCannotReuseInFlightGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		started, release := make(chan struct{}), make(chan struct{})
		v := newValidator(validationProbe{lookup: func(ctx context.Context, tokens []string) ([]*authpb.Session, error) {
			if attempts.Add(1) == 1 {
				close(started)
				select {
				case <-release:
					return []*authpb.Session{session(tokens[0])}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, p.Unauthorized
		}})
		go func() {
			if _, err := v.validate(t.Context(), "same", nil, time.Second); err != nil {
				t.Errorf("first lookup: %v", err)
			}
		}()
		<-started
		_, err := v.validate(t.Context(), "same", nil, time.Second)
		close(release)
		synctest.Wait()
		if !errors.Is(err, p.Unauthorized) || attempts.Load() != 2 {
			t.Fatalf("joined an already issued validation: %d attempts, error %v", attempts.Load(), err)
		}
	})
}

func TestValidatorFailsClosedOnPartialResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newValidator(validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
			return []*authpb.Session{session(tokens[0])}, nil
		}})
		var wg sync.WaitGroup
		for _, token := range []string{"left", "right"} {
			wg.Go(func() {
				if _, err := v.validate(t.Context(), token, nil, time.Second); !errors.Is(err, p.Unavailable) {
					t.Errorf("partial validation returned %v", err)
				}
			})
		}
		wg.Wait()
	})
}

type limitedConn struct{ grpc.ClientConnInterface }

func (limitedConn) Invoke(context.Context, string, any, any, ...grpc.CallOption) error {
	return p.Limited
}

func testGateway(t *testing.T, auth authpb.AuthClient, bus events.Bus) *Gateway {
	t.Helper()
	conns := make(map[string]grpc.ClientConnInterface)
	for name := range rpc.Services() {
		conns[name] = limitedConn{}
	}
	g, err := New(conns, auth, bus, "")
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestEnqueueBackpressureRetryAfter(t *testing.T) {
	g := testGateway(t, validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
		return []*authpb.Session{session(tokens[0])}, nil
	}}, events.Memory())
	for op, retry := range map[string]string{"EnqueueMessage": "1", "Login": "60"} {
		r := httptest.NewRequest(http.MethodPost, "/api/command", strings.NewReader(`{"request_id":"1","operation":"`+op+`"}`))
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		g.Handler().ServeHTTP(w, r)
		if w.Code != 429 || w.Header().Get("Retry-After") != retry || !strings.Contains(w.Body.String(), `"retry_after_seconds":`+retry) {
			t.Errorf("unexpected backoff for %s: %d %s %s", op, w.Code, w.Header().Get("Retry-After"), w.Body.String())
		}
	}
}

func TestValidatorRejectedHeadersDoNotPoisonBatch(t *testing.T) {
	v := newValidator(validationProbe{lookup: func(context.Context, []string) ([]*authpb.Session, error) {
		t.Error("called Auth despite malformed bearer header")
		return nil, p.Unavailable
	}})
	for _, token := range []string{"", "\xff", strings.Repeat("a", 257)} {
		if _, err := v.validate(t.Context(), token, nil, time.Second); !errors.Is(err, p.Unauthorized) {
			t.Fatal("bad bearer accepted")
		}
	}
}

func TestSessionChangeSupersedesPendingSocketValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &client{token: "desktop", session: session("desktop"), hints: newHintQueue()}
		var calls atomic.Int32
		auth := validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
			if calls.Add(1) == 1 {
				c.enqueue(events.Hint{Kind: "session.changed"})
				return []*authpb.Session{session(tokens[0])}, nil
			}
			return nil, p.Unauthorized
		}}
		g := &Gateway{pushAuth: newValidator(auth), Timeout: time.Second}
		if err := g.checkPush(t.Context(), c); !errors.Is(err, p.Unauthorized) || calls.Load() != 2 {
			t.Fatalf("old validation reused after revocation, calls=%d err=%v", calls.Load(), err)
		}
	})
}

func TestQueuedSocketReplyRequiresCurrentSession(t *testing.T) {
	g := &Gateway{pushAuth: newValidator(validationProbe{lookup: func(context.Context, []string) ([]*authpb.Session, error) {
		return nil, p.Unauthorized
	}}), Timeout: time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var up websocket.Upgrader
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		c := &client{token: "desktop", session: session("desktop"), socket: conn, hints: newHintQueue(), replies: make(chan Response, 1)}
		c.replies <- Response{ID: "r", Code: "OK", Operation: "PullTimeline", Payload: []byte(`{"text":"private"}`)}
		g.writer(r.Context(), c)
	}))
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var hello events.Hint
	if err := conn.ReadJSON(&hello); err != nil || hello.Kind != "sync.required" {
		t.Fatal(err)
	}
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatal("revoked device received a queued response or incorrect close", err)
	}
}
