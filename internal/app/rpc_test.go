package app

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRPCServiceNameOnReconnect(t *testing.T) {
	for addr, want := range map[string]string{
		"message-store:9000":          "passthrough:///message-store:9000",
		"message2:9000":               "passthrough:///message2:9000",
		"message.svc.local:9000":      "message.svc.local:9000",
		"dns:///message:9000":         "dns:///message:9000",
		"passthrough:///message:9000": "passthrough:///message:9000",
		"unix:/tmp/socket":            "unix:/tmp/socket",
		"127.0.0.1:9000":              "127.0.0.1:9000",
		"[::1]:9000":                  "[::1]:9000",
		"localhost":                   "localhost",
		":9000":                       ":9000",
	} {
		if got := rpcTarget(addr); got != want {
			t.Errorf("%s mapped to %q, want %q", addr, got, want)
		}
	}
}

func TestClientRPCStatusWithoutReplay(t *testing.T) {
	const method = "/qingshu.message_store.MessageStore/Append"
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.PermissionDenied} {
		calls := 0
		observed := clientCalls.WithLabelValues("message-store", "Append", code.String())
		before := testutil.ToFloat64(observed)
		failure := status.Error(code, "private diagnostics")
		invoke := func(_ context.Context, name string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			calls++
			if name != method || len(opts) != 1 {
				t.Fatal("interceptor changed the invocation")
			}
			return failure
		}
		got := observeRPC("message-store")(t.Context(), method, nil, nil, nil, invoke, grpc.WaitForReady(false))
		if got != failure || calls != 1 || testutil.ToFloat64(observed) != before+1 {
			t.Fatalf("incorrect handling of %s", code)
		}
	}
}

func TestInvalidNATSStartup(t *testing.T) {
	// A failed constructor returns a nil *events.NATS. Assigning it to
	// events.Bus before checking err would panic in startup cleanup.
	for _, role := range []string{"gateway", "push"} {
		t.Run(role, func(t *testing.T) {
			app, err := Start(t.Context(), Config{Role: role, NATS: "nats://localhost:invalid"})
			if app != nil {
				app.Close()
				t.Fatal("unexpected successful startup")
			}
			if err == nil {
				t.Fatal("missing startup error")
			}
		})
	}
}
