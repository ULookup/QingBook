package platform

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type inboundStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s inboundStream) Context() context.Context { return s.ctx }

func TestStreamIdentityAndCancellation(t *testing.T) {
	info := &grpc.StreamServerInfo{FullMethod: "/qingshu.assistant.Assistant/AskAssistantStream", IsServerStream: true}
	for _, header := range []metadata.MD{nil, metadata.Pairs("qs-user", "one", "qs-user", "two")} {
		ctx := metadata.NewIncomingContext(t.Context(), header)
		err := StreamBoundary(nil, inboundStream{ctx: ctx}, info, func(any, grpc.ServerStream) error {
			t.Fatal("stream handler received an unauthenticated call")
			return nil
		})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unexpected rejection %v", err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("qs-user", "u", "qs-session", "s", "qs-device", "d",
		"qs-trace", "t", "qs-origin", "o", "other", "private"))
	deadline, _ := ctx.Deadline()
	counter := calls.WithLabelValues("AskAssistantStream", "CANCELED")
	before := testutil.ToFloat64(counter)
	err := StreamBoundary(nil, inboundStream{ctx: ctx}, info, func(_ any, stream grpc.ServerStream) error {
		ctx := stream.Context()
		if Who(ctx) != (Identity{UID: "u", Session: "s", Device: "d", Trace: "t", Origin: "o"}) {
			t.Fatal("lost RPC identity")
		}
		out, ok := metadata.FromOutgoingContext(ctx)
		if !ok || len(out.Get("qs-user")) != 1 || out.Get("qs-user")[0] != "u" || len(out.Get("other")) != 0 {
			t.Fatal("downstream metadata was not reconstructed")
		}
		if d, ok := ctx.Deadline(); !ok || d != deadline {
			t.Fatal("stream lost deadline")
		}
		cancel()
		return ctx.Err()
	})
	if status.Code(err) != codes.Canceled || testutil.ToFloat64(counter) != before+1 {
		t.Fatalf("incorrect cancellation or call count: %v", err)
	}
}

func TestStreamErrorBoundary(t *testing.T) {
	info := &grpc.StreamServerInfo{FullMethod: "/qingshu.assistant.Assistant/AskGroupStream", IsServerStream: true}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("qs-user", "u"))
	for _, tc := range []struct {
		err, want error
	}{
		{nil, nil},
		{Forbidden, Forbidden},
		{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "DEADLINE_EXCEEDED")},
		{errors.New("private"), Unavailable},
		{status.Error(codes.Internal, "private"), Unavailable},
		{status.Error(codes.Canceled, "private"), status.Error(codes.Canceled, "CANCELED")},
	} {
		err := StreamBoundary(nil, inboundStream{ctx: ctx}, info, func(any, grpc.ServerStream) error { return tc.err })
		if !errors.Is(err, tc.want) {
			t.Errorf("got %v for %v, want %v", err, tc.err, tc.want)
		}
	}
	err := StreamBoundary(nil, inboundStream{ctx: ctx}, info, func(any, grpc.ServerStream) error { panic("private") })
	if !errors.Is(err, Unavailable) {
		t.Fatalf("panic details leaked: %v", err)
	}
}
