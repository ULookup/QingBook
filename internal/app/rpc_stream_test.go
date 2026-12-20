package app

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClientStreamCountsWholeCall(t *testing.T) {
	const method = "/qingshu.assistant.Assistant/AskAssistantStream"
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.Canceled} {
		metric := clientCalls.WithLabelValues("assistant", "AskAssistantStream", code.String())
		before := testutil.ToFloat64(metric)
		failure := status.Error(code, "private")
		var finish func(error)
		attempts := 0
		open := func(_ context.Context, desc *grpc.StreamDesc, _ *grpc.ClientConn, name string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			attempts++
			if !desc.ServerStreams || name != method || len(opts) != 2 {
				t.Fatal("unexpected stream invocation")
			}
			finish = opts[1].(grpc.OnFinishCallOption).OnFinish
			if code == codes.Unavailable {
				finish(failure) // gRPC also calls OnFinish for a failed open.
				return nil, failure
			}
			return nil, nil
		}
		_, err := observeStream("assistant")(t.Context(), &grpc.StreamDesc{ServerStreams: true}, nil, method, open, grpc.WaitForReady(false))
		if code == codes.Unavailable {
			if err != failure {
				t.Fatal("stream open error changed")
			}
		} else {
			if err != nil || testutil.ToFloat64(metric) != before {
				t.Fatal("counted an incomplete stream")
			}
			finish(failure)
		}
		if attempts != 1 || testutil.ToFloat64(metric) != before+1 {
			t.Fatalf("wrong stream result for %v", code)
		}
	}
}
