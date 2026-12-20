package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	counters  = promauto.NewCounterVec(prometheus.CounterOpts{Name: "qs_events_total", Help: "Domain events by fixed type."}, []string{"kind"})
	Gauges    = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "qs_current", Help: "Current workload and backlog measurements."}, []string{"kind"})
	latencies = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "qs_duration_seconds", Help: "Duration by stage.", Buckets: prometheus.ExponentialBuckets(0.00025, 2, 20)}, []string{"stage"})
	calls     = promauto.NewCounterVec(prometheus.CounterOpts{Name: "qs_requests_total", Help: "Completed operations and results."}, []string{"operation", "result"})
)

func init() {
	// Expose zeros before the first client or RPC arrives for the custom metrics API.
	for _, kind := range []string{"connections", "queued_hints", "inflight_rpc", "ai_inflight"} {
		Gauges.WithLabelValues(kind).Set(0)
	}
}

func Add(kind string, n int)                { counters.WithLabelValues(kind).Add(float64(n)) }
func Count(kind string)                     { counters.WithLabelValues(kind).Inc() }
func Observe(stage string, d time.Duration) { latencies.WithLabelValues(stage).Observe(d.Seconds()) }
func Result(operation string, err error)    { calls.WithLabelValues(operation, Code(err)).Inc() }
func Tracing(ctx context.Context, name, endpoint string, sample float64) (func(context.Context) error, error) {
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", name))),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sample))),
	}
	if endpoint != "" {
		exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}
	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

func Start(ctx context.Context, operation string) (context.Context, trace.Span) {
	ctx, span := otel.Tracer("qingbook").Start(ctx, operation)
	i := Who(ctx)
	i.Trace = span.SpanContext().TraceID().String()
	if !span.SpanContext().IsValid() {
		i.Trace = Random(16)
	}
	return WithIdentity(ctx, i), span
}

// RPCBoundary never forwards raw SQL, transport or storage failures to clients.
func RPCBoundary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return rpcBoundary(ctx, info.FullMethod, func(ctx context.Context) (any, error) {
		return handler(ctx, req)
	})
}

type identityStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *identityStream) Context() context.Context { return s.ctx }

// StreamBoundary restores the trusted mesh identity once, for the complete
// stream. Cancellation and the deadline still originate at the transport.
func StreamBoundary(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	_, err := rpcBoundary(stream.Context(), info.FullMethod, func(ctx context.Context) (any, error) {
		return nil, handler(srv, &identityStream{ServerStream: stream, ctx: ctx})
	})
	return err
}

func rpcBoundary(ctx context.Context, fullMethod string, handler func(context.Context) (any, error)) (reply any, err error) {
	start := time.Now()
	ctx = FromIncoming(ctx)
	method := fullMethod[strings.LastIndex(fullMethod, "/")+1:]
	Gauges.WithLabelValues("inflight_rpc").Inc()
	defer func() {
		Gauges.WithLabelValues("inflight_rpc").Dec()
		if recover() != nil {
			err = Unavailable
			Count("rpc_panic")
		}
		switch {
		case errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled:
			err = status.Error(codes.Canceled, "CANCELED")
		case errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded:
			err = status.Error(codes.DeadlineExceeded, "DEADLINE_EXCEEDED")
		case err != nil:
			if _, ok := status.FromError(err); !ok || Code(err) == "UNAVAILABLE" {
				slog.Warn("rpc failed", "method", method, "trace_id", Who(ctx).Trace, "error_type", fmt.Sprintf("%T", err))
				err = Unavailable
			}
		}
		Result(method, err)
		Observe("rpc_"+method, time.Since(start))
	}()
	if UID(ctx) == "" {
		switch method {
		case "Register", "Login", "RefreshSession", "ValidateSession", "BatchValidateSessions", "ResolvePair", "ListMemberIDs", "FilterAnnouncementNudges", "GetHeads", "ReadModelConfig":
		default:
			return nil, Unauthorized
		}
	}
	return handler(ctx)
}

// TraceParent propagates sampled W3C trace context through the transactional
// outbox without carrying arbitrary baggage or end-user headers.
func TraceParent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

func Continue(ctx context.Context, parent, stage string) (context.Context, trace.Span) {
	if parent == "" {
		return ctx, nil
	}
	linked := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
	if !trace.SpanContextFromContext(linked).IsSampled() {
		return ctx, nil
	}
	return otel.Tracer("qingbook").Start(linked, stage)
}

func Finish(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.SetStatus(otelcodes.Error, Code(err))
	}
	span.End()
}
