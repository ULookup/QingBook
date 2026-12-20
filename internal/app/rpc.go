package app

import (
	"context"
	"net"
	"strconv"
	"strings"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const maxRPCBytes = 16 << 20

// Re-resolve a short service name at every TCP dial. After a Compose
// replacement, an idle channel may otherwise try an old container IP before
// refreshing DNS. A connected RPC is never replayed. Explicit resolver URIs,
// IP literals and fully qualified names keep their configured behavior.
func rpcTarget(target string) string {
	host, port, err := net.SplitHostPort(target)
	if err != nil || host == "" || strings.ContainsAny(host, ".:/") {
		return target
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return target
	}
	return "passthrough:///" + target
}

var clientCalls = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "qs_rpc_client_requests_total", Help: "Outbound RPCs by logical destination, operation and gRPC status.",
}, []string{"destination", "operation", "code"})

// Only the registered service name, protobuf method and gRPC code are
// labels. A connection failure may not reach the downstream RPC handler.
func observeRPC(destination string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		operation := method[strings.LastIndex(method, "/")+1:]
		clientCalls.WithLabelValues(destination, operation, status.Code(err).String()).Inc()
		return err
	}
}

// Count one result when the RPC finishes, including a failure opening the
// stream. Neither intermediate Recv calls nor the final EOF count separately.
func observeStream(destination string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, open grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		operation := method[strings.LastIndex(method, "/")+1:]
		return open(ctx, desc, cc, method, append(opts, grpc.OnFinish(func(err error) {
			clientCalls.WithLabelValues(destination, operation, status.Code(err).String()).Inc()
		}))...)
	}
}

func (a *Runtime) startRPC() error {
	c := a.Config
	// Only a local process binds multiple independent RPC listeners.
	addresses := map[string]net.Listener{}
	for name := range rpc.Services() {
		target := c.Targets[name]
		if c.Role == name || c.Role == "local" {
			address := c.GRPCAddr
			if c.Role == "local" {
				address = "127.0.0.1:0"
			}
			lis, err := net.Listen("tcp", address)
			if err != nil {
				return err
			}
			addresses[name] = lis
			a.listeners = append(a.listeners, lis)
			if c.Role == "local" {
				target = lis.Addr().String()
			}
		}
		conn, err := grpc.NewClient(rpcTarget(target),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(),
			grpc.WithUnaryInterceptor(observeRPC(name)),
			grpc.WithStreamInterceptor(observeStream(name)),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRPCBytes), grpc.MaxCallSendMsgSize(maxRPCBytes)),
		)
		if err != nil {
			return err
		}
		a.conns[name] = conn
	}
	a.RPC = rpc.NewClients(a.conns)
	a.initServices()
	for name, lis := range addresses {
		server := grpc.NewServer(
			grpc.StatsHandler(otelgrpc.NewServerHandler()),
			grpc.UnaryInterceptor(p.RPCBoundary),
			grpc.StreamInterceptor(p.StreamBoundary),
			grpc.MaxRecvMsgSize(maxRPCBytes), grpc.MaxSendMsgSize(maxRPCBytes),
		)
		if err := a.registerService(name, server); err != nil {
			return err
		}
		a.servers = append(a.servers, server)
		go func() {
			if err := server.Serve(lis); err != nil {
				a.fail(err)
			}
		}()
	}
	return nil
}
