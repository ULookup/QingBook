package gateway

import (
	"net/http/httptest"
	"testing"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc"
	commonpb "qingbook/internal/rpc/proto"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func TestPublicRouteBindings(t *testing.T) {
	services := rpc.Services()
	conns := map[string]grpc.ClientConnInterface{}
	for target := range services {
		conns[target] = new(grpc.ClientConn)
	}
	g, err := New(conns, nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	for target, service := range services {
		methods := service.Methods()
		for i := 0; i < methods.Len(); i++ {
			m := methods.Get(i)
			op := string(m.Name())
			access := proto.GetExtension(m.Options(), commonpb.E_Access).(commonpb.Access)
			route, ok := g.routes[op]
			if access == commonpb.Access_INTERNAL {
				if ok {
					t.Errorf("internal method %s is public", m.FullName())
				}
				continue
			}
			if !ok || route.conn != conns[target] || route.method != "/"+string(service.FullName())+"/"+op ||
				route.auth != (access == commonpb.Access_SESSION) ||
				route.request.Descriptor() != m.Input() || route.response.Descriptor() != m.Output() {
				t.Errorf("incorrect gateway binding for %s", m.FullName())
			}
		}
	}
	delete(conns, "assistant")
	if _, err := New(conns, nil, nil, ""); err == nil {
		t.Fatal("gateway accepted an incomplete set of public service connections")
	}
}

func TestOriginsAndTrustedForwarders(t *testing.T) {
	g := new(Gateway)
	r := httptest.NewRequest("GET", "https://im.example.invalid/ws", nil)
	r.RemoteAddr = "192.0.2.1:2121"
	r.Header.Set("Origin", "https://im.example.invalid")
	if !g.allowed(r) {
		t.Fatal("same origin rejected")
	}
	r.Header.Set("Origin", "https://untrusted.invalid")
	if g.allowed(r) {
		t.Fatal("external origin accepted")
	}
	g.origin = "https://client.example.invalid"
	r.Header.Set("Origin", g.origin)
	if !g.allowed(r) {
		t.Fatal("configured origin rejected")
	}

	r.Header.Add("X-Forwarded-For", "198.51.100.2, 203.0.113.8")
	r.Header.Add("X-Forwarded-For", "192.0.2.2")
	for hops, addr := range []string{"192.0.2.1", "192.0.2.2", "203.0.113.8"} {
		g.TrustedHops = hops
		if g.remote(r) != p.Hash([]byte(addr)) {
			t.Fatalf("wrong client identity for %d trusted hops", hops)
		}
	}
	r.Header.Set("X-Forwarded-For", "invalid, 192.0.2.2")
	if g.remote(r) != p.Hash([]byte("192.0.2.1")) {
		t.Fatal("malformed proxy chain did not fall back to socket")
	}
}
