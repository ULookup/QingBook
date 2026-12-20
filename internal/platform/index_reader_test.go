package platform

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestIndexReaderIsScoped(t *testing.T) {
	token := strings.Repeat("a", 32)
	viewer := WithIdentity(context.Background(), Identity{UID: "viewer", Session: "user-session", Trace: "trace"})
	ctx := WithIndexReader(viewer, token)
	md, _ := metadata.FromOutgoingContext(ctx)
	received := func(md metadata.MD) context.Context {
		return FromIncoming(metadata.NewIncomingContext(context.Background(), md))
	}
	server := received(md)
	if Who(server).Trace != "trace" || RequireIndexReader(server, token) != nil {
		t.Fatal("indexer identity did not round trip")
	}
	for _, secret := range []string{"", "short", strings.Repeat("b", 32)} {
		if RequireIndexReader(server, secret) != Forbidden {
			t.Fatal("accepted invalid secret")
		}
	}
	for _, name := range []string{"qs-user", "qs-origin", "qs-session", indexHeader} {
		invalid := md.Copy()
		if name == indexHeader {
			invalid.Append(name, token)
		} else {
			invalid.Set(name, "viewer")
		}
		if RequireIndexReader(received(invalid), token) != Forbidden {
			t.Fatal("accepted", name)
		}
	}
	forwarded, _ := metadata.FromOutgoingContext(server)
	if len(forwarded.Get(indexHeader)) > 0 || RequireIndexReader(viewer, token) != Forbidden {
		t.Fatal("indexer credentials propagated to unrelated RPC")
	}
}
