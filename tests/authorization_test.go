package tests

import (
	"testing"

	"qingbook/internal/rpc"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"

	"google.golang.org/protobuf/proto"
)

// The allowlist is a product policy, independent of the access annotations
// that drive routing. A new client command must require a session by default.
func TestAnonymousCommandBoundary(t *testing.T) {
	anonymous := map[string]bool{
		authpb.Auth_Register_FullMethodName:       true,
		authpb.Auth_Login_FullMethodName:          true,
		authpb.Auth_RefreshSession_FullMethodName: true,
	}
	guest := device{fixture: start(t, true)}
	for _, service := range rpc.Services() {
		methods := service.Methods()
		for i := 0; i < methods.Len(); i++ {
			method := methods.Get(i)
			name := string(method.Name())
			path := "/" + string(service.FullName()) + "/" + name
			access := proto.GetExtension(method.Options(), commonpb.E_Access).(commonpb.Access)
			if anonymous[path] {
				if access != commonpb.Access_ANONYMOUS {
					t.Errorf("%s must be usable before login", path)
				}
				delete(anonymous, path)
				continue
			}
			if access == commonpb.Access_INTERNAL {
				continue
			}
			if access != commonpb.Access_SESSION {
				t.Errorf("%s exposes a command without a session", path)
				continue
			}
			// Reject missing credentials before parsing command-specific fields.
			reply := guest.request(name, nil)
			if reply.err != nil || reply.code != "UNAUTHENTICATED" || len(reply.data) != 0 {
				t.Errorf("guest calling %s: code %q, error %v, payload fields %d", path, reply.code, reply.err, len(reply.data))
			}
		}
	}
	for path := range anonymous {
		t.Errorf("missing login route %s", path)
	}
}
