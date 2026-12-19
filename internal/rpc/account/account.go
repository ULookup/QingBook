// Package account checks identities for callers of the auth service.
package account

import (
	"context"

	p "qingbook/internal/platform"
	authpb "qingbook/internal/services/auth/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Exists(ctx context.Context, auth authpb.AuthClient, uid string) error {
	if !p.ValidID(uid) {
		return p.Invalid
	}
	r, e := auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: []string{uid}})
	if e != nil {
		return e
	}
	if len(r.UserIds) != 1 {
		return p.Missing
	}
	return nil
}

// Contact attempts must not distinguish a disabled or unknown destination
// from other contact restrictions. Infrastructure errors remain retryable.
func Contactable(ctx context.Context, auth authpb.AuthClient, uid string) error {
	err := Exists(ctx, auth, uid)
	if status.Code(err) == codes.NotFound {
		return p.Restricted
	}
	return err
}
