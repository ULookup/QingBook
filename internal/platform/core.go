// Package platform contains shared transport, database and observability primitives.
// Domain state and table definitions stay in the owning package.
package platform

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func Random(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
func ID(prefix string) string { return prefix + "-" + Random(16) }
func Hash(data []byte) string { d := sha256.Sum256(data); return hex.EncodeToString(d[:]) }
func Digest(req proto.Message) string {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil {
		panic(err)
	}
	return Hash(data)
}
func Now() int64 { return time.Now().UnixMilli() }

var idPattern = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,80}$")

func ValidID(id string) bool { return idPattern.MatchString(id) }
func ValidText(s string, limit int) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= limit && !strings.ContainsRune(s, 0)
}

func Limit(n int32) int {
	if n <= 0 {
		return 50
	}
	return min(100, int(n))
}

var (
	Invalid            = status.Error(codes.InvalidArgument, "INVALID_ARGUMENT")
	Unauthorized       = status.Error(codes.Unauthenticated, "UNAUTHENTICATED")
	Forbidden          = status.Error(codes.PermissionDenied, "FORBIDDEN")
	Restricted         = status.Error(codes.PermissionDenied, "CONTACT_RESTRICTED")
	Missing            = status.Error(codes.NotFound, "NOT_FOUND")
	Conflict           = status.Error(codes.Aborted, "VERSION_CONFLICT")
	Duplicate          = status.Error(codes.AlreadyExists, "IDEMPOTENCY_CONFLICT")
	Limited            = status.Error(codes.ResourceExhausted, "RATE_LIMITED")
	Unavailable        = status.Error(codes.Unavailable, "UNAVAILABLE")
	NotMember          = status.Error(codes.PermissionDenied, "NOT_MEMBER")
	Stale              = status.Error(codes.FailedPrecondition, "EPOCH_STALE")
	ArchiveUnavailable = status.Error(codes.Unavailable, "ARCHIVE_UNAVAILABLE")
)

// RPCUnavailable distinguishes a failed dependency from a rejected request.
// The parent request must still be live before starting any fallback work.
func RPCUnavailable(ctx context.Context, err error) bool {
	return ctx.Err() == nil && (status.Code(err) == codes.Unavailable ||
		status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded))
}

func Code(err error) string {
	if err == nil {
		return "OK"
	}
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return "DEADLINE_EXCEEDED"
	}
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		return "CANCELED"
	}
	s, ok := status.FromError(err)
	if !ok || !ValidID(s.Message()) || s.Message() != strings.ToUpper(s.Message()) {
		return "UNAVAILABLE"
	}
	return s.Message()
}

// Trusted metadata is constructed at the gateway or by a service task. No
// client-supplied headers are copied to the mesh.
type (
	Identity    struct{ UID, Session, Device, Trace, Origin string }
	identityKey struct{}
)

func Who(ctx context.Context) Identity { i, _ := ctx.Value(identityKey{}).(Identity); return i }
func UID(ctx context.Context) string   { return Who(ctx).UID }
func WithIdentity(ctx context.Context, i Identity) context.Context {
	ctx = context.WithValue(ctx, identityKey{}, i)
	return metadata.NewOutgoingContext(ctx, metadata.Pairs("qs-user", i.UID, "qs-session", i.Session, "qs-device", i.Device, "qs-trace", i.Trace, "qs-origin", i.Origin))
}

func FromIncoming(ctx context.Context) context.Context {
	get := func(key string) string {
		v := metadata.ValueFromIncomingContext(ctx, key)
		if len(v) == 1 {
			return v[0]
		}
		return ""
	}
	return WithIdentity(ctx, Identity{get("qs-user"), get("qs-session"), get("qs-device"), get("qs-trace"), get("qs-origin")})
}
