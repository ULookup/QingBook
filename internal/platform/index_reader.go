package platform

import (
	"context"
	"crypto/subtle"

	"google.golang.org/grpc/metadata"
)

const indexReader = "search-indexer"
const indexHeader = "qs-index-token"

// WithIndexReader creates a fresh, internal identity. In particular no end-user
// session or incoming credentials are forwarded to the source RPC.
func WithIndexReader(ctx context.Context, token string) context.Context {
	ctx = WithIdentity(ctx, Identity{UID: indexReader, Origin: indexReader, Trace: Who(ctx).Trace})
	return metadata.AppendToOutgoingContext(ctx, indexHeader, token)
}

// RequireIndexReader is intentionally fail-closed when indexing is disabled.
func RequireIndexReader(ctx context.Context, token string) error {
	id := Who(ctx)
	values := metadata.ValueFromIncomingContext(ctx, indexHeader)
	if len(token) < 32 || id.UID != indexReader || id.Origin != indexReader || id.Session != "" ||
		len(values) != 1 || subtle.ConstantTimeCompare([]byte(token), []byte(values[0])) != 1 {
		return Forbidden
	}
	return nil
}
