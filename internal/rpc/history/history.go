// Package history provides shared timeline lookups.
package history

import (
	"context"

	p "qingbook/internal/platform"
	messagestorepb "qingbook/internal/services/message-store/proto"
)

func Head(ctx context.Context, store messagestorepb.MessageStoreClient, cid string) (*messagestorepb.Head, error) {
	r, e := store.GetHeads(ctx, &messagestorepb.Conversations{ConversationIds: []string{cid}})
	if e != nil {
		return nil, e
	}
	if len(r.Heads) != 1 {
		return nil, p.Unavailable
	}
	return r.Heads[0], nil
}
