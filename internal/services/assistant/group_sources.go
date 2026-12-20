package assistant

import (
	"context"
	"slices"
	"strings"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func validGroup(cid string, epoch int64) bool {
	return strings.HasPrefix(cid, "g-") && p.ValidID(cid) && epoch > 0
}

func (s *Service) groupVersion(ctx context.Context, cid string, epoch int64) (int64, error) {
	if !validGroup(cid, epoch) {
		return 0, p.Invalid
	}
	ai, err := s.RPC.Group.GetGroupAI(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: epoch})
	if err != nil {
		return 0, err
	}
	if !ai.GroupEnabled {
		return 0, p.Forbidden
	}
	return ai.GroupVersion, nil
}

func (s *Service) selectGroup(ctx context.Context, cid string, epoch int64, ids []string) ([]*messagepb.Item, int64, error) {
	version, err := s.groupVersion(ctx, cid, epoch)
	if err != nil {
		return nil, 0, err
	}
	src, err := s.RPC.Message.GetGroupSources(ctx, &messagepb.GroupSourceQuery{ConversationId: cid, MembershipEpoch: epoch, GroupVersion: version, Purpose: "select", MessageIds: ids})
	if err != nil {
		return nil, 0, err
	}
	for _, it := range src.LinkedCards {
		if !slices.Contains(ids, it.MessageId) {
			src.Messages = append(src.Messages, it)
		}
	}
	return src.Messages, version, nil
}

func (s *Service) checkSources(ctx context.Context, cid string, epoch int64, ids []string) error {
	if len(ids) == 0 {
		return p.Missing
	}
	for batch := range slices.Chunk(ids, 100) {
		if _, err := s.RPC.Message.CheckVisible(ctx, &messagepb.Targets{ConversationId: cid, MembershipEpoch: epoch, MessageIds: batch}); err != nil {
			return err
		}
	}
	return nil
}

func revoked(err error) bool {
	switch p.Code(err) {
	case "NOT_MEMBER", "EPOCH_STALE", "FORBIDDEN", "NOT_FOUND", "CONTACT_RESTRICTED", "AI_CONTEXT_STALE":
		return true
	}
	return false
}

func (s *Service) verifyGroup(ctx context.Context, cid string, epoch, version int64, ids []string) error {
	current, err := s.groupVersion(ctx, cid, epoch)
	if err == nil && current != version {
		return obsolete
	}
	if err == nil {
		err = s.checkSources(ctx, cid, epoch, ids)
	}
	if revoked(err) {
		return obsolete
	}
	return err
}
