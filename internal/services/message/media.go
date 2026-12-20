package message

import (
	"context"
	"slices"
	"strings"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/message/proto"
)

type scopedRequest interface {
	GetConversationId() string
	GetMembershipEpoch() int64
}

func (s *Service) groupAccess(ctx context.Context, r scopedRequest, action string) (*commonpb.Grant, error) {
	if !strings.HasPrefix(r.GetConversationId(), "g-") {
		return nil, p.Invalid
	}
	return access.Check(ctx, s.Friend, s.Group, r.GetConversationId(), r.GetMembershipEpoch(), action)
}

func (s *Service) UploadChatImage(ctx context.Context, r *pb.ImageUpload) (*pb.UploadStatus, error) {
	if !validClientID(r.ClientMsgId) || r.Image == nil || len(r.Image.Data) > 1<<20 {
		return nil, p.Invalid
	}
	if _, err := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	return s.Store.StoreUploadChatImage(ctx, r)
}

func (s *Service) requireSource(ctx context.Context, r scopedRequest, mid string) error {
	_, err := s.CheckVisible(ctx, &pb.Targets{ConversationId: r.GetConversationId(), MembershipEpoch: r.GetMembershipEpoch(), MessageIds: []string{mid}})
	return err
}

func (s *Service) GetChatImage(ctx context.Context, r *pb.ChatImageQuery) (*commonpb.Avatar, error) {
	if r.Variant != "thumb" && r.Variant != "full" {
		return nil, p.Invalid
	}
	if err := s.requireSource(ctx, r, r.MessageId); err != nil {
		return nil, err
	}
	out, err := s.Store.StoreGetChatImage(ctx, r)
	if err != nil {
		return nil, err
	}
	if err = s.requireSource(ctx, r, r.MessageId); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) BeginChatFile(ctx context.Context, r *pb.FileStart) (*pb.UploadStatus, error) {
	if !validClientID(r.ClientMsgId) {
		return nil, p.Invalid
	}
	if _, err := s.groupAccess(ctx, r, "send"); err != nil {
		return nil, err
	}
	return s.Store.StoreBeginChatFile(ctx, r)
}

func (s *Service) PutChatFilePart(ctx context.Context, r *pb.FileChunk) (*pb.UploadStatus, error) {
	if _, err := s.groupAccess(ctx, r, "send"); err != nil {
		return nil, err
	}
	return s.Store.StorePutChatFilePart(ctx, r)
}

func (s *Service) GetChatFileStatus(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	if _, err := s.groupAccess(ctx, r, "read"); err != nil {
		return nil, err
	}
	return s.Store.StoreGetChatFileStatus(ctx, r)
}

func (s *Service) FinishChatFile(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	if _, err := s.groupAccess(ctx, r, "send"); err != nil {
		return nil, err
	}
	return s.Store.StoreFinishChatFile(ctx, r)
}

func (s *Service) CancelChatFile(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	if _, err := s.groupAccess(ctx, r, "read"); err != nil {
		return nil, err
	}
	return s.Store.StoreCancelChatFile(ctx, r)
}

func (s *Service) ReadChatFilePart(ctx context.Context, r *pb.FilePartQuery) (*pb.FilePart, error) {
	if !strings.HasPrefix(r.ConversationId, "g-") {
		return nil, p.Invalid
	}
	if err := s.requireSource(ctx, r, r.MessageId); err != nil {
		return nil, err
	}
	out, err := s.Store.StoreReadChatFilePart(ctx, r)
	if err != nil {
		return nil, err
	}
	if err = s.requireSource(ctx, r, r.MessageId); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) ListGroupFiles(ctx context.Context, r *pb.FileListQuery) (*pb.GroupFiles, error) {
	if _, err := s.groupAccess(ctx, r, "read"); err != nil {
		return nil, err
	}
	out, err := s.Store.StoreListGroupFiles(ctx, r)
	if err != nil {
		return nil, err
	}
	if _, err = s.groupAccess(ctx, r, "read"); err != nil {
		return nil, err
	}
	if len(out.Files) == 0 {
		return out, nil
	}
	q := &pb.Targets{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}
	for _, it := range out.Files {
		q.MessageIds = append(q.MessageIds, it.MessageId)
	}
	hidden, err := s.Conversation.BatchHidden(ctx, q)
	if err != nil {
		return nil, err
	}
	meta, err := s.Store.ReadMetadata(ctx, q)
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, it := range meta.Messages {
		if !it.Recalled && it.Type == "pdf" && !slices.Contains(hidden.MessageIds, it.MessageId) {
			allowed[it.MessageId] = true
		}
	}
	out.Files = slices.DeleteFunc(out.Files, func(it *pb.GroupFile) bool { return !allowed[it.MessageId] })
	return out, nil
}

func (s *Service) ListThread(ctx context.Context, r *pb.ThreadQuery) (*pb.ThreadPage, error) {
	if !strings.HasPrefix(r.ConversationId, "g-") || r.Limit < 0 {
		return nil, p.Invalid
	}
	if err := s.requireSource(ctx, r, r.AnchorMessageId); err != nil {
		return nil, err
	}
	page, err := s.Store.StoreListThread(ctx, r)
	if err != nil {
		return nil, err
	}
	grant, err := s.groupAccess(ctx, r, "read")
	if err != nil {
		return nil, err
	}
	params := &pb.Page{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}
	root, err := s.decorate(ctx, params, &pb.Timeline{Messages: []*pb.Item{page.Root}}, grant)
	if err != nil {
		return nil, err
	}
	if len(root.Messages) == 0 || page.Root.Recalled {
		page.Root = nil
	}
	replies, err := s.decorate(ctx, params, &pb.Timeline{Messages: page.Replies}, grant)
	if err != nil {
		return nil, err
	}
	page.Replies = replies.Messages
	page.CanReply = grant.CanSend && page.Root != nil
	if err = s.requireSource(ctx, r, r.AnchorMessageId); err != nil {
		return nil, err
	}
	return page, nil
}
