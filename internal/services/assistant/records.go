package assistant

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
)

func recordScope(cid string, epoch int64, post, root string) string {
	if cid != "" {
		return p.CommandKey("group", cid, strconv.FormatInt(epoch, 10))
	}
	return p.CommandKey("comments", post, root)
}

// Two protobuf request types may have the same wire representation.
func recordDigest(req proto.Message) string {
	return p.CommandKey("ai", string(req.ProtoReflect().Descriptor().FullName()), p.Digest(req))
}

// Reserve the operation before charging quota or transmitting any input.
// The random record ID doubles as a fencing token for an expired worker.
// No transaction stays open over a network call.
func (s *Service) reserveAI(ctx context.Context, op string, req proto.Message) (*AIResult, *assistantpb.AIRecord, error) {
	if !p.ValidID(op) {
		return nil, nil, p.Invalid
	}
	now := p.Now()
	claim := &AIResult{RecordID: p.ID("ai"), UID: p.UID(ctx), OperationID: op, Digest: recordDigest(req), LeaseUntil: now + time.Minute.Milliseconds()}
	var row AIResult
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, claim); err != nil {
			return err
		}
		if err := p.Lock(tx).Where(p.Fields{"uid": claim.UID, "operation_id": op}).Take(&row).Error; err != nil {
			return err
		}
		if row.Digest != claim.Digest {
			return p.Duplicate
		}
		if row.RecordID == claim.RecordID || row.LeaseUntil == 0 {
			return nil
		}
		if row.LeaseUntil > now {
			return busy
		}
		if err := tx.Delete(&row).Error; err != nil {
			return err
		}
		return tx.Create(claim).Error
	})
	if err != nil {
		return nil, nil, err
	}
	if row.LeaseUntil == 0 {
		old, err := s.readRecord(ctx, &row, make(map[string]int64))
		return nil, old, err
	}
	return claim, nil, nil
}

func (s *Service) releaseAI(parent context.Context, claim *AIResult) {
	if claim.LeaseUntil == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 2*time.Second)
	defer cancel()
	if err := s.DB.WithContext(ctx).Where(p.Fields{"record_id": claim.RecordID, "lease_until": claim.LeaseUntil}).Delete(&AIResult{}).Error; err != nil {
		p.Count("ai_lease_cleanup_failed")
	}
}

func (s *Service) saveAI(ctx context.Context, claim *AIResult, result *assistantpb.AIRecord) (*assistantpb.AIRecord, error) {
	if len(result.SourceIds) == 0 {
		return nil, p.Invalid
	}
	result.RecordId, result.CreatedAt = claim.RecordID, p.Now()
	body, err := proto.Marshal(result)
	if err != nil {
		return nil, err
	}
	fields := p.Fields{"scope": recordScope(result.ConversationId, result.MembershipEpoch, result.PostId, result.RootCommentId),
		"created_at": result.CreatedAt, "payload": body, "lease_until": 0}
	if result.Kind == "translation" {
		fields["message_id"] = result.SourceIds[0]
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		q := tx.Model(&AIResult{}).Where(p.Fields{"record_id": claim.RecordID}).Where(p.Gt("lease_until", p.Now())).Updates(fields)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return obsolete
		}
		return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: claim.UID, Users: []string{claim.UID}})
	})
	if err != nil {
		return nil, err
	}
	claim.LeaseUntil = 0
	return result, nil
}

func (s *Service) activity(ctx context.Context, cid string, epoch int64, src *assistantpb.AISource) (*calendarpb.Schedule, error) {
	item, err := s.RPC.Calendar.GetActivity(ctx, &calendarpb.ActivityQuery{ConversationId: cid, MembershipEpoch: epoch, ActivityId: src.ActivityId})
	if err != nil {
		return nil, err
	}
	if item.CardMessageId != src.MessageId || item.Appointment == nil || item.Status != "active" && item.Status != "cancelled" {
		return nil, p.Missing
	}
	return item, nil
}

// The input window and current AI switches never restrict history. The
// original sources, including uncited context, must still be accessible.
func (s *Service) readRecord(ctx context.Context, row *AIResult, versions map[string]int64) (*assistantpb.AIRecord, error) {
	if len(row.Payload) == 0 {
		return nil, obsolete
	}
	out := new(assistantpb.AIRecord)
	if proto.Unmarshal(row.Payload, out) != nil || out.RecordId != row.RecordID || len(out.SourceIds) == 0 {
		return nil, p.Unavailable
	}
	if out.Kind == "comments" {
		if err := s.validateCommentRecord(ctx, out); err != nil {
			return nil, err
		}
		return out, nil
	}
	if err := s.checkSources(ctx, out.ConversationId, out.MembershipEpoch, out.SourceIds); err != nil {
		return nil, err
	}
	for _, src := range out.Sources {
		if src.ActivityId == "" {
			continue
		}
		version, ok := versions[src.ActivityId]
		if !ok {
			latest, err := s.activity(ctx, out.ConversationId, out.MembershipEpoch, src)
			if err != nil {
				return nil, err
			}
			version = latest.Version
			versions[src.ActivityId] = version
		}
		if version != src.ActivityVersion {
			src.Changed = true
			out.Notice = "群活动已有变化，请查看最新活动卡。"
		}
	}
	return out, nil
}

func (s *Service) ListAIHistory(ctx context.Context, r *assistantpb.AIHistoryQuery) (*assistantpb.AIHistory, error) {
	if r.OperationId != "" && (!p.ValidID(r.OperationId) || r.ConversationId == "" || r.MessageId != "" || r.Cursor != "" || r.Limit != 0) {
		return nil, p.Invalid
	}
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 {
		return nil, p.Invalid
	}
	if r.ConversationId != "" {
		if !validGroup(r.ConversationId, r.MembershipEpoch) || r.PostId != "" || r.RootCommentId != "" || r.MessageId != "" && !p.ValidID(r.MessageId) {
			return nil, p.Invalid
		}
		if _, err = s.RPC.Group.GetGroupAI(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}); err != nil {
			return nil, err
		}
	} else if r.MembershipEpoch != 0 || r.MessageId != "" || !p.ValidID(r.PostId) || !p.ValidID(r.RootCommentId) {
		return nil, p.Invalid
	}
	scope := recordScope(r.ConversationId, r.MembershipEpoch, r.PostId, r.RootCommentId)
	q := s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx), "scope": scope})
	if r.OperationId != "" {
		q = q.Where(p.Fields{"operation_id": r.OperationId, "lease_until": 0}).Where(p.Gt("created_at", 0))
	}
	if r.MessageId != "" {
		q = q.Where(p.Fields{"message_id": r.MessageId})
	}
	if at > 0 {
		q = q.Where(p.Before("created_at", at, "record_id", id))
	}
	limit := min(p.Limit(r.Limit), 20)
	var rows []AIResult
	if err = q.Order(p.Desc("created_at")).Order(p.Desc("record_id")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(assistantpb.AIHistory)
	versions := map[string]int64{}
	remaining := 1 << 20
	// Advance by the last examined row, even if some sources were removed.
	for i := range rows {
		if i == limit || i > 0 && len(rows[i].Payload) > remaining {
			out.Next = p.Cursor(rows[i-1].CreatedAt, rows[i-1].RecordID)
			break
		}
		result, err := s.readRecord(ctx, &rows[i], versions)
		if revoked(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if r.OperationId != "" && result.Kind != "question" {
			continue
		}
		remaining -= len(rows[i].Payload)
		out.Records = append(out.Records, result)
	}
	return out, nil
}

func (s *Service) DeleteAIRecord(ctx context.Context, r *assistantpb.AIRecordID) (*commonpb.Empty, error) {
	if !p.ValidID(r.RecordId) {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		q := tx.Model(&AIResult{}).Where(p.Fields{"uid": uid, "record_id": r.RecordId}).Where(p.Gt("created_at", 0)).
			Updates(p.Fields{"payload": nil, "scope": "", "message_id": "", "created_at": 0})
		if q.Error != nil || q.RowsAffected == 0 {
			return q.Error
		}
		return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: uid, Users: []string{uid}})
	})
	return &commonpb.Empty{}, err
}
