package messagestore

import (
	"context"
	"time"

	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

// SendFailure fences the send key against delayed Kafka replays and synchronous
// retries. No text or token is retained. A new attempt uses a new client ID.
type SendFailure struct {
	CID      string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Sender   string `gorm:"column:sender;type:varchar(80);primaryKey"`
	ClientID string `gorm:"column:client_id;type:varchar(80);primaryKey"`
	Digest   string `gorm:"column:digest;type:char(64);not null"`
	Code     string `gorm:"column:code;type:varchar(80);not null"`
	FailedAt int64  `gorm:"column:failed_at;type:bigint;not null"`
}

func (SendFailure) TableName() string { return "send_failures" }

func (f SendFailure) result() *messagepb.Commit {
	return &messagepb.Commit{Status: "FAILED", ClientMsgId: f.ClientID, FailureCode: f.Code}
}

// QueuedSend is an already authenticated Kafka command. The writer rechecks
// the policy before the transaction and supplies the result in PolicyError.
type QueuedSend struct {
	Context     context.Context
	Request     *messagepb.Send
	PolicyError error
	AcceptedAt  int64
}

// AppendQueued preserves partition order, including within a batch. A retryable
// failure aborts the batch. Even a revoked sender can replay an earlier durable
// outcome because the existing digest is checked before the new policy result.
func (s *Service) AppendQueued(ctx context.Context, entries []QueuedSend) error {
	if len(entries) == 0 || len(entries) > 64 {
		return p.Invalid
	}
	cid := entries[0].Request.GetConversationId()
	batch := make([]*appendCall, len(entries))
	for i, entry := range entries {
		if entry.Context == nil || entry.Request == nil || entry.Request.ConversationId != cid || !p.ValidID(p.UID(entry.Context)) {
			return p.Invalid
		}
		call, err := prepareAppend(entry.Context, entry.Request)
		if err != nil {
			return err
		}
		if err = entry.PolicyError; err != nil {
			// Unknown failures (including RPC/DB availability) are retried.
			switch p.Code(err) {
			case "NOT_MEMBER", "MUTED", "EPOCH_STALE", "MENTION_INVALID", "CONTACT_RESTRICTED",
				"GREETING_PENDING", "NOT_FOUND", "INVALID_ARGUMENT", "FORBIDDEN":
				call.rejection = p.Code(err)
			default:
				return err
			}
		}
		call.queued = true
		batch[i] = call
	}
	started := time.Now()
	err := s.persistAppends(ctx, cid, batch)
	p.Observe("write_queue_transaction", time.Since(started))
	if err != nil {
		p.Count("write_queue_rollback")
		return err
	}
	for i, call := range batch {
		switch {
		case call.err == p.Duplicate:
			// The immutable original digest is the durable conflict result.
			p.Count("write_queue_conflict")
		case call.err != nil:
			return call.err
		case call.replay:
			p.Count("write_queue_replay")
		default:
			if call.result.Status == "FAILED" {
				p.Count("write_queue_rejected")
			} else {
				p.Count("write_queue_committed")
			}
			p.Observe("write_queue_final", max(0, time.Since(time.UnixMilli(entries[i].AcceptedAt))))
		}
	}
	return nil
}
