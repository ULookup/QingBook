package message

import (
	"context"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// QueuedCheck carries only the sender identity and request reconstructed by
// the writer. The grant is always re-read, never trusted from the producer.
type QueuedCheck struct {
	Context context.Context
	Request *messagepb.Send
	Err     error
}

// CheckQueued verifies the active accounts once per database batch. Grants
// never survive a commit, retry or change of user, epoch, mention or quote.
func (s *Service) CheckQueued(batch []QueuedCheck, timeout time.Duration) error {
	if len(batch) == 0 || len(batch) > 64 {
		return p.Invalid
	}
	var ids []string
	for _, item := range batch {
		if item.Context == nil || !p.ValidID(p.UID(item.Context)) {
			return p.Invalid
		}
		if uid := p.UID(item.Context); !slices.Contains(ids, uid) {
			ids = append(ids, uid)
		}
	}
	type grantKey struct {
		uid, cid string
		epoch    int64
	}
	ordinary := make(map[grantKey]int)
	duplicates := make(map[int]int)
	groups := make(map[string][]int)
	var individual, valid []int
	for i := range batch {
		item := &batch[i]
		if item.Err = validateSend(item.Request, true); item.Err != nil {
			continue
		}
		valid = append(valid, i)
		uid := p.UID(item.Context)
		r := item.Request
		// Mentions and quotes require their own target and visibility checks.
		if r.ReplyTo == "" && len(r.MentionIds) == 0 {
			key := grantKey{uid, r.ConversationId, r.MembershipEpoch}
			if original, ok := ordinary[key]; ok {
				duplicates[i] = original
				continue
			}
			ordinary[key] = i
			if strings.HasPrefix(r.ConversationId, "g-") {
				groups[r.ConversationId] = append(groups[r.ConversationId], i)
				continue
			}
		}
		individual = append(individual, i)
	}

	// The account and scope lookups are independent, read-only checks.
	// Wait for both before returning any allow decision to the writer.
	var active *commonpb.IDs
	checks, work := errgroup.WithContext(batch[0].Context)
	checks.SetLimit(4)
	// Keep each command's source identity and trace while allowing a failed
	// dependency to stop the rest of the batch, including queued mentions.
	scoped := func(parent context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithTimeout(parent, timeout)
		stop := context.AfterFunc(work, cancel)
		return ctx, func() { stop(); cancel() }
	}
	checks.Go(func() error {
		ctx, cancel := context.WithTimeout(work, timeout)
		defer cancel()
		var err error
		active, err = s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: ids, RequireKnown: true})
		if err == nil && active == nil {
			return p.Unavailable
		}
		return err
	})
	for cid, indexes := range groups {
		if work.Err() != nil {
			break
		}
		checks.Go(func() error {
			if work.Err() != nil {
				return work.Err()
			}
			ctx, cancel := scoped(batch[indexes[0]].Context)
			defer cancel()
			return s.checkGroupBatch(ctx, cid, batch, indexes)
		})
	}
	for _, i := range individual {
		if work.Err() != nil {
			break
		}
		checks.Go(func() error {
			if work.Err() != nil {
				return work.Err()
			}
			item := &batch[i]
			call, cancel := scoped(item.Context)
			defer cancel()
			item.Err = s.authorize(call, item.Request)
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return err
	}
	if err := batch[0].Context.Err(); err != nil {
		return err
	}
	p.Add("write_queue_authorization_checks", len(groups)+len(individual))
	for i, original := range duplicates {
		batch[i].Err = batch[original].Err
	}
	for _, i := range valid {
		if !slices.Contains(active.UserIds, p.UID(batch[i].Context)) {
			batch[i].Err = p.Missing
		}
	}
	return nil
}

// Match the response to both the original sender and the membership epoch.
// Incomplete or unrecognized decisions are retryable and never advance offsets.
func (s *Service) checkGroupBatch(ctx context.Context, cid string, batch []QueuedCheck, indexes []int) error {
	request := &grouppb.SendAccessBatch{ConversationId: cid}
	for _, i := range indexes {
		request.Senders = append(request.Senders, &grouppb.SendAccess{
			UserId: p.UID(batch[i].Context), MembershipEpoch: batch[i].Request.MembershipEpoch,
		})
	}
	reply, err := s.Group.BatchCheckGroupAccess(ctx, request)
	if err != nil {
		return err
	}
	if reply.GetConversationId() != cid || len(reply.GetDecisions()) != len(indexes) {
		return p.Unavailable
	}
	for pos, i := range indexes {
		decision := reply.Decisions[pos]
		sender := decision.GetSender()
		if sender.GetUserId() != p.UID(batch[i].Context) || sender.GetMembershipEpoch() != batch[i].Request.MembershipEpoch {
			return p.Unavailable
		}
		switch decision.Result {
		case grouppb.SendDecision_ALLOW:
		case grouppb.SendDecision_MUTED:
			batch[i].Err = status.Error(codes.PermissionDenied, "MUTED")
		case grouppb.SendDecision_NOT_MEMBER:
			batch[i].Err = p.NotMember
		case grouppb.SendDecision_EPOCH_STALE:
			batch[i].Err = p.Stale
		default:
			return p.Unavailable
		}
	}
	return nil
}
