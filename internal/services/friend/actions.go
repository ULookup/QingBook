package friend

import (
	"context"
	"errors"
	"slices"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func (s *Service) request(ctx context.Context, r *friendpb.ContactRequest, greeting bool) (*friendpb.Contact, error) {
	if (greeting || r.Text != "") && !p.ValidText(r.Text, 300) || !slices.Contains([]string{"", "profile", "group", "space"}, r.Source) {
		return nil, p.Invalid
	}
	kind := "apply"
	if greeting {
		kind = "greet"
	}
	uid := p.UID(ctx)
	return s.change(ctx, r.UserId, kind, r.OperationId, r, func(tx *gorm.DB, x *pair) error {
		if x.blocked() {
			return p.Restricted
		}
		if greeting {
			if x.canSend() || x.Greeting.Status == rejected || x.Greeting.Status == expired {
				return p.Restricted
			}
			if x.Greeting.ID != "" {
				return nil
			}
			if x.Application.Status == pending && x.Application.From != uid {
				return greetingPending
			}
			enabled, e := policy(tx, r.UserId)
			if e != nil {
				return e
			}
			if !enabled {
				return p.Restricted
			}
		} else {
			if x.Friends || x.Application.Status == pending {
				return nil
			}
			if (x.Greeting.Status == pending || x.Greeting.Status == saving) && x.Greeting.From != uid {
				return greetingPending
			}
		}
		if r.Text != "" && !x.Direct {
			h := p.Hash([]byte(r.Text))
			if x.TextHash != "" && (x.TextHash != h || x.TextFrom != uid) {
				return p.Restricted
			}
			if x.TextHash == "" {
				x.TextHash = h
				x.TextFrom = uid
				x.Text = r.Text
			}
			if greeting {
				x.Text = r.Text
			}
		}
		if e := p.TakeQuota(tx, "send:"+uid, time.Minute, s.SenderLimit); e != nil {
			return e
		}
		if e := p.TakeQuota(tx, "receive:"+r.UserId, time.Minute, s.RecipientLimit); e != nil {
			return e
		}
		if greeting {
			x.Greeting = request{p.ID("hello"), uid, saving}
			x.Source = r.Source
			if x.Source == "" {
				x.Source = "profile"
			}
		} else {
			x.Application = request{p.ID("req"), uid, pending}
			// Once the recipient has granted direct chat, an application can
			// carry its own note. Never reuse the archived greeting as a note.
			if x.Direct {
				x.ApplicationText = r.Text
			}
		}
		return nil
	})
}

func (s *Service) SendGreeting(ctx context.Context, r *friendpb.ContactRequest) (*friendpb.Contact, error) {
	return s.request(ctx, r, true)
}

func (s *Service) ApplyFriend(ctx context.Context, r *friendpb.ContactRequest) (*friendpb.Contact, error) {
	return s.request(ctx, r, false)
}

func (s *Service) decide(ctx context.Context, r *friendpb.Decision, greeting bool) (*friendpb.Contact, error) {
	if !p.ValidID(r.Id) {
		return nil, p.Invalid
	}
	kind := "decide-friend"
	if greeting {
		kind = "decide-greeting"
	}
	return s.change(ctx, r.UserId, kind, r.OperationId, r, func(_ *gorm.DB, x *pair) error {
		if x.blocked() {
			return p.Restricted
		}
		q := &x.Application
		if greeting {
			q = &x.Greeting
		}
		if q.ID != r.Id {
			return p.Conflict
		}
		if r.Decision == "cancel" && !greeting && q.From == p.UID(ctx) {
			if q.Status == "cancelled" {
				return nil
			}
			if q.Status != pending {
				return p.Conflict
			}
			q.Status = "cancelled"
			x.ApplicationText = ""
			return nil
		}
		if q.From == p.UID(ctx) {
			return p.Forbidden
		}
		if x.Greeting.Status == saving {
			return greetingPending
		}
		if r.Decision == "restore" && greeting && q.Status == rejected {
			q.Status = accepted
			x.Direct = true
			return nil
		}
		if r.Decision == "accept" && q.Status == accepted || r.Decision == "reject" && q.Status == rejected {
			return nil
		}
		if q.Status != pending {
			return p.Conflict
		}
		if !greeting {
			x.ApplicationText = ""
		}
		switch r.Decision {
		case "accept":
			q.Status = accepted
			x.History = true
			if greeting {
				x.Direct = true
			} else {
				x.Friends = true
				if x.Greeting.Status == pending {
					x.Greeting.Status = accepted
				}
			}
			x.Text = ""
		case "reject":
			q.Status = rejected
		default:
			return p.Invalid
		}
		return nil
	})
}

func (s *Service) DecideGreeting(ctx context.Context, r *friendpb.Decision) (*friendpb.Contact, error) {
	return s.decide(ctx, r, true)
}

func (s *Service) DecideFriend(ctx context.Context, r *friendpb.Decision) (*friendpb.Contact, error) {
	return s.decide(ctx, r, false)
}

func (s *Service) ChangeContact(ctx context.Context, r *friendpb.ContactAction) (*friendpb.Contact, error) {
	return s.change(ctx, r.UserId, "contact", r.OperationId, r, func(_ *gorm.DB, x *pair) error {
		if r.ExpectedVersion != x.version {
			return p.Conflict
		}
		block := &x.BlockLo
		if p.UID(ctx) == x.hi {
			block = &x.BlockHi
		}
		switch r.Action {
		case "block":
			*block = true
		case "unblock":
			*block = false
			return nil
		case "delete_friend":
			if !x.Friends {
				return p.Conflict
			}
		case "close":
			if x.Friends || !x.Direct {
				return p.Conflict
			}
		default:
			return p.Invalid
		}
		x.Friends = false
		x.Direct = false
		x.Text = ""
		x.ApplicationText = ""
		if x.Application.ID != "" {
			x.Application.Status = expired
		}
		if x.Greeting.ID != "" {
			x.Greeting.Status = expired
		}
		return nil
	})
}

func policy(q *gorm.DB, uid string) (bool, error) {
	var row ContactPolicy
	err := q.Where(p.Fields{"uid": uid}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return true, nil
	}
	return row.Enabled, err
}

func (s *Service) GetGreetingPolicy(ctx context.Context, _ *commonpb.Empty) (*friendpb.GreetingPolicy, error) {
	enabled, err := policy(s.DB.WithContext(ctx), p.UID(ctx))
	return &friendpb.GreetingPolicy{Enabled: enabled}, err
}

func (s *Service) SetGreetingPolicy(ctx context.Context, r *friendpb.GreetingPolicy) (*friendpb.GreetingPolicy, error) {
	uid := p.UID(ctx)
	return r, s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, &ContactPolicy{UID: uid}); err != nil {
			return err
		}
		if err := tx.Model(&ContactPolicy{}).Where(p.Fields{"uid": uid}).Update("enabled", r.Enabled).Error; err != nil {
			return err
		}
		return p.Emit(ctx, tx, p.Event{Kind: "contact.changed", Key: uid, Version: p.Now(), Users: []string{uid}})
	})
}

func (s *Service) ReportGreeting(ctx context.Context, r *friendpb.Report) (*commonpb.Empty, error) {
	if !p.ValidText(r.Reason, 500) || !p.ValidID(r.GreetingId) {
		return nil, p.Invalid
	}
	v, e := s.GetContact(ctx, &commonpb.UserID{UserId: r.UserId})
	if e != nil {
		return nil, e
	}
	if v.GreetingId != r.GreetingId || v.GreetingFrom == p.UID(ctx) || v.GreetingMessageId == "" {
		return nil, p.Forbidden
	}
	e = s.DB.Write(ctx, func(tx *gorm.DB) error {
		now := p.Now()
		err := tx.Create(&GreetingReport{GreetingID: r.GreetingId, Reporter: p.UID(ctx), Reason: r.Reason, ReportedAt: now}).Error
		if p.Unique(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return s.enqueueReport(ctx, tx, r.GreetingId, p.UID(ctx), r.UserId, now)
	})
	return &commonpb.Empty{}, e
}

// GreetingEvidence resolves only a greeting already reported by this recipient.
// The moderation service has no general timeline or message-store permission.
func (s *Service) GreetingEvidence(ctx context.Context, r *friendpb.Report) (*friendpb.Evidence, error) {
	var row GreetingReport
	err := s.DB.WithContext(ctx).Select("reason").Where(p.Fields{"greeting_id": r.GreetingId, "reporter": p.UID(ctx)}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	contact, err := s.GetContact(ctx, &commonpb.UserID{UserId: r.UserId})
	if err != nil {
		return nil, err
	}
	if contact.GreetingId != r.GreetingId || contact.GreetingFrom != r.UserId || contact.GreetingMessageId == "" {
		return nil, p.Forbidden
	}
	out := &friendpb.Evidence{Reason: row.Reason, AuthorId: r.UserId}
	items, err := s.Store.ReadTargets(ctx, &messagepb.Targets{ConversationId: contact.ConversationId, MessageIds: []string{contact.GreetingMessageId}})
	if err != nil {
		return nil, err
	}
	if len(items.Messages) == 1 && items.Messages[0].Type == "greeting" && items.Messages[0].SenderId == r.UserId {
		out.Text = items.Messages[0].Text
	}
	return out, nil
}
