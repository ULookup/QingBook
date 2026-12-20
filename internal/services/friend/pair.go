package friend

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	friendpb "qingbook/internal/services/friend/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

type Service struct {
	friendpb.UnimplementedFriendServer
	DB                          *p.DB
	Auth                        authpb.AuthClient
	Store                       messagestorepb.MessageStoreClient
	SenderLimit, RecipientLimit int
}

const (
	pending  = "pending"
	saving   = "saving"
	accepted = "accepted"
	rejected = "rejected"
	expired  = "expired"
)

var greetingPending = status.Error(codes.FailedPrecondition, "GREETING_PENDING")

type (
	request struct{ ID, From, Status string }
	state   struct {
		Friends, Direct, History          bool
		DirectGeneration, BlockGeneration int64
		BlockLo, BlockHi                  bool
		Greeting, Application             request
		GreetingMessage, Source           string
		Text, TextHash, TextFrom          string
		ApplicationText                   string
	}
)

type pair struct {
	lo, hi, cid string
	version     int64
	state
}

func sorted(a, b string) (string, string) { return min(a, b), max(a, b) }
func (x *pair) other(uid string) string {
	if x.lo == uid {
		return x.hi
	}
	return x.lo
}
func (x *pair) blocked() bool { return x.BlockLo || x.BlockHi }
func (x *pair) canSend() bool { return !x.blocked() && (x.Friends || x.Direct) }
func (x *pair) view(uid string) *friendpb.Contact {
	v := &friendpb.Contact{
		UserId: x.other(uid), Version: x.version, Friends: x.Friends, DirectAllowed: x.canSend(), BlockedByMe: x.lo == uid && x.BlockLo || x.hi == uid && x.BlockHi,
		GreetingId: x.Greeting.ID, GreetingFrom: x.Greeting.From, GreetingStatus: x.Greeting.Status, GreetingMessageId: x.GreetingMessage,
		ApplicationId: x.Application.ID, ApplicationFrom: x.Application.From, ApplicationStatus: x.Application.Status, Source: x.Source,
	}
	if x.History {
		v.ConversationId = x.cid
	}
	// Once stored, the only path to greeting text is filtered history.
	if x.Application.Status == pending {
		if x.Direct {
			v.Verification = x.ApplicationText
		} else if x.Greeting.ID == "" && x.TextFrom == x.Application.From {
			v.Verification = x.Text
		}
	}
	return v
}

func (x *pair) grant(uid string) *commonpb.Grant {
	return &commonpb.Grant{ConversationId: x.cid, PeerId: x.other(uid), DirectGeneration: x.DirectGeneration, CanSend: x.canSend(), MemberVersion: x.version, Pending: x.Greeting.Status == pending}
}

func (row ContactPair) decode() (*pair, error) {
	x := &pair{lo: row.Lo, hi: row.Hi, cid: row.CID, version: row.Version}
	return x, json.Unmarshal(row.State, &x.state)
}

func load(q *gorm.DB) (*pair, error) {
	var row ContactPair
	if err := q.Take(&row).Error; err != nil {
		return nil, err
	}
	return row.decode()
}

func (s *Service) lock(ctx context.Context, tx *gorm.DB, peer string) (*pair, error) {
	lo, hi := sorted(p.UID(ctx), peer)
	if err := p.InsertOnce(tx, &ContactPair{Lo: lo, Hi: hi, CID: p.ID("d"), State: []byte("{}")}); err != nil {
		return nil, err
	}
	return load(p.Lock(tx).Where(p.Fields{"lo": lo, "hi": hi}))
}

func (x *pair) save(ctx context.Context, tx *gorm.DB, newApplication bool) error {
	data, err := json.Marshal(x.state)
	if err != nil {
		return err
	}
	x.version++
	err = tx.Model(&ContactPair{}).Where(p.Fields{"cid": x.cid}).
		Updates(p.Fields{"state": data, "version": x.version, "pending_save": x.Greeting.Status == saving}).Error
	if err != nil {
		return err
	}
	e := p.Event{Kind: "contact.changed", CID: x.cid, Version: x.version, Users: []string{x.lo, x.hi}}
	if newApplication {
		e.Notice, e.Actor, e.Reference = "friend_request", x.Application.From, x.Application.ID
	}
	return p.Emit(ctx, tx, e)
}

func (s *Service) GetContact(ctx context.Context, r *commonpb.UserID) (*friendpb.Contact, error) {
	if r.UserId == p.UID(ctx) {
		return nil, p.Invalid
	}
	accountErr := account.Exists(ctx, s.Auth, r.UserId)
	if accountErr != nil && !errors.Is(accountErr, p.Missing) {
		return nil, accountErr
	}
	lo, hi := sorted(p.UID(ctx), r.UserId)
	x, err := load(s.DB.WithContext(ctx).Where(p.Fields{"lo": lo, "hi": hi}))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if accountErr != nil {
			return nil, accountErr
		}
		return &friendpb.Contact{UserId: r.UserId}, nil
	}
	if err != nil {
		return nil, err
	}
	v := x.view(p.UID(ctx))
	v.DirectAllowed = v.DirectAllowed && accountErr == nil
	return v, nil
}

// An unavailable peer must not prevent the caller from revoking a previous
// authorization or dismissing a pending request.
func withdrawal(r proto.Message) bool {
	switch v := r.(type) {
	case *friendpb.ContactAction:
		return v.Action == "block" || v.Action == "unblock" || v.Action == "delete_friend" || v.Action == "close"
	case *friendpb.Decision:
		return v.Decision == "cancel" || v.Decision == "reject"
	}
	return false
}

func (s *Service) change(ctx context.Context, peer, kind, id string, r proto.Message, fn func(*gorm.DB, *pair) error) (*friendpb.Contact, error) {
	if peer == p.UID(ctx) || !p.ValidID(id) {
		return nil, p.Invalid
	}
	accountErr := account.Contactable(ctx, s.Auth, peer)
	if accountErr != nil && !(errors.Is(accountErr, p.Restricted) && withdrawal(r)) {
		return nil, accountErr
	}
	var x *pair
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		var err error
		x, err = s.lock(ctx, tx, peer)
		if err != nil {
			return err
		}
		if accountErr != nil && x.version == 0 {
			return accountErr
		}
		return s.DB.Command(ctx, tx, kind, id, r, &commonpb.Empty{}, func() error {
			before := x.state
			if err := fn(tx, x); err != nil {
				return err
			}
			if x.state == before {
				return nil
			}
			if (!before.BlockHi && x.BlockHi) || (!before.BlockLo && x.BlockLo) {
				x.BlockGeneration++
			}
			if (before.Friends || before.Direct) && !x.canSend() {
				x.DirectGeneration++
				for _, owner := range []string{x.lo, x.hi} {
					if err := clearLabel(tx, owner, x.other(owner)); err != nil {
						return err
					}
				}
			}
			return x.save(ctx, tx, before.Application.ID != x.Application.ID && x.Application.Status == pending)
		})
	})
	if err != nil {
		return nil, err
	}
	if x.Greeting.Status == saving {
		// Leave time to return the durable "saving" state when storage is
		// unreachable. The worker owns eventual completion.
		budget := 800 * time.Millisecond
		if until, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(until)/2)
		}
		attempt, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		if err = s.persist(attempt, x); err != nil {
			p.Count("greeting_retry_pending")
		}
	}
	v := x.view(p.UID(ctx))
	v.DirectAllowed = v.DirectAllowed && accountErr == nil
	return v, nil
}

// Sending the greeting is an outbox-like job on contact_pairs. A crash after
// Append but before marking it pending is safe because the greeting ID is stable.
func (s *Service) persist(ctx context.Context, x *pair) error {
	i := p.Who(ctx)
	i.UID = x.Greeting.From
	commit, err := s.Store.Append(p.WithIdentity(ctx, i), &messagepb.Send{ConversationId: x.cid, ClientMsgId: x.Greeting.ID, Type: "greeting", Text: x.Text})
	if err != nil {
		return err
	}
	var saved *pair
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		var e error
		saved, e = load(p.Lock(tx).Where(p.Fields{"cid": x.cid}))
		if e != nil {
			return e
		}
		if saved.Greeting.Status != saving {
			return nil
		}
		saved.Greeting.Status = pending
		saved.History = true
		saved.GreetingMessage = commit.MessageId
		saved.Text = ""
		return saved.save(ctx, tx, false)
	})
	if err == nil {
		*x = *saved
	}
	return err
}

func (s *Service) RecoverGreetings(ctx context.Context) error {
	var rows []ContactPair
	if err := s.DB.WithContext(ctx).Where(p.Fields{"pending_save": true}).Order(p.Asc("cid")).Limit(50).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		x, err := row.decode()
		if err != nil {
			return err
		}
		if x.Greeting.Status == saving {
			task, cancel := context.WithTimeout(ctx, 3*time.Second)
			err = s.persist(task, x)
			cancel()
			if err != nil {
				return err
			}
		}
	}
	return nil
}
