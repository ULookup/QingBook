package friend

import (
	"context"
	"errors"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
)

// The read-only preview and the locked writer use the same eligibility
// rules. The first verification text is shared with friend applications.
func (x *pair) canGreet(tx *gorm.DB, uid, peer string) error {
	if x.blocked() || x.canSend() || x.Greeting.Status == rejected || x.Greeting.Status == expired {
		return p.Restricted
	}
	if x.Greeting.ID != "" {
		return nil
	}
	if x.Application.Status == pending && x.Application.From != uid {
		return greetingPending
	}
	enabled, err := policy(tx, peer)
	if err != nil {
		return err
	}
	if !enabled {
		return p.Restricted
	}
	return nil
}

// CheckGreeting never creates a pair, reserves quota or returns verification
// text. SendGreeting repeats the checks and charges quota on actual delivery.
func (s *Service) CheckGreeting(ctx context.Context, r *commonpb.UserID) (*friendpb.GreetingCheck, error) {
	uid, peer := p.UID(ctx), r.UserId
	if uid == peer {
		return nil, p.Restricted
	}
	if err := account.Contactable(ctx, s.Auth, peer); err != nil {
		return nil, err
	}
	q := s.DB.WithContext(ctx)
	lo, hi := sorted(uid, peer)
	x, err := load(q.Where(p.Fields{"lo": lo, "hi": hi}))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		x = &pair{lo: lo, hi: hi}
	} else if err != nil {
		return nil, err
	}
	if err = x.canGreet(q, uid, peer); err != nil {
		if err == greetingPending {
			return nil, p.Restricted
		}
		return nil, err
	}
	out := &friendpb.GreetingCheck{Version: x.version}
	if x.Greeting.ID != "" || x.TextHash != "" {
		out.Existing = x.view(uid)
		out.Existing.Verification = ""
		return out, nil
	}
	sender, recipient := p.Hash([]byte("send:"+uid)), p.Hash([]byte("receive:"+peer))
	var quotas []p.Quota
	if err = q.Where(p.Fields{"bucket": []string{sender, recipient}}).Where(p.Gt("until_ms", p.Now())).Find(&quotas).Error; err != nil {
		return nil, err
	}
	for _, bucket := range quotas {
		if bucket.Bucket == sender && int(bucket.Used) >= s.SenderLimit || bucket.Bucket == recipient && int(bucket.Used) >= s.RecipientLimit {
			return nil, p.Restricted
		}
	}
	return out, nil
}
