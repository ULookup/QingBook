package events

import (
	"context"
	"strings"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
)

type Push struct {
	Friend friendpb.FriendClient
	Group  grouppb.GroupClient
	Bus    Bus
}

func (s *Push) audience(ctx context.Context, cid string) ([]string, error) {
	id := &commonpb.ConversationID{ConversationId: cid}
	var r *commonpb.IDs
	var err error
	if strings.HasPrefix(cid, "g-") {
		r, err = s.Group.ListMemberIDs(ctx, id)
	} else {
		r, err = s.Friend.ResolvePair(ctx, id)
	}
	if err != nil {
		return nil, err
	}
	return r.UserIds, nil
}

type target struct{ uid, kind, cid string }

const (
	fanoutLimit    = 4096
	groupThreshold = 128
)

// The online bus is allowed to multiplex plain timeline hints. Private
// notifications and control events always retain their per-user subjects.
type groupPublisher interface {
	publishGroup(groupHint) error
}

type groupHint struct {
	Hint  Hint     `json:"hint"`
	Users []string `json:"users"`
}

func eventHint(e p.Event) Hint {
	return Hint{Kind: e.Kind, CID: e.CID, Seq: e.Seq, Revision: e.Revision, Time: e.Time, Trace: e.Trace, Parent: e.Parent}
}

func (s *Push) Process(ctx context.Context, batch []p.Event) error {
	// Coalesce before expansion. Do not allocate a full 256 x 2,000 matrix
	// for a poll containing changes from many distinct large groups.
	heads := map[string]p.Event{}
	updates := make(map[target]Hint)
	var groups []groupHint
	var groupUsers int
	_, multiplex := s.Bus.(groupPublisher)
	degraded := false
	flush := func() error {
		if len(updates)+groupUsers == 0 {
			return nil
		}
		if !degraded {
			err := s.send(ctx, updates, groups...)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				degraded = true
			}
		}
		if degraded {
			p.Add("hint_degraded", len(updates)+groupUsers)
		}
		clear(updates)
		groups = nil
		groupUsers = 0
		return nil
	}
	add := func(e p.Event, users []string) error {
		h := eventHint(e)
		if multiplex && e.Kind == "conversation.changed" && strings.HasPrefix(e.CID, "g-") && len(users) >= groupThreshold {
			if len(updates)+groupUsers+len(users) > fanoutLimit {
				if err := flush(); err != nil {
					return err
				}
			}
			groups = append(groups, groupHint{Hint: h, Users: users})
			groupUsers += len(users)
			return nil
		}
		for _, uid := range users {
			k := target{uid, e.Kind, e.CID}
			if updates[k].Revision <= e.Revision {
				updates[k] = h
			}
			if len(updates)+groupUsers >= fanoutLimit {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, e := range batch {
		if e.Kind == "notification.requested" || e.Kind == "greeting.reported" {
			continue // The inbox emits its own hint only after durable projection.
		}
		if e.Kind == "conversation.changed" {
			if e.Seq > heads[e.CID].Seq {
				heads[e.CID] = e
			}
			continue
		}
		// A direct peer may refresh the receipt. Group reads never fan out
		// to all group members. An evicted member gets only an invalidation.
		users := e.Users
		if e.Kind == "receipt.changed" && strings.HasPrefix(e.CID, "d-") || e.Kind == "member.changed" || e.Kind == "activity.changed" || e.Kind == "album.changed" || e.Kind == "group_ai.changed" {
			members, err := s.audience(ctx, e.CID)
			if err != nil {
				return err
			}
			users = append(members, users...)
		}
		if err := add(e, users); err != nil {
			return err
		}
	}
	for cid, e := range heads {
		users, err := s.audience(ctx, cid)
		if err != nil {
			return err
		}
		if err = add(e, users); err != nil {
			return err
		}
	}
	return flush()
}

// Core NATS is deliberately lossy. Bound retry time for the whole poll so
// an outage never turns into an offline inbox or blocks durable projections.
func (s *Push) send(ctx context.Context, updates map[target]Hint, groups ...groupHint) error {
	var err error
	var retryUntil time.Time
	for attempt := 0; ; attempt++ {
		err = nil
		for k, h := range updates {
			err = s.Bus.Publish(k.uid, h)
			if err != nil {
				break
			}
			p.Count("nats_publish")
		}
		if err == nil && len(groups) > 0 {
			publisher := s.Bus.(groupPublisher)
			for _, group := range groups {
				if err = publisher.publishGroup(group); err != nil {
					break
				}
			}
		}
		if err == nil {
			flush, cancel := context.WithTimeout(ctx, time.Second)
			err = s.Bus.Flush(flush)
			cancel()
			if err == nil {
				return nil
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == errOffline {
			// A gateway may resubscribe before the publisher reconnects.
			// Allow one reconnect interval plus jitter for fresh hints only.
			// Old Kafka batches shouldn't each pay another reconnect wait.
			if retryUntil.IsZero() {
				var latest int64
				for _, h := range updates {
					latest = max(latest, h.Time)
				}
				for _, group := range groups {
					latest = max(latest, group.Hint.Time)
				}
				retryUntil = time.UnixMilli(min(latest, p.Now())).Add(2 * time.Second)
			}
			if left := time.Until(retryUntil); left > 0 {
				Pause(ctx, min(100*time.Millisecond, left))
				continue
			}
			return err
		}
		if attempt >= 2 {
			return err
		}
		Pause(ctx, time.Duration(50<<attempt)*time.Millisecond)
	}
}
