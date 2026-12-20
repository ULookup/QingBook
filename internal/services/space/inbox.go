package space

import (
	"context"
	"slices"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	grouppb "qingbook/internal/services/group/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func (s *Service) addNotice(ctx context.Context, tx *gorm.DB, id, uid, kind, actor, ref, comment string, at, version int64) error {
	if uid == actor {
		return nil
	}
	if actor != "" {
		var muted int64
		if err := tx.Model(&NotificationMute{}).Where(p.Fields{"uid": uid, "actor": actor}).Count(&muted).Error; err != nil {
			return err
		}
		if muted != 0 {
			return nil
		}
	}
	err := tx.Create(&Notification{NoticeID: id, UID: uid, NoticeKind: kind, Actor: actor, RefID: ref, CommentID: comment, CreatedAt: at, Version: version}).Error
	if p.Unique(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "notification.changed", Key: uid, Users: []string{uid}})
}

// Space interactions and their inbox items commit together. Each recipient
// gets at most one notification even when a reply also mentions them.
func (s *Service) notify(ctx context.Context, tx *gorm.DB, post, comment string, recipients map[string]string) error {
	for uid, kind := range recipients {
		if err := s.addNotice(ctx, tx, p.ID("nt"), uid, kind, p.UID(ctx), post, comment, p.Now(), 0); err != nil {
			return err
		}
	}
	return nil
}

// Project runs in its own durable consumer group. The source event ID and
// recipient form the inbox key, so Kafka redelivery cannot reset read state.
func (s *Service) Project(ctx context.Context, e p.Event) error {
	if len(e.Users) == 0 {
		return nil
	}
	if e.Kind == "greeting.reported" {
		return p.InsertOnce(s.DB.WithContext(ctx), &ContentReport{ReportID: e.ID, Reporter: e.Users[0], TargetType: "greeting",
			TargetID: e.Reference, TargetVersion: 1, TargetAuthor: e.Actor, ReportedAt: e.Time})
	}
	if e.Kind != "notification.requested" && !(e.Kind == "contact.changed" && e.Notice == "friend_request") {
		return nil
	}
	// Only reminders require a second audience check. Do it before opening
	// the inbox transaction, and let the consumer retry on dependency errors.
	if e.Notice == "announcement_ack" && e.Change == "announcement_nudge" {
		pending, err := s.Group.FilterAnnouncementNudges(ctx, &grouppb.AnnouncementNudgeBatch{
			ConversationId: e.Reference, Version: e.Version, UserIds: e.Users,
		})
		if err != nil {
			return err
		}
		e.Users = pending.UserIds
		if len(e.Users) == 0 {
			return nil
		}
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		if e.Notice == "friend_request" {
			for _, uid := range e.Users {
				if uid != e.Actor {
					return s.addNotice(ctx, tx, e.ID, uid, e.Notice, e.Actor, e.Reference, "", e.Time, e.Version)
				}
			}
			return nil
		}
		for users := range slices.Chunk(e.Users, 200) {
			batch := make([]Notification, 0, len(users))
			for _, uid := range users {
				batch = append(batch, Notification{NoticeID: e.ID, UID: uid, NoticeKind: e.Notice, RefID: e.Reference, CreatedAt: e.Time, Version: e.Version})
			}
			res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&batch)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected > 0 {
				if err := p.Emit(ctx, tx, p.Event{Kind: "notification.changed", Key: e.Key, Users: users}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Service) ListNotifications(ctx context.Context, r *spacepb.NotificationQuery) (*spacepb.Notifications, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 {
		return nil, p.Invalid
	}
	db := s.DB.WithContext(ctx)
	owner := p.Fields{"uid": p.UID(ctx)}
	mutes := db.Model(&NotificationMute{}).Select("actor").Where(owner)
	q := db.Where(owner).Not(field.ContainsSubQuery([]field.Expr{field.NewString("", "actor")}, mutes))
	if r.UnreadOnly {
		q = q.Where(p.Fields{"seen": false})
	}
	if at != 0 {
		q = q.Where(p.Before("created_at", at, "notice_id", id))
	}
	limit := p.Limit(r.Limit)
	var rows []Notification
	err = q.Order(p.Desc("created_at")).Order(p.Desc("notice_id")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(spacepb.Notifications)
	var actors, posts, comments []string
	acks := new(grouppb.AnnouncementRefs)
	personal := new(conversationpb.ReminderRefs)
	refs := new(calendarpb.NoticeRefs)
	for _, row := range rows {
		if len(out.Notifications) == limit {
			n := out.Notifications[limit-1]
			out.Next = p.Cursor(n.CreatedAt, n.NotificationId)
			break
		}
		n := &spacepb.Notification{NotificationId: row.NoticeID, Kind: row.NoticeKind, ActorId: row.Actor, CommentId: row.CommentID,
			CreatedAt: row.CreatedAt, Version: row.Version, Read: row.Seen}
		ref := row.RefID
		if n.ActorId != "" {
			actors = append(actors, n.ActorId)
		}
		switch n.Kind {
		case "announcement_ack":
			n.ConversationId = ref
			acks.Items = append(acks.Items, &grouppb.AnnouncementRef{ConversationId: ref, Version: row.Version, NotificationId: row.NoticeID})
		case "later_reminder", "thread_reply":
			personal.Items = append(personal.Items, &conversationpb.ReminderRef{ItemId: ref, Version: row.Version, NotificationId: row.NoticeID})
		case "seat_offer":
			n.OfferId = ref
			refs.Items = append(refs.Items, n)
		case "activity_updated", "activity_cancelled", "activity_rescheduled", "reminder":
			n.ScheduleId = ref
			refs.Items = append(refs.Items, n)
		case "report_resolved":
			n.ReportId = ref
		case "friend_request":
			n.ApplicationId = ref
		default:
			n.PostId = ref
			posts = append(posts, ref)
			if n.CommentId != "" {
				comments = append(comments, n.CommentId)
			}
		}
		out.Notifications = append(out.Notifications, n)
	}
	rel, err := s.relations(ctx, actors)
	if err != nil {
		return nil, err
	}
	visible, _, err := s.visible(ctx, posts)
	if err != nil {
		return nil, err
	}
	var available []string
	if len(comments) > 0 {
		err = db.Model(&Comment{}).Where(p.Fields{"deleted": false, "comment_id": comments}).Pluck("comment_id", &available).Error
		if err != nil {
			return nil, err
		}
	}
	var calendar *calendarpb.NoticeAccess
	if len(refs.Items) > 0 {
		calendar, err = s.Calendar.CheckNotices(ctx, refs)
		if err != nil {
			return nil, err
		}
	}
	offers := map[string]*calendarpb.SeatOfferLink{}
	for _, link := range calendar.GetOfferLinks() {
		offers[link.NotificationId] = link
	}
	var allowed *grouppb.AnnouncementAccess
	if len(acks.Items) > 0 {
		allowed, err = s.Group.CheckAnnouncementNotices(ctx, acks)
		if err != nil {
			return nil, err
		}
	}
	links := map[string]*conversationpb.ReminderLink{}
	if len(personal.Items) > 0 {
		ok, e := s.Conversation.CheckReminderLinks(ctx, personal)
		if e != nil {
			return nil, e
		}
		for _, v := range ok.Links {
			links[v.NotificationId] = v
		}
	}
	for i, n := range out.Notifications {
		offer := offers[n.NotificationId]
		if offer != nil {
			n.ScheduleId, n.ConversationId, n.MembershipEpoch = offer.ActivityId, offer.ConversationId, offer.MembershipEpoch
			n.OfferId, n.ExpiresAt = offer.OfferId, offer.ExpiresAt
		}
		link := links[n.NotificationId]
		if link != nil {
			n.ConversationId, n.MembershipEpoch, n.MessageId, n.LaterItemId = link.ConversationId, link.MembershipEpoch, link.MessageId, link.ItemId
		}
		if n.Kind == "seat_offer" && offer == nil ||
			(n.Kind == "thread_reply" || n.Kind == "later_reminder") && link == nil ||
			n.Kind == "announcement_ack" && !slices.Contains(allowed.GetVisibleIds(), n.NotificationId) ||
			rel.restricted[n.ActorId] || n.PostId != "" && visible[n.PostId] == nil ||
			n.CommentId != "" && !slices.Contains(available, n.CommentId) ||
			n.ScheduleId != "" && !slices.Contains(calendar.GetVisibleIds(), n.NotificationId) {
			out.Notifications[i] = &spacepb.Notification{NotificationId: n.NotificationId, Kind: n.Kind, Read: n.Read, CreatedAt: n.CreatedAt, Unavailable: true}
		}
	}
	return out, nil
}

func (s *Service) MarkNotificationsRead(ctx context.Context, r *spacepb.ReadNotifications) (*commonpb.Empty, error) {
	if len(r.NotificationIds) == 0 || len(r.NotificationIds) > 100 {
		return nil, p.Invalid
	}
	for _, id := range r.NotificationIds {
		if !p.ValidID(id) {
			return nil, p.Invalid
		}
	}
	uid := p.UID(ctx)
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		res := tx.Model(&Notification{}).Where(p.Fields{"uid": uid, "seen": false, "notice_id": r.NotificationIds}).Update("seen", true)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		return p.Emit(ctx, tx, p.Event{Kind: "notification.changed", Key: uid, Users: []string{uid}})
	})
}

func (s *Service) SetNotificationMute(ctx context.Context, r *spacepb.NotificationMute) (*commonpb.Empty, error) {
	uid := p.UID(ctx)
	if !p.ValidID(r.UserId) || r.UserId == uid {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "mute", r.OperationId, r, &commonpb.Empty{}, func() error {
			mute := NotificationMute{UID: uid, Actor: r.UserId}
			if r.Muted {
				if err := p.InsertOnce(tx, &mute); err != nil {
					return err
				}
			} else if err := tx.Delete(&mute).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "notification.changed", Key: uid, Users: []string{uid}})
		})
	})
}
func (s *Service) ListNotificationMutes(ctx context.Context, _ *commonpb.Empty) (*commonpb.IDs, error) {
	var ids []string
	err := s.DB.WithContext(ctx).Model(&NotificationMute{}).Where(p.Fields{"uid": p.UID(ctx)}).Order(p.Asc("actor")).Pluck("actor", &ids).Error
	return &commonpb.IDs{UserIds: ids}, err
}
