package calendar

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
	msg "qingbook/internal/services/message/proto"
)

type MeetupRecord struct {
	MeetupID                  string `gorm:"type:varchar(80);primaryKey"`
	CID, Initiator, Recipient string `gorm:"type:varchar(80)"`
	Generation, Version       int64
	State                     string `gorm:"type:varchar(24);index:ix_meetup_publish"`
	RetryAt                   int64  `gorm:"index:ix_meetup_publish"`
	CardMID                   string `gorm:"column:card_mid;type:varchar(80)"`
	Details                   []byte `gorm:"type:blob"`
}

type MeetupCopy struct {
	MeetupID string `gorm:"type:varchar(80);primaryKey"`
	UID      string `gorm:"type:varchar(80);primaryKey"`
	EntryID  string `gorm:"type:varchar(80)"`
}

func init() { Models = append(Models, &MeetupRecord{}, &MeetupCopy{}) }

func getMeeting(db *gorm.DB, id string) (*MeetupRecord, *pb.Meetup, error) {
	if !p.ValidID(id) {
		return nil, nil, p.Invalid
	}
	var row MeetupRecord
	if err := db.Where(p.Fields{"meetup_id": id}).Limit(1).Find(&row).Error; err != nil {
		return nil, nil, err
	}
	if row.Version == 0 {
		return nil, nil, p.Missing
	}
	m := new(pb.Meetup)
	if err := proto.Unmarshal(row.Details, m); err != nil {
		return nil, nil, err
	}
	m.Version, m.Status, m.CardMessageId = row.Version, row.State, row.CardMID
	if m.Status == "open" && p.Now() >= m.Deadline || m.Status == "selected" && p.Now() >= m.Slots[m.SelectedSlot-1].StartTime {
		m.Status = "expired"
	}
	return &row, m, nil
}

func (s *Service) CreateMeetup(ctx context.Context, r *pb.MeetupCreate) (*pb.Meetup, error) {
	if !strings.HasPrefix(r.ConversationId, "d-") || !p.ValidText(r.Title, 120) || len(r.Slots) < 2 || len(r.Slots) > 5 || r.Deadline <= 0 {
		return nil, p.Invalid
	}
	seen := map[int64]bool{}
	for _, v := range r.Slots {
		if v == nil || v.StartTime <= r.Deadline || seen[v.StartTime] || schedule.ValidateAppointment(&pb.Appointment{Title: r.Title, StartTime: v.StartTime, EndTime: v.EndTime, TimeZone: v.TimeZone}) != nil {
			return nil, p.Invalid
		}
		seen[v.StartTime] = true
	}
	grant, err := s.Friend.CheckDirectAccess(ctx, &commonpb.AccessQuery{ConversationId: r.ConversationId, Action: "send"})
	if err != nil {
		return nil, err
	}
	ref := new(pb.MeetupID)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "meetup_create", r.OperationId, r, ref, func() error {
			if p.Now() >= r.Deadline {
				return closed
			}
			ref.MeetupId = p.ID("meet")
			m := &pb.Meetup{MeetupId: ref.MeetupId, Title: r.Title, InitiatorId: p.UID(ctx), Slots: r.Slots, Deadline: r.Deadline}
			data, e := proto.Marshal(m)
			if e != nil {
				return e
			}
			return tx.Create(&MeetupRecord{MeetupID: m.MeetupId, Initiator: m.InitiatorId, Recipient: grant.PeerId, CID: grant.ConversationId, Generation: grant.DirectGeneration, Version: 1, State: "publishing", Details: data}).Error
		})
	})
	if err != nil {
		return nil, err
	}
	if err = s.publishMeeting(ctx, ref.MeetupId); err != nil {
		return nil, err
	}
	return s.GetMeetup(ctx, ref)
}

func (s *Service) publishMeeting(ctx context.Context, id string) error {
	row, m, err := getMeeting(s.DB.WithContext(ctx), id)
	if err != nil || row.State != "publishing" {
		return err
	}
	key := p.Fields{"meetup_id": id, "state": "publishing"}
	lease := p.Now() + 15000
	res := s.DB.WithContext(ctx).Model(&MeetupRecord{}).Where(key).Where(p.Lte("retry_at", p.Now())).Update("retry_at", lease)
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	who := p.Who(ctx)
	who.UID = row.Initiator
	task, cancel := context.WithTimeout(p.WithIdentity(ctx, who), 2*time.Second)
	defer cancel()
	state, mid := "failed", ""
	if m.Deadline > p.Now() {
		c, e := s.Message.PublishMeetupCard(task, &msg.MeetupCard{ConversationId: row.CID, MeetupId: id, DirectGeneration: row.Generation})
		if e != nil {
			switch p.Code(e) {
			case "NOT_FOUND", "FORBIDDEN", "CONTACT_RESTRICTED", "ACCOUNT_UNAVAILABLE", "GREETING_PENDING":
			default:
				return nil
			}
		} else {
			state, mid = "open", c.MessageId
		}
	}
	key["retry_at"] = lease
	return s.DB.WithContext(ctx).Model(&MeetupRecord{}).Where(key).Updates(p.Fields{"state": state, "card_mid": mid}).Error
}

func (s *Service) RecoverMeetups(ctx context.Context) error {
	var ids []string
	if err := s.DB.WithContext(ctx).Model(&MeetupRecord{}).Where(p.Fields{"state": "publishing"}).Where(p.Lte("retry_at", p.Now())).Limit(32).Pluck("meetup_id", &ids).Error; err != nil {
		return err
	}
	for _, id := range ids {
		if err := s.publishMeeting(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) authorizeMeeting(ctx context.Context, id string) (*MeetupRecord, *pb.Meetup, error) {
	row, m, err := getMeeting(s.DB.WithContext(ctx), id)
	if err != nil {
		return nil, nil, err
	}
	if row.Initiator != p.UID(ctx) && (row.Recipient != p.UID(ctx) || row.CardMID == "") {
		return nil, nil, p.Missing
	}
	g, err := s.Friend.CheckDirectAccess(ctx, &commonpb.AccessQuery{ConversationId: row.CID, Action: "send"})
	if err != nil {
		return nil, nil, err
	}
	if g.DirectGeneration != row.Generation {
		return nil, nil, p.Restricted
	}
	if row.CardMID != "" {
		if _, err = s.Message.CheckVisible(ctx, &msg.Targets{ConversationId: row.CID, MessageIds: []string{row.CardMID}}); err != nil {
			return nil, nil, err
		}
	}
	return row, m, nil
}

func (s *Service) GetMeetup(ctx context.Context, r *pb.MeetupID) (*pb.Meetup, error) {
	_, m, err := s.authorizeMeeting(ctx, r.MeetupId)
	if err != nil {
		return nil, err
	}
	var own MeetupCopy
	if err = s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx), "meetup_id": r.MeetupId}).Limit(1).Find(&own).Error; err != nil {
		return nil, err
	}
	m.MyScheduleId = own.EntryID
	return m, nil
}

func (s *Service) ChooseMeetup(ctx context.Context, r *pb.MeetupChoice) (*pb.Meetup, error) {
	return s.decideMeeting(ctx, r, false)
}

func (s *Service) CancelMeetup(ctx context.Context, r *pb.MeetupChoice) (*pb.Meetup, error) {
	return s.decideMeeting(ctx, r, true)
}

func (s *Service) decideMeeting(ctx context.Context, r *pb.MeetupChoice, cancel bool) (*pb.Meetup, error) {
	row, initial, err := s.authorizeMeeting(ctx, r.MeetupId)
	if err != nil {
		return nil, err
	}
	if cancel && row.Initiator != p.UID(ctx) || !cancel && row.Recipient != p.UID(ctx) {
		return nil, p.Forbidden
	}
	if cancel && r.Decline || (cancel || r.Decline) && r.SlotId != 0 || !cancel && !r.Decline && (r.SlotId < 1 || int(r.SlotId) > len(initial.Slots)) {
		return nil, p.Invalid
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "meetup_decision", r.OperationId, r, &commonpb.Empty{}, func() error {
			_, m, e := getMeeting(p.Lock(tx), r.MeetupId)
			if e != nil {
				return e
			}
			if m.Version != r.ExpectedVersion {
				return p.Conflict
			}
			if m.Status != "open" {
				return closed
			}
			state := "selected"
			if cancel {
				state = "cancelled"
			} else if r.Decline {
				state = "declined"
			}
			m.SelectedSlot = r.SlotId
			data, e := proto.Marshal(m)
			if e != nil {
				return e
			}
			if e = tx.Model(row).Updates(p.Fields{"state": state, "version": m.Version + 1, "details": data}).Error; e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "meetup.changed", CID: row.CID, Key: row.MeetupID, Users: []string{row.Initiator, row.Recipient}, Version: m.Version + 1})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetMeetup(ctx, &pb.MeetupID{MeetupId: r.MeetupId})
}

func (s *Service) SaveMeetup(ctx context.Context, r *pb.MeetupSave) (*pb.ScheduleResult, error) {
	if schedule.ValidatePreferences(r.Preferences) != nil || r.SlotId < 1 {
		return nil, p.Invalid
	}
	if _, _, err := s.authorizeMeeting(ctx, r.MeetupId); err != nil {
		return nil, err
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	ref, out := new(pb.ScheduleID), new(pb.ScheduleResult)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "save_meetup", r.OperationId, r, ref, func() error {
			if e := s.lockOwner(ctx, tx); e != nil {
				return e
			}
			_, m, e := getMeeting(p.Lock(tx), r.MeetupId)
			if e != nil {
				return e
			}
			if m.Version != r.ExpectedVersion || m.SelectedSlot != r.SlotId {
				return p.Conflict
			}
			if m.Status != "selected" {
				return closed
			}
			own := MeetupCopy{MeetupID: r.MeetupId, UID: p.UID(ctx)}
			if e = tx.Where(&own).Limit(1).Find(&own).Error; e != nil {
				return e
			}
			if own.EntryID != "" {
				ref.ScheduleId = own.EntryID
				return nil
			}
			slot := m.Slots[m.SelectedSlot-1]
			a := &pb.Appointment{Title: m.Title, StartTime: slot.StartTime, EndTime: slot.EndTime, TimeZone: slot.TimeZone}
			if e = s.writePersonal(ctx, tx, live, &pb.ScheduleWrite{Appointment: a, Preferences: r.Preferences, AllowConflicts: r.AllowConflicts}, ref, out, nil); e != nil {
				return e
			}
			own.EntryID = ref.ScheduleId
			return tx.Create(&own).Error
		})
	})
	if errors.Is(err, errNeedsConfirmation) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	out.Schedule, err = s.GetSchedule(ctx, ref)
	if errors.Is(err, p.Missing) {
		return &pb.ScheduleResult{Schedule: &pb.Schedule{ScheduleId: ref.ScheduleId, Status: "deleted"}}, nil
	}
	return out, err
}
