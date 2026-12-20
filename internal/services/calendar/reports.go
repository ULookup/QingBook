package calendar

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
)

const feedbackWindow = 48 * time.Hour
const minResponses = 5

func reportPhase(x *entry, now int64) string {
	switch {
	case now < x.Appointment.StartTime:
		return "upcoming"
	case now < x.Appointment.EndTime:
		return "checkin"
	case now < x.Appointment.EndTime+feedbackWindow.Milliseconds():
		return "feedback"
	default:
		return "closed"
	}
}

// No new participant is admitted after end_time. Preserve eligibility for
// an owner who removes a past event from their calendar after it ended.
func preserveReport(tx *gorm.DB, x *entry, uid string) error {
	if x.Appointment.EndTime > p.Now() {
		return tx.Where(p.Fields{"entry_id": x.ScheduleId, "uid": uid, "epoch": x.MembershipEpoch}).Delete(&Report{}).Error
	}
	policy, err := activityPolicy(tx, x.ScheduleId)
	if err != nil || !policy.Feedback || x.Status != "active" || reportPhase(x, p.Now()) != "feedback" {
		return err
	}
	return p.InsertOnce(tx, &Report{EntryID: x.ScheduleId, UID: uid, Epoch: x.MembershipEpoch})
}

func (s *Service) SetActivityCheckin(ctx context.Context, r *pb.SelfReport) (*pb.ParticipationSummary, error) {
	if r.Answer != "" {
		return nil, p.Invalid
	}
	return s.report(ctx, r, "checkin")
}

func (s *Service) SetActivityFeedback(ctx context.Context, r *pb.SelfReport) (*pb.ParticipationSummary, error) {
	if r.Enabled {
		return nil, p.Invalid
	}
	switch r.Answer {
	case "yes", "unsure", "no", "clear":
	default:
		return nil, p.Invalid
	}
	return s.report(ctx, r, "feedback")
}

func (s *Service) report(ctx context.Context, r *pb.SelfReport, kind string) (*pb.ParticipationSummary, error) {
	if r.ExpectedVersion < 1 || r.Round < 1 || r.ReportVersion < 0 {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "report_"+kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			x, e := scopedActivity(ctx, p.Lock(tx), q, r.ExpectedVersion)
			if e != nil {
				return e
			}
			policy, e := activityPolicy(tx, q.ActivityId)
			if e != nil {
				return e
			}
			if !policy.Feedback {
				return p.Forbidden
			}
			if policy.Round != r.Round {
				return p.Conflict
			}
			if reportPhase(x, p.Now()) != kind {
				return closed
			}
			joined := x.Joined && x.MembershipEpoch == r.MembershipEpoch
			uid := p.UID(ctx)
			var row Report
			e = tx.Where(p.Fields{"entry_id": q.ActivityId, "uid": uid}).Take(&row).Error
			if errors.Is(e, gorm.ErrRecordNotFound) || e == nil && row.Epoch != r.MembershipEpoch {
				if !joined {
					return p.Forbidden
				}
				row = Report{EntryID: q.ActivityId, UID: uid, Epoch: r.MembershipEpoch}
			} else if e != nil {
				return e
			}
			if kind == "checkin" && !joined {
				return p.Forbidden
			}
			if row.Version != r.ReportVersion {
				return p.Conflict
			}
			if kind == "checkin" {
				row.Checked = r.Enabled
			} else {
				row.Answer = r.Answer
				if row.Answer == "clear" {
					row.Answer = ""
				}
			}
			row.Version++
			if e = tx.Save(&row).Error; e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: q.ActivityId, Version: x.Version, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetActivityParticipationSummary(ctx, q)
}

func (s *Service) GetActivityParticipationSummary(ctx context.Context, q *pb.ActivityQuery) (*pb.ParticipationSummary, error) {
	members, err := s.roster(ctx, q.ConversationId, q.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	out := new(pb.ParticipationSummary)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		x, e := scopedActivity(ctx, p.Lock(tx), q, 0)
		if e != nil {
			return e
		}
		policy, e := activityPolicy(tx, q.ActivityId)
		if e != nil {
			return e
		}
		if !policy.Feedback {
			return p.Forbidden
		}
		out.Round, out.Version, out.Phase = policy.Round, x.Version, reportPhase(x, p.Now())
		out.Organizer = isOrganizer(ctx, x, q.MembershipEpoch)
		out.Eligible = x.Joined && x.MembershipEpoch == q.MembershipEpoch
		out.Suppressed = true
		query := tx.Where(p.Fields{"entry_id": q.ActivityId})
		if !out.Organizer {
			query = query.Where(p.Fields{"uid": p.UID(ctx)})
		}
		var rows []Report
		if e = query.Find(&rows).Error; e != nil {
			return e
		}
		result := FeedbackResult{EntryID: q.ActivityId}
		for _, row := range rows {
			if members[row.UID] != row.Epoch {
				continue
			}
			if row.UID == p.UID(ctx) && out.Phase != "closed" {
				out.Checked, out.Answer, out.ReportVersion = row.Checked, row.Answer, row.Version
				if out.Phase == "feedback" {
					out.Eligible = true
				}
			}
			if !out.Organizer {
				continue
			}
			if row.Checked {
				out.SelfCheckins++
			}
			switch row.Answer {
			case "yes":
				result.Yes++
			case "unsure":
				result.Unsure++
			case "no":
				result.No++
			}
		}
		if out.Phase != "closed" || !out.Organizer {
			return nil
		}
		// Publish only one aggregate. Prevent differencing attacks based on
		// membership changes between repeated reads by the organizer.
		result.Checkins = out.SelfCheckins
		if result.Yes+result.Unsure+result.No < minResponses {
			result.Yes, result.Unsure, result.No = 0, 0, 0
		}
		if e = p.InsertOnce(tx, &result); e != nil {
			return e
		}
		var fixed FeedbackResult
		if e = tx.Where(p.Fields{"entry_id": q.ActivityId}).Take(&fixed).Error; e != nil {
			return e
		}
		if len(rows) > 0 {
			if e = tx.Where(p.Fields{"entry_id": q.ActivityId}).Delete(&Report{}).Error; e != nil {
				return e
			}
		}
		out.SelfCheckins = fixed.Checkins
		if fixed.Yes+fixed.Unsure+fixed.No >= minResponses {
			out.Suppressed = false
			out.Feedback = map[string]int32{"yes": fixed.Yes, "unsure": fixed.Unsure, "no": fixed.No}
		}
		return nil
	})
	return out, err
}
