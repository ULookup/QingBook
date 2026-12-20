package calendar

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

var pollClosed = status.Error(codes.FailedPrecondition, "POLL_CLOSED")

func (s *Service) roster(ctx context.Context, cid string, epoch int64) (map[string]int64, error) {
	group, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: epoch})
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(group.Members))
	for _, m := range group.Members {
		out[m.UserId] = m.MembershipEpoch
	}
	return out, nil
}

func (s *Service) checkInvitees(ctx context.Context, r *pb.PollDraft) error {
	if len(r.GetInvitees()) == 0 {
		return p.Invalid
	}
	members, err := s.roster(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return err
	}
	for _, invite := range r.Invitees {
		if invite.GetMembershipEpoch() < 1 || members[invite.UserId] != invite.MembershipEpoch {
			return p.Stale
		}
		delete(members, invite.UserId)
	}
	return nil
}

func validateSlots(r *pb.PollDraft, now int64) error {
	if len(r.Slots) < 2 || len(r.Slots) > 6 || r.Deadline <= now {
		return p.Invalid
	}
	for i, x := range r.Slots {
		if x.GetStartTime() <= r.Deadline || x.EndTime <= x.StartTime || x.EndTime > now+schedule.Fortnight {
			return p.Invalid
		}
		for _, previous := range r.Slots[:i] {
			if previous.StartTime == x.StartTime && previous.EndTime == x.EndTime {
				return p.Invalid
			}
		}
	}
	return nil
}

func (s *Service) pollPlan(ctx context.Context, input *pb.PollDraft) (*pb.PlanPreview, error) {
	if !p.ValidText(input.Title, 120) || !p.ValidID(input.OperationId) || input.Deadline <= p.Now() || len(input.Invitees) == 0 {
		return nil, p.Invalid
	}
	d := proto.CloneOf(input)
	if d.TimeZone == "" {
		d.TimeZone = d.Constraints.GetTimeZone()
	}
	loc, err := schedule.Zone(d.TimeZone)
	if err != nil {
		return nil, err
	}
	if d.Constraints != nil {
		if len(d.Slots) > 0 || d.Constraints.TimeZone != d.TimeZone || d.Constraints.ToTime > p.Now()+schedule.Fortnight {
			return nil, p.Invalid
		}
		if _, err = schedule.ValidateRange(d.Constraints); err != nil {
			return nil, err
		}
		if d.Constraints.GroupVersion == 0 {
			policy, err := s.Group.GetGroupAI(ctx, &commonpb.Scope{ConversationId: d.ConversationId, MembershipEpoch: d.MembershipEpoch})
			if err != nil {
				return nil, err
			}
			if !policy.GroupEnabled {
				return nil, p.Forbidden
			}
			d.Constraints.GroupVersion = policy.GroupVersion
		}
		if d.SlotCount == 0 {
			d.SlotCount = 6
		}
		if d.SlotCount < 2 || d.SlotCount > 6 {
			return nil, p.Invalid
		}
		// Do not consult any calendar when proposing times for a group.
		d.Slots = candidateSlots(d.Constraints, loc, d.Deadline+1, nil, int(d.SlotCount))
	} else if d.SlotCount != 0 {
		return nil, p.Invalid
	}
	if err = validateSlots(d, p.Now()); err != nil {
		return nil, err
	}
	for i, x := range d.Slots {
		slot := schedule.Slot(x.StartTime, x.EndTime, loc)
		if x.LocalStart != "" || x.LocalEnd != "" {
			if err = checkWallTime(x, slot, d.TimeZone); err != nil {
				return nil, err
			}
		}
		d.Slots[i] = slot
	}
	return &pb.PlanPreview{Kind: "poll", OperationId: d.OperationId, ConversationId: d.ConversationId, MembershipEpoch: d.MembershipEpoch, GroupVersion: d.Constraints.GetGroupVersion(), Poll: d}, nil
}

func (s *Service) PreviewTimePoll(ctx context.Context, r *pb.PollDraft) (*pb.PlanPreview, error) {
	digest := p.Digest(r)
	if existing, err := s.replayPlan(ctx, r.OperationId, digest); existing != nil || err != nil {
		return existing, err
	}
	v, err := s.pollPlan(ctx, r)
	if err != nil {
		return nil, err
	}
	return s.createPlan(ctx, digest, v)
}

func (s *Service) insertPoll(ctx context.Context, tx *gorm.DB, r *pb.PollDraft) (string, error) {
	now := p.Now()
	if err := validateSlots(r, now); err != nil {
		return "", err
	}
	id, uid := p.ID("poll"), p.UID(ctx)
	details, err := proto.Marshal(&pb.TimePoll{PollId: id, ConversationId: r.ConversationId, OrganizerId: uid, Title: r.Title, Deadline: r.Deadline, TimeZone: r.TimeZone, Slots: r.Slots})
	if err != nil {
		return "", err
	}
	row := &Poll{PollID: id, CID: r.ConversationId, Organizer: uid, Epoch: r.MembershipEpoch, CreatedAt: now, Deadline: r.Deadline, Details: details}
	if err = tx.Create(row).Error; err != nil {
		return "", err
	}
	voters := make([]PollVoter, 0, len(r.Invitees))
	var recipients []string
	for _, member := range r.Invitees {
		voters = append(voters, PollVoter{PollID: id, UID: member.UserId, Epoch: member.MembershipEpoch})
		recipients = append(recipients, member.UserId)
	}
	if err = tx.CreateInBatches(voters, 256).Error; err != nil {
		return "", err
	}
	if !slices.Contains(recipients, uid) {
		recipients = append(recipients, uid)
	}
	return id, p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: id, Version: 1, Users: recipients})
}

func pollByID(db *gorm.DB, q *pb.PollQuery) (*Poll, error) {
	if !p.ValidID(q.GetPollId()) || !p.ValidID(q.ConversationId) || q.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	row := new(Poll)
	err := db.Where(p.Fields{"poll_id": q.PollId, "cid": q.ConversationId}).Take(row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	return row, err
}

func (row *Poll) view() (*pb.TimePoll, error) {
	v := new(pb.TimePoll)
	if proto.Unmarshal(row.Details, v) != nil || v.PollId != row.PollID || len(v.Slots) < 2 || len(v.Slots) > 6 {
		return nil, p.Unavailable
	}
	v.Closed = row.Closed || row.Deadline <= p.Now()
	v.ActivityId = row.ActivityID
	return v, nil
}

func (row *Poll) owner(ctx context.Context, q *pb.PollQuery) bool {
	return row.Organizer == p.UID(ctx) && row.Epoch == q.MembershipEpoch
}

func voterKey(ctx context.Context, q *pb.PollQuery) p.Fields {
	return p.Fields{"poll_id": q.PollId, "uid": p.UID(ctx), "epoch": q.MembershipEpoch}
}

func addVote(v *pb.TimePoll, voter PollVoter, own bool) {
	if own {
		v.Invited, v.MyVersion, v.NoneAvailable = true, voter.Version, voter.NoneAvailable
	}
	if summary := v.Summary; summary != nil {
		summary.Invited++
		if voter.Choices != 0 || voter.NoneAvailable {
			summary.Responded++
		} else {
			summary.Unanswered++
		}
		if voter.NoneAvailable {
			summary.NoneAvailable++
		}
	}
	for i := range v.Slots {
		if voter.Choices&(1<<i) == 0 {
			continue
		}
		if own {
			v.MySlots = append(v.MySlots, int32(i+1))
		}
		if v.Summary != nil {
			v.Summary.Counts[i]++
		}
	}
}

// Query only my invitation unless I own the poll. The owner receives counts
// for current memberships, never another member's availability or ballot.
func (s *Service) GetTimePoll(ctx context.Context, q *pb.PollQuery) (*pb.TimePoll, error) {
	db := s.DB.WithContext(ctx)
	members, err := s.roster(ctx, q.GetConversationId(), q.GetMembershipEpoch())
	if err != nil {
		return nil, err
	}
	row, err := pollByID(db, q)
	if err != nil {
		return nil, err
	}
	if members[row.Organizer] != row.Epoch {
		return nil, p.Missing
	}
	v, err := row.view()
	if err != nil {
		return nil, err
	}
	key := voterKey(ctx, q)
	if row.owner(ctx, q) {
		key = p.Fields{"poll_id": q.PollId}
		v.Summary = &pb.PollSummary{Counts: make([]int32, len(v.Slots))}
	}
	var voters []PollVoter
	if err = db.Where(key).Find(&voters).Error; err != nil {
		return nil, err
	}
	for _, voter := range voters {
		if members[voter.UID] == voter.Epoch {
			addVote(v, voter, voter.UID == p.UID(ctx))
		}
	}
	if !v.Invited && (v.Summary == nil || q.CheckMyAvailability) {
		return nil, p.Missing
	}
	if q.TimeZone != "" {
		loc, err := schedule.Zone(q.TimeZone)
		if err != nil {
			return nil, err
		}
		for i, x := range v.Slots {
			v.Slots[i] = schedule.Slot(x.StartTime, x.EndTime, loc)
		}
	}
	if q.CheckMyAvailability {
		if v.Closed {
			return nil, pollClosed
		}
		if err = s.myPollAvailability(ctx, v); err != nil {
			return nil, err
		}
	}
	return v, nil
}

func (s *Service) myPollAvailability(ctx context.Context, v *pb.TimePoll) error {
	start, end := v.Slots[0].StartTime, v.Slots[0].EndTime
	for _, x := range v.Slots {
		start = min(start, x.StartTime)
		end = max(end, x.EndTime)
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return err
	}
	busy, err := s.busyIntervals(ctx, live, start, end, "")
	if err != nil {
		return err
	}
	v.MyBusy = make([]bool, len(v.Slots))
	for i, x := range v.Slots {
		for _, b := range busy {
			if b.From < x.EndTime && x.StartTime < b.To {
				v.MyBusy[i] = true
				break
			}
		}
	}
	return nil
}

// Listing returns poll headers. Votes, organizer totals and my availability
// are intentionally loaded only when opening an individual poll.
func (s *Service) ListTimePolls(ctx context.Context, r *pb.PollList) (*pb.TimePolls, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 {
		return nil, p.Invalid
	}
	members, err := s.roster(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	db := s.DB.WithContext(ctx)
	invited := db.Model(&PollVoter{}).Select("poll_id").Where(p.Fields{"uid": p.UID(ctx), "epoch": r.MembershipEpoch})
	mine := db.Where(p.Fields{"organizer": p.UID(ctx), "epoch": r.MembershipEpoch}).Or(field.ContainsSubQuery([]field.Expr{field.NewString("", "poll_id")}, invited))
	q := db.Model(&Poll{}).Where(p.Fields{"cid": r.ConversationId}).Where(mine)
	if at != 0 {
		q = q.Where(p.Before("created_at", at, "poll_id", id))
	}
	var rows []Poll
	limit := p.Limit(r.Limit)
	if err = q.Order(p.Desc("created_at")).Order(p.Desc("poll_id")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(pb.TimePolls)
	for i, row := range rows {
		if i == limit {
			out.Next = p.Cursor(rows[i-1].CreatedAt, rows[i-1].PollID)
			break
		}
		if members[row.Organizer] != row.Epoch {
			continue
		}
		v, err := row.view()
		if err != nil {
			return nil, err
		}
		out.Polls = append(out.Polls, v)
	}
	return out, nil
}

func (s *Service) VoteTimePoll(ctx context.Context, r *pb.PollVote) (*pb.TimePoll, error) {
	q := r.Poll
	if !validPollMutation(q) || r.ExpectedVersion < 0 || len(r.SlotNumbers) > 6 || r.NoneAvailable && len(r.SlotNumbers) > 0 {
		return nil, p.Invalid
	}
	members, err := s.roster(ctx, q.ConversationId, q.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "poll_vote", r.OperationId, r, &commonpb.Empty{}, func() error {
			row, err := pollByID(p.Lock(tx), q)
			if err != nil {
				return err
			}
			if members[row.Organizer] != row.Epoch {
				return p.Missing
			}
			var mine PollVoter
			err = tx.Where(voterKey(ctx, q)).Take(&mine).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return p.Missing
			}
			if err != nil {
				return err
			}
			view, err := row.view()
			if err != nil {
				return err
			}
			if view.Closed {
				return pollClosed
			}
			if mine.Version != r.ExpectedVersion {
				return p.Conflict
			}
			var choices int32
			for _, n := range r.SlotNumbers {
				if n < 1 || int(n) > len(view.Slots) || choices&(1<<(n-1)) != 0 {
					return p.Invalid
				}
				choices |= 1 << (n - 1)
			}
			if err = tx.Model(&mine).Updates(p.Fields{"choices": choices, "none_available": r.NoneAvailable, "version": mine.Version + 1}).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: row.PollID, Version: mine.Version, Users: []string{mine.UID}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetTimePoll(ctx, q)
}

func (s *Service) CloseTimePoll(ctx context.Context, q *pb.PollQuery) (*pb.TimePoll, error) {
	if !validPollMutation(q) {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, q.ConversationId, q.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		row, err := pollByID(p.Lock(tx), q)
		if err != nil {
			return err
		}
		if !row.owner(ctx, q) {
			return p.Forbidden
		}
		if row.Closed || row.Deadline <= p.Now() {
			return nil
		}
		return tx.Model(row).Update("closed", true).Error
	})
	if err != nil {
		return nil, err
	}
	return s.GetTimePoll(ctx, q)
}

// Choosing a slot creates a separate private activity preview. Even a
// unanimous poll never joins a voter or publishes an activity on its own.
func (s *Service) PlanPollActivity(ctx context.Context, r *pb.PollActivity) (*pb.PlanPreview, error) {
	if r.Poll == nil || r.Poll.CheckMyAvailability || r.SlotNumber < 1 {
		return nil, p.Invalid
	}
	digest := p.Digest(r)
	if existing, err := s.replayPlan(ctx, r.OperationId, digest); existing != nil || err != nil {
		return existing, err
	}
	v, err := s.GetTimePoll(ctx, r.Poll)
	if err != nil {
		return nil, err
	}
	if v.Summary == nil {
		return nil, p.Forbidden
	}
	if !v.Closed || v.ActivityId != "" {
		return nil, p.Conflict
	}
	if int(r.SlotNumber) > len(v.Slots) {
		return nil, p.Invalid
	}
	slot := v.Slots[r.SlotNumber-1]
	if slot.EndTime <= p.Now() {
		return nil, closed
	}
	return s.createPlan(ctx, digest, &pb.PlanPreview{OperationId: r.OperationId, Kind: "publish", ConversationId: v.ConversationId,
		MembershipEpoch: r.Poll.MembershipEpoch, PollId: v.PollId, Appointment: &pb.Appointment{Title: v.Title, TimeZone: v.TimeZone, StartTime: slot.StartTime, EndTime: slot.EndTime}})
}

func attachActivity(ctx context.Context, tx *gorm.DB, v *pb.PlanPreview, id string) error {
	q := &pb.PollQuery{PollId: v.PollId, ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch}
	row, err := pollByID(p.Lock(tx), q)
	if err != nil {
		return err
	}
	if !row.owner(ctx, q) || row.ActivityID != "" || !row.Closed && row.Deadline > p.Now() {
		return p.Conflict
	}
	return tx.Model(row).Update("activity_id", id).Error
}

// Re-invitation is explicit and limited to the original audience. Replacing
// the epoch resets both the ballot and its version, under the poll lock.
func (s *Service) ReinvitePollMember(ctx context.Context, r *pb.PollReinvite) (*pb.TimePoll, error) {
	q, invite := r.Poll, r.Invitee
	if !validPollMutation(q) || !p.ValidID(invite.GetUserId()) || invite.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, q.ConversationId, q.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	members, err := s.roster(ctx, q.ConversationId, q.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	if members[invite.UserId] != invite.MembershipEpoch {
		return nil, p.Stale
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "poll_reinvite", r.OperationId, r, &commonpb.Empty{}, func() error {
			row, err := pollByID(p.Lock(tx), q)
			if err != nil {
				return err
			}
			if !row.owner(ctx, q) {
				return p.Forbidden
			}
			if row.Closed || row.Deadline <= p.Now() {
				return pollClosed
			}
			result := tx.Model(&PollVoter{}).Where(p.Fields{"poll_id": q.PollId, "uid": invite.UserId}).
				Where(p.Lt("epoch", invite.MembershipEpoch)).
				Updates(p.Fields{"epoch": invite.MembershipEpoch, "version": 0, "choices": 0, "none_available": false})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return p.Conflict
			}
			return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: q.PollId, Users: []string{invite.UserId}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetTimePoll(ctx, q)
}

func validPollMutation(q *pb.PollQuery) bool {
	if q == nil || q.CheckMyAvailability {
		return false
	}
	if q.TimeZone != "" {
		if _, err := schedule.Zone(q.TimeZone); err != nil {
			return false
		}
	}
	return true
}

// Group reads enforce membership synchronously. The projector also removes
// old choices at rest. Keep only the original invitation for re-inviting
// a returning account. Polls without their organizer cannot continue.
func removePollMembership(tx *gorm.DB, e p.Event) error {
	open := tx.Model(&Poll{}).Where(p.Fields{"cid": e.CID, "closed": false}).Where(p.Gt("deadline", e.Time)).Session(&gorm.Session{})
	key := []field.Expr{field.NewString("", "poll_id")}
	if !e.Dissolved {
		if err := tx.Model(&PollVoter{}).Where(p.Fields{"uid": e.Departed, "epoch": e.Epoch}).
			Where(field.ContainsSubQuery(key, open.Select("poll_id"))).Updates(p.Fields{"choices": 0, "none_available": false}).Error; err != nil {
			return err
		}
		open = open.Where(p.Fields{"organizer": e.Departed, "epoch": e.Epoch}).Session(&gorm.Session{})
	}
	if err := tx.Where(field.ContainsSubQuery(key, open.Select("poll_id"))).Delete(&PollVoter{}).Error; err != nil {
		return err
	}
	return open.Delete(&Poll{}).Error
}
