package assistant

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	messagepb "qingbook/internal/services/message/proto"
)

const requestInstructions = `每条文字都来自他人对本人的提及或直接回复。只筛选明确等本人作答的提问、请求、邀请和确认事项。排除致谢、广播、闲聊、单纯通知和已经完成的事情。不得替人答复或承诺。只返回 {"items":[{"id":1,"deadline":"原文期限"}]}，id 必须来自输入，deadline 为原文连续摘录，没有期限填空字符串。没有事项时返回空数组。`

type numberedText struct {
	ID   int    `json:"id"`
	Text string `json:"text"`
}

func sourceText(it *messagepb.Item) string {
	return privateSpan.ReplaceAllString(it.Text, "〔提及或链接〕")
}

func requestFrame(items []*messagepb.Item) map[string][]numberedText {
	texts := make([]numberedText, len(items))
	for i, it := range items {
		texts[i] = numberedText{i + 1, sourceText(it)}
	}
	return map[string][]numberedText{"messages": texts}
}

func (s *Service) directedCandidates(ctx context.Context, q *messagepb.GroupSourceQuery) ([]*messagepb.Item, map[string]bool, error) {
	var items []*messagepb.Item
	replied := map[string]bool{}
	for len(items) <= 100 {
		page, err := s.RPC.Message.GetGroupSources(ctx, q)
		if err != nil {
			return nil, nil, err
		}
		for _, id := range page.RepliedIds {
			replied[id] = true
		}
		for i := len(page.Messages) - 1; i >= 0; i-- {
			items = append(items, page.Messages[i])
		}
		if page.NextBefore == 0 {
			break
		}
		q.ThroughSeq, q.BeforeSeq = page.ThroughSeq, page.NextBefore
	}
	return items, replied, nil
}

// Recheck directedness, private deletion and both sides' block rules, even
// for cached classifications. No reply text is requested or persisted.
func (s *Service) checkRequests(ctx context.Context, cid string, epoch, version int64, ids []string) error {
	page, err := s.RPC.Message.GetGroupSources(ctx, &messagepb.GroupSourceQuery{Purpose: "requests", ConversationId: cid, MembershipEpoch: epoch, GroupVersion: version, AsOf: p.Now(), MessageIds: ids})
	if revoked(err) || err == nil && len(page.Messages) != len(ids) {
		return obsolete
	}
	return err
}

func (s *Service) classify(ctx context.Context, q *messagepb.GroupSourceQuery, items []*messagepb.Item, valid func(context.Context) error) (bool, error) {
	c, err := s.settings(ctx, false)
	if err != nil {
		return false, err
	}
	n := sort.Search(len(items), func(i int) bool { return !fitsJSON(c.Settings, requestInstructions, requestFrame(items[:i+1])) })
	if n == 0 {
		return false, tooLarge
	}
	var out struct {
		Items []struct {
			ID       int    `json:"id"`
			Deadline string `json:"deadline"`
		} `json:"items"`
	}
	if err = s.inferConfigured(ctx, c, requestInstructions, requestFrame(items[:n]), &out, valid); err != nil {
		return false, err
	}
	if out.Items == nil {
		return false, failed
	}
	rows := make([]RequestState, n)
	for i, it := range items[:n] {
		rows[i] = RequestState{UID: p.UID(ctx), CID: q.ConversationId, Epoch: q.MembershipEpoch, MID: it.MessageId, State: "ignored", Version: 1, ExpiresAt: it.ServerTime + (24 * time.Hour).Milliseconds()}
	}
	for _, v := range out.Items {
		if v.ID < 1 || v.ID > n {
			continue
		}
		row := &rows[v.ID-1]
		row.State = "pending"
		row.ExpiresAt = items[v.ID-1].ServerTime + (7 * 24 * time.Hour).Milliseconds()
		if p.ValidText(v.Deadline, 80) && strings.Contains(items[v.ID-1].Text, v.Deadline) {
			row.DeadlineStart = strings.Index(items[v.ID-1].Text, v.Deadline)
			row.DeadlineEnd = row.DeadlineStart + len(v.Deadline)
		}
	}
	// A retry or a competing device cannot overwrite a manual state change.
	err = s.DB.Write(ctx, func(tx *gorm.DB) error { return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error })
	return n < len(items), err
}

// Only discover new material on the first page. A previously classified
// request can still be handled when its source leaves the discovery window.
func (s *Service) discoverRequests(ctx context.Context, q *messagepb.GroupSourceQuery) (bool, error) {
	items, replied, err := s.directedCandidates(ctx, q)
	if err != nil {
		return false, err
	}
	partial := len(items) > 100
	items = items[:min(len(items), 100)]
	scope := p.Fields{"uid": p.UID(ctx), "cid": q.ConversationId, "epoch": q.MembershipEpoch}
	if len(items) > 0 {
		ids := make([]string, len(items))
		for i, it := range items {
			ids[i] = it.MessageId
		}
		var existing []string
		if err := s.DB.WithContext(ctx).Model(&RequestState{}).Where(scope).Where(p.Eq("mid", ids)).Pluck("mid", &existing).Error; err != nil {
			return false, err
		}
		fresh := slices.DeleteFunc(items, func(it *messagepb.Item) bool { return slices.Contains(existing, it.MessageId) })
		if len(fresh) > 0 {
			valid := func(work context.Context) error {
				return s.checkRequests(work, q.ConversationId, q.MembershipEpoch, q.GroupVersion, ids)
			}
			cut, err := s.classify(ctx, q, fresh, valid)
			if err != nil {
				return false, err
			}
			partial = partial || cut
		}
	}
	var answered []string
	for id := range replied {
		answered = append(answered, id)
	}
	for batch := range slices.Chunk(answered, 100) {
		err := s.DB.WithContext(ctx).Model(&RequestState{}).Where(scope).Where(p.Fields{"mid": batch, "replied": false}).Update("replied", true).Error
		if err != nil {
			return false, err
		}
	}
	return partial, nil
}

func (s *Service) ListGroupRequests(ctx context.Context, r *assistantpb.GroupRequestQuery) (*assistantpb.GroupRequests, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 {
		return nil, p.Invalid
	}
	version, err := s.groupVersion(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	q := &messagepb.GroupSourceQuery{Purpose: "requests", ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, GroupVersion: version, AsOf: p.Now()}
	out := &assistantpb.GroupRequests{FromTime: q.AsOf - (24 * time.Hour).Milliseconds(), ToTime: q.AsOf}
	db := s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx), "cid": r.ConversationId, "epoch": r.MembershipEpoch}).Where(p.Gt("expires_at", q.AsOf)).Where(p.Ne("state", "ignored"))
	if at > 0 {
		db = db.Where(p.Before("expires_at", at, "mid", id))
	} else {
		out.Partial, err = s.discoverRequests(ctx, q)
		if err != nil {
			return nil, err
		}
	}
	var rows []RequestState
	limit := p.Limit(r.Limit)
	if err = db.Order(p.Desc("expires_at")).Order(p.Desc("mid")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return out, nil
	}
	if len(rows) > limit {
		rows = rows[:limit]
		out.Next = p.Cursor(rows[limit-1].ExpiresAt, rows[limit-1].MID)
	}
	for _, row := range rows {
		q.MessageIds = append(q.MessageIds, row.MID)
	}
	visible, err := s.RPC.Message.GetGroupSources(ctx, q)
	if err != nil {
		return nil, err
	}
	byID := map[string]*messagepb.Item{}
	for _, it := range visible.Messages {
		byID[it.MessageId] = it
	}
	for _, row := range rows {
		it := byID[row.MID]
		if it == nil {
			continue
		}
		item := &assistantpb.GroupRequest{MessageId: it.MessageId, ServerTime: it.ServerTime, Text: it.Text, State: row.State, Version: row.Version, Replied: row.Replied}
		if row.DeadlineStart >= 0 && row.DeadlineEnd > row.DeadlineStart && row.DeadlineEnd <= len(it.Text) {
			item.Deadline = it.Text[row.DeadlineStart:row.DeadlineEnd]
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func (s *Service) SetGroupRequestState(ctx context.Context, r *assistantpb.GroupRequestChange) (*commonpb.Empty, error) {
	if !p.ValidID(r.MessageId) || !p.ValidID(r.OperationId) || r.ExpectedVersion < 1 || !slices.Contains([]string{"pending", "later", "done"}, r.State) {
		return nil, p.Invalid
	}
	version, err := s.groupVersion(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	if err = s.checkRequests(ctx, r.ConversationId, r.MembershipEpoch, version, []string{r.MessageId}); err != nil {
		return nil, err
	}
	uid := p.UID(ctx)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "ai_request", r.OperationId, r, &commonpb.Empty{}, func() error {
			var row RequestState
			err := p.Lock(tx).Where(p.Fields{"uid": uid, "cid": r.ConversationId, "epoch": r.MembershipEpoch, "mid": r.MessageId}).Take(&row).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return p.Missing
			}
			if err != nil {
				return err
			}
			if row.ExpiresAt <= p.Now() || row.State == "ignored" {
				return p.Missing
			}
			if row.Version != r.ExpectedVersion {
				return p.Conflict
			}
			if row.State == r.State {
				return nil
			}
			if err = tx.Model(&row).Updates(p.Fields{"state": r.State, "version": row.Version + 1}).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: uid, Users: []string{uid}})
		})
	})
	return &commonpb.Empty{}, err
}
