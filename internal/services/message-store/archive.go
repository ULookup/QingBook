package messagestore

import (
	"context"
	"encoding/json"
	"errors"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

type segment struct {
	CID        string
	Start, End int64
	Bodies     map[string][]byte
}

func (sh Shard) coldHeads(ctx context.Context, cutoff int64) *gorm.DB {
	heads, events := sh.Name(TimelineHead{}.TableName()), sh.Name(ConversationEvent{}.TableName())
	join := clause.Join{Type: clause.InnerJoin, Table: clause.Table{Name: events}, ON: clause.Where{Exprs: []clause.Expression{
		p.Eq(p.Col(heads, "cid"), p.Col(events, "cid")),
		p.Eq(p.Col(events, "seq"), field.NewInt64(heads, "archived_through").Add(1)),
	}}}
	return sh.DB.WithContext(ctx).Table(heads).Model(&TimelineHead{}).Clauses(clause.From{Joins: []clause.Join{join}}).
		Where(p.Lte("created_at", cutoff))
}

// ArchiveOnce copies a contiguous event range, verifies the immutable object,
// then publishes the index and evicts hot bodies in one short transaction.
// A competing worker can produce the same object but cannot move the cursor twice.
func (s *Service) ArchiveOnce(ctx context.Context, cutoff int64, size int, prune bool) (bool, error) {
	// Rotate the starting table so a hot shard cannot starve other shards.
	shards := s.all()
	start := int((s.archiveNext.Add(1) - 1) % uint64(len(shards)))
	for i := range shards {
		sh := shards[(start+i)%len(shards)]
		done, err := s.archiveOn(ctx, sh, cutoff, size, prune)
		if err != nil || done {
			return done, err
		}
	}
	return false, nil
}

func (s *Service) archiveOn(ctx context.Context, sh Shard, cutoff int64, size int, prune bool) (bool, error) {
	var seg segment
	size = min(500, max(1, size))
	var head TimelineHead
	key := sh.Name(TimelineHead{}.TableName()) + ".cid"
	err := sh.coldHeads(ctx, cutoff).Select(key, "archived_through").
		Order(p.Asc("created_at")).Order(p.Asc(key)).Take(&head).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if s.Route(head.CID) != sh {
		return false, errors.New("message-store misplaced timeline head")
	}
	seg.CID, seg.Start, seg.End = head.CID, head.ArchivedThrough+1, head.ArchivedThrough
	var rows []ConversationEvent
	err = sh.On(sh.DB.WithContext(ctx), ConversationEvent{}).Select("seq", "created_at").Where(p.Fields{"cid": seg.CID}).
		Where(p.Gte("seq", seg.Start)).Order(p.Asc("seq")).Limit(size).Find(&rows).Error
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.Seq != seg.End+1 || row.CreatedAt > cutoff {
			break
		}
		seg.End = row.Seq
	}
	if seg.End < seg.Start {
		return false, nil
	}
	inSegment := func(q *gorm.DB) *gorm.DB {
		return q.Where(p.Fields{"cid": seg.CID}).Where(p.Gte("seq", seg.Start)).Where(p.Lte("seq", seg.End))
	}
	var records []Message
	if err := inSegment(sh.On(sh.DB.WithContext(ctx), Message{})).Select("mid", "body", "recalled", "segment_key").Find(&records).Error; err != nil {
		return false, err
	}
	seg.Bodies = map[string][]byte{}
	for _, r := range records {
		if r.Recalled {
			continue
		}
		if r.SegmentKey != "" {
			return false, nil
		}
		seg.Bodies[r.MID] = r.Body
	}
	data, err := json.Marshal(seg)
	if err != nil {
		return false, err
	}
	objectKey, err := s.Objects.Put(ctx, data)
	if err != nil {
		return false, err
	}
	if _, err = s.Objects.Get(ctx, objectKey); err != nil {
		return false, err
	}
	committed := false
	err = sh.write(ctx, "archive", func(tx *gorm.DB) error {
		keyFilter := p.Fields{"cid": seg.CID}
		var current TimelineHead
		if err := p.Lock(sh.On(tx, TimelineHead{})).Where(keyFilter).Take(&current).Error; err != nil {
			return err
		}
		if current.ArchivedThrough != seg.Start-1 {
			return nil
		}
		entry := ArchiveSegment{CID: seg.CID, StartSeq: seg.Start, EndSeq: seg.End, ObjectKey: objectKey, ArchivedAt: p.Now()}
		if err := sh.On(tx, ArchiveSegment{}).Create(&entry).Error; err != nil {
			return err
		}
		if err := inSegment(sh.On(tx, Message{})).Updates(p.Fields{"segment_key": objectKey, "body": nil}).Error; err != nil {
			return err
		}
		updates := p.Fields{"archived_through": seg.End}
		if prune {
			if err := sh.On(tx, ConversationEvent{}).Where(keyFilter).Where(p.Lte("seq", seg.End)).Delete(&ConversationEvent{}).Error; err != nil {
				return err
			}
			updates["min_after"] = seg.End
		}
		e := sh.On(tx, TimelineHead{}).Model(&current).Updates(updates).Error
		committed = e == nil
		return e
	})
	return committed && err == nil, err
}

// PendingArchives reports the number of conversations with a cold prefix.
func (s *Service) PendingArchives(ctx context.Context, cutoff int64) error {
	var total int64
	for _, sh := range s.all() {
		var count int64
		if err := sh.coldHeads(ctx, cutoff).Count(&count).Error; err != nil {
			return err
		}
		total += count
	}
	p.Gauges.WithLabelValues("archive_pending").Set(float64(total))
	return nil
}
