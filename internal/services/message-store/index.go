package messagestore

import (
	"context"
	"strconv"
	"strings"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
	searchpb "qingbook/internal/services/search/proto"
)

// ReadMessageIndex exports just the immutable search text and current version.
// It bypasses per-user visibility, so even reading the list of conversations
// requires the indexer's service credential.
func (s *Service) ReadMessageIndex(ctx context.Context, r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
	if err := p.RequireIndexReader(ctx, s.IndexToken); err != nil {
		return nil, err
	}
	if r == nil || r.Limit < 0 || r.AfterSeq < 0 || r.ThroughSeq < 0 {
		return nil, p.Invalid
	}
	cid := r.ConversationId
	if cid == "" {
		if len(r.Ids) != 0 || r.AfterSeq != 0 || r.ThroughSeq != 0 {
			return nil, p.Invalid
		}
		return s.indexHeads(ctx, r.Cursor, p.Limit(r.Limit))
	}
	if !p.ValidID(cid) || r.Cursor != "" {
		return nil, p.Invalid
	}
	var records []record
	var err error
	out := new(searchpb.IndexBatch)
	if len(r.Ids) != 0 {
		if len(r.Ids) > 100 || r.AfterSeq != 0 || r.ThroughSeq != 0 {
			return nil, p.Invalid
		}
		for _, id := range r.Ids {
			if !p.ValidID(id) {
				return nil, p.Invalid
			}
		}
		records, err = s.Route(cid).targets(ctx, cid, r.Ids)
	} else {
		records, out.ThroughSeq, err = s.indexRange(ctx, r)
	}
	if err != nil {
		return nil, err
	}
	// Reuse the archive reader. A missing object must fail the entire page
	// before a worker can checkpoint it. Recalled records need no cold reads.
	items, err := s.hydrateBodies(ctx, cid, records)
	if err != nil {
		return nil, err
	}
	for _, it := range items {
		out.Documents = append(out.Documents, &searchpb.Document{
			Id: it.MessageId, ConversationId: cid, Seq: it.Seq, CreatedAt: it.ServerTime,
			Version: it.StateSeq, Active: !it.Recalled, Text: it.Text,
		})
	}
	return out, nil
}

// Page by original message positions, independent of the retention window of
// conversation_events. A reaction or recall takes a sequence but creates no
// new searchable content. A recall also has its own direct ID refresh.
func (s *Service) indexRange(ctx context.Context, r *searchpb.IndexRead) ([]record, int64, error) {
	cid, limit := r.ConversationId, p.Limit(r.Limit)
	h, err := s.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{cid}})
	if err != nil {
		return nil, 0, err
	}
	through := h.Heads[0].Seq
	if r.ThroughSeq > 0 {
		through = min(through, r.ThroughSeq)
	}
	if r.AfterSeq > through {
		return nil, 0, p.Invalid
	}
	sh := s.Route(cid)
	records, err := selectRecords(ctx, sh.On(sh.DB.WithContext(ctx), Message{}).
		Where(p.Fields{"cid": cid}).Where(p.Gt("seq", r.AfterSeq)).Where(p.Lte("seq", through)).
		Order(p.Asc("seq")).Limit(limit+1))
	sh.observe("index_range", err)
	if err != nil {
		return nil, 0, err
	}
	if len(records) > limit {
		through = records[limit].item.Seq - 1
		records = records[:limit]
	}
	return records, through, nil
}

// Each call touches one physical shard. The opaque continuation points to
// either the last CID on this table or the start of the next table, including
// when the current table is empty.
func (s *Service) indexHeads(ctx context.Context, cursor string, limit int) (*searchpb.IndexBatch, error) {
	shards := s.all()
	var index int
	var after string
	if cursor != "" {
		table, cid, ok := strings.Cut(cursor, ":")
		n, err := strconv.Atoi(table)
		if !ok || err != nil || n < 0 || n >= len(shards) || (cid != "" && !p.ValidID(cid)) {
			return nil, p.Invalid
		}
		index, after = n, cid
	}
	sh := shards[index]
	var rows []TimelineHead
	err := sh.On(sh.DB.WithContext(ctx), TimelineHead{}).Select("cid", "seq").
		Where(p.Gt("cid", after)).Order(p.Asc("cid")).Limit(limit + 1).Find(&rows).Error
	sh.observe("index_heads", err)
	if err != nil {
		return nil, err
	}
	out := new(searchpb.IndexBatch)
	if len(rows) > limit {
		rows = rows[:limit]
		out.Next = strconv.Itoa(index) + ":" + rows[limit-1].CID
	} else if index+1 < len(shards) {
		out.Next = strconv.Itoa(index+1) + ":"
	}
	for _, row := range rows {
		out.Documents = append(out.Documents, &searchpb.Document{ConversationId: row.CID, Seq: row.Seq})
	}
	return out, nil
}
