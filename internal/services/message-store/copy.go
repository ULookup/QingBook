package messagestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

// Keep a full page of Message rows below the SQLite parameter limit.
// Re-reading by primary key avoids OFFSET scans on large timelines.
const copyPage = 64

type primaryKey[T any] struct {
	columns []string
	values  func(T) []any
}

func (k primaryKey[T]) ordered(q *gorm.DB) *gorm.DB {
	for _, col := range k.columns {
		q = q.Order(p.Asc(col))
	}
	return q
}

func (k primaryKey[T]) next(q *gorm.DB, after []any) ([]T, error) {
	if len(after) > 0 {
		// (a > A) OR (a = A AND b > B) OR ...
		var greater, prefix []clause.Expression
		for i, col := range k.columns {
			greater = append(greater, clause.And(append(slices.Clip(prefix), p.Gt(col, after[i]))...))
			prefix = append(prefix, p.Eq(col, after[i]))
		}
		q = q.Where(clause.Or(greater...))
	}
	var rows []T
	err := k.ordered(q).Limit(copyPage).Find(&rows).Error
	return rows, err
}

func (k primaryKey[T]) transfer(q *gorm.DB, rows []T, verify bool) error {
	if !verify {
		return q.Create(&rows).Error
	}
	var keys []clause.Expression
	for _, row := range rows {
		values := k.values(row)
		var pair []clause.Expression
		for i, col := range k.columns {
			pair = append(pair, p.Eq(col, values[i]))
		}
		keys = append(keys, clause.And(pair...))
	}
	var target []T
	if err := k.ordered(q.Where(clause.Or(keys...))).Find(&target).Error; err != nil {
		return err
	}
	if !reflect.DeepEqual(rows, target) {
		return errors.New("primary key or field mismatch")
	}
	return nil
}

func (j copyJob) tables(sh Shard, stats *Report) error {
	before, retained := stats.Events, int64(0)
	if err := copyTable(j, sh, &stats.Conversations,
		primaryKey[TimelineHead]{[]string{"cid"}, func(r TimelineHead) []any { return []any{r.CID} }},
		func(r TimelineHead) string {
			if r.MinAfter < 0 || r.MinAfter > r.ArchivedThrough || r.ArchivedThrough > r.Seq ||
				r.LastMutationSeq < 0 || r.LastMutationSeq > r.Seq {
				return ""
			}
			retained += r.Seq - r.MinAfter
			return r.CID
		}); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Messages,
		primaryKey[Message]{[]string{"cid", "seq"}, func(r Message) []any { return []any{r.CID, r.Seq} }},
		func(r Message) string { return r.CID }); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Events,
		primaryKey[ConversationEvent]{[]string{"cid", "seq"}, func(r ConversationEvent) []any { return []any{r.CID, r.Seq} }},
		func(r ConversationEvent) string { return r.CID }); err != nil {
		return err
	}
	if stats.Events-before != retained {
		return errors.New("retained event count disagrees with timeline heads")
	}
	if err := copyTable(j, sh, &stats.Failures,
		primaryKey[SendFailure]{[]string{"cid", "sender", "client_id"}, func(r SendFailure) []any { return []any{r.CID, r.Sender, r.ClientID} }},
		func(r SendFailure) string { return r.CID }); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Segments,
		primaryKey[ArchiveSegment]{[]string{"cid", "start_seq"}, func(r ArchiveSegment) []any { return []any{r.CID, r.StartSeq} }},
		func(r ArchiveSegment) string { return r.CID }); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Uploads,
		primaryKey[ChatUpload]{[]string{"upload_id"}, func(r ChatUpload) []any { return []any{r.ID} }},
		func(r ChatUpload) string { return r.CID }); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Parts,
		primaryKey[ChatPart]{[]string{"upload_id", "part_index"}, func(r ChatPart) []any { return []any{r.ID, r.Index} }},
		func(r ChatPart) string { return r.CID }); err != nil {
		return err
	}
	if err := copyTable(j, sh, &stats.Replies,
		primaryKey[ThreadReply]{[]string{"mid"}, func(r ThreadReply) []any { return []any{r.MID} }},
		func(r ThreadReply) string { return r.CID }); err != nil {
		return err
	}
	return copyTable(j, sh, &stats.Reactions,
		primaryKey[Reaction]{[]string{"mid", "uid"}, func(r Reaction) []any { return []any{r.MID, r.UID} }},
		func(r Reaction) string { return r.MID })
}

// (cid,seq) is unique. Checking membership in the retained interval and
// matching its total length also rules out gaps, even after pruning.
func checkEvents(ctx context.Context, sh Shard, rows []ConversationEvent) error {
	ids := make([]string, 0, len(rows))
	for _, event := range rows {
		if len(ids) == 0 || ids[len(ids)-1] != event.CID {
			ids = append(ids, event.CID)
		}
	}
	var heads []TimelineHead
	if err := sh.On(sh.DB.WithContext(ctx), TimelineHead{}).Select("cid", "min_after", "seq").
		Where(p.Fields{"cid": ids}).Find(&heads).Error; err != nil {
		return err
	}
	byID := make(map[string]TimelineHead, len(heads))
	for _, h := range heads {
		byID[h.CID] = h
	}
	for _, event := range rows {
		h, ok := byID[event.CID]
		if !ok || event.Seq <= h.MinAfter || event.Seq > h.Seq {
			return errors.New("event outside retained timeline")
		}
	}
	return nil
}

// Reactions have no cid column. Resolve their owning message in the same
// physical source table so their placement follows the conversation.
func reactionOwners(ctx context.Context, sh Shard, rows []Reaction) (map[string]string, error) {
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.MID)
	}
	var owners []Message
	if err := sh.On(sh.DB.WithContext(ctx), Message{}).Select("mid", "cid").Where(p.Fields{"mid": ids}).Find(&owners).Error; err != nil {
		return nil, err
	}
	byID := make(map[string]string, len(owners))
	for _, m := range owners {
		byID[m.MID] = m.CID
	}
	return byID, nil
}

func copyTable[T storageModel](j copyJob, sh Shard, count *int64, key primaryKey[T], route func(T) string) error {
	var model T
	var after []any
	for {
		rows, err := key.next(sh.On(sh.DB.WithContext(j.ctx), model), after)
		if err != nil {
			return fmt.Errorf("read %s: %w", model.TableName(), err)
		}
		if len(rows) == 0 {
			return nil
		}
		var owners map[string]string
		switch batch := any(rows).(type) {
		case []Reaction:
			owners, err = reactionOwners(j.ctx, sh, batch)
			if err != nil {
				return err
			}
		case []ConversationEvent:
			if j.verify {
				if err := checkEvents(j.ctx, sh, batch); err != nil {
					return err
				}
			}
		}
		grouped := make(map[Shard][]T)
		for _, row := range rows {
			cid := route(row)
			if owners != nil {
				cid = owners[cid]
			}
			if cid == "" || j.from.Route(cid) != sh {
				return fmt.Errorf("orphaned or misplaced record in %s", model.TableName())
			}
			dst := j.to.Route(cid)
			grouped[dst] = append(grouped[dst], row)
		}
		for dst, part := range grouped {
			if err := key.transfer(dst.On(dst.DB.WithContext(j.ctx), model), part, j.verify); err != nil {
				return fmt.Errorf("target primary %d table %s: %w", dst.Database, dst.Name(model.TableName()), err)
			}
		}
		*count += int64(len(rows))
		if len(rows) < copyPage {
			return nil
		}
		after = key.values(rows[len(rows)-1])
	}
}

// A cross-database mutation can have one digest claim on the command's
// home database and one committed receipt alongside the conversation.
// Merge sorted streams with at most one page in memory per primary.
type commandStream struct {
	db    *p.DB
	page  []p.CommandResult
	after []any
	done  bool
}

// Command keys and request digests are canonical lowercase hex. The sorted
// merge assumes the same byte order in Go and in every source database.
func validCommandHash(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}

// Walk the complete receipt stream without requiring a target. A nil visitor
// runs the same integrity checks before any destination table is created.
func walkCommands(ctx context.Context, from *Shards, visit func([]p.CommandResult) error) error {
	key := commandPrimaryKey()
	streams := make([]commandStream, from.databases)
	for i := range streams {
		streams[i].db = from.physical[i*from.tables].DB
	}
	for {
		var page []p.CommandResult
		finished := false
		for range copyPage {
			first := ""
			for i := range streams {
				s := &streams[i]
				if len(s.page) == 0 && !s.done {
					rows, err := key.next(s.db.WithContext(ctx), s.after)
					if err != nil {
						return err
					}
					for _, row := range rows {
						if !validCommandHash(row.CmdKey) || !validCommandHash(row.Digest) {
							return errors.New("invalid command key or digest")
						}
						if row.Result != nil {
							var receipt messagepb.MutationResult
							if proto.Unmarshal(row.Result, &receipt) != nil || receipt.Seq <= 0 {
								return errors.New("invalid committed mutation receipt")
							}
						}
					}
					s.page, s.done = rows, len(rows) < copyPage
					if !s.done {
						s.after = key.values(rows[len(rows)-1])
					}
				}
				if len(s.page) > 0 && (first == "" || s.page[0].CmdKey < first) {
					first = s.page[0].CmdKey
				}
			}
			if first == "" {
				finished = true
				break
			}
			var combined p.CommandResult
			for i := range streams {
				s := &streams[i]
				if len(s.page) == 0 || s.page[0].CmdKey != first {
					continue
				}
				row := s.page[0]
				s.page = s.page[1:]
				if combined.CmdKey != "" && (row.Digest != combined.Digest || row.Result != nil && combined.Result != nil && !bytes.Equal(row.Result, combined.Result)) {
					return errors.New("conflicting command claims or receipts")
				}
				if combined.Result == nil {
					combined = row
				}
			}
			page = append(page, combined)
		}
		if len(page) > 0 && visit != nil {
			if err := visit(page); err != nil {
				return err
			}
		}
		if finished {
			return nil
		}
	}
}

func commandPrimaryKey() primaryKey[p.CommandResult] {
	return primaryKey[p.CommandResult]{[]string{"cmd_key"}, func(r p.CommandResult) []any { return []any{r.CmdKey} }}
}

func (j copyJob) commands(stats *Report) error {
	return walkCommands(j.ctx, j.from, func(page []p.CommandResult) error {
		grouped := make(map[*p.DB][]p.CommandResult)
		for _, row := range page {
			db := j.to.Route(row.CmdKey).DB
			grouped[db] = append(grouped[db], row)
		}
		for db, part := range grouped {
			if err := commandPrimaryKey().transfer(db.WithContext(j.ctx), part, j.verify); err != nil {
				return err
			}
		}
		stats.Commands += int64(len(page))
		return nil
	})
}
