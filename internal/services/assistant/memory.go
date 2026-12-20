package assistant

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unicode"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
)

const maxMemories = 200

func (m Memory) view() *assistantpb.Memory {
	return &assistantpb.Memory{MemoryId: m.MemoryID, Text: m.BodyText, Version: m.Version, UpdatedAt: m.UpdatedAt, Pinned: m.Pinned}
}

func memoryRevision(ctx context.Context, q *gorm.DB) (int64, error) {
	var head MemoryHead
	err := q.Where(p.Fields{"uid": p.UID(ctx)}).Limit(1).Find(&head).Error
	return head.Revision, err
}

func lockMemory(ctx context.Context, tx *gorm.DB) (int64, error) {
	if err := p.InsertOnce(tx, &MemoryHead{UID: p.UID(ctx)}); err != nil {
		return 0, err
	}
	return memoryRevision(ctx, p.Lock(tx))
}

func memoryChanged(ctx context.Context, tx *gorm.DB, revision int64) error {
	uid := p.UID(ctx)
	if err := tx.Model(&MemoryHead{}).Where(p.Fields{"uid": uid}).Update("revision", revision+1).Error; err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: uid, Users: []string{uid}})
}

// Explicit user writes and user-confirmed proposals share validation,
// per-owner serialization and a bounded, deduplicated long-term store.
func (s *Service) saveMemory(ctx context.Context, tx *gorm.DB, r *assistantpb.MemoryWrite, ref *assistantpb.Memory) error {
	if !p.ValidText(r.Text, 512) || r.MemoryId == "" && r.ExpectedVersion != 0 ||
		r.MemoryId != "" && (!p.ValidID(r.MemoryId) || r.ExpectedVersion < 1) {
		return p.Invalid
	}
	revision, err := lockMemory(ctx, tx)
	if err != nil {
		return err
	}
	uid, text := p.UID(ctx), strings.TrimSpace(r.Text)
	hash := p.Hash([]byte(text))
	if r.MemoryId == "" {
		var existing Memory
		err := tx.Select("memory_id").Where(p.Fields{"uid": uid, "content_hash": hash}).Take(&existing).Error
		if err == nil {
			ref.MemoryId = existing.MemoryID
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var count int64
		if err = tx.Model(&Memory{}).Where(p.Fields{"uid": uid}).Count(&count).Error; err != nil {
			return err
		}
		if count >= maxMemories {
			return p.Limited
		}
		ref.MemoryId = p.ID("mem")
		if err = tx.Create(&Memory{UID: uid, MemoryID: ref.MemoryId, BodyText: text, ContentHash: hash, Version: 1, UpdatedAt: p.Now(), Pinned: r.Pinned}).Error; err != nil {
			return err
		}
	} else {
		ref.MemoryId = r.MemoryId
		res := tx.Model(&Memory{}).Where(p.Fields{"uid": uid, "memory_id": r.MemoryId, "version": r.ExpectedVersion}).
			Updates(p.Fields{"body_text": text, "content_hash": hash, "version": r.ExpectedVersion + 1, "updated_at": p.Now(), "pinned": r.Pinned})
		err = res.Error
		if p.Unique(err) {
			return p.Conflict
		}
		if err != nil {
			return err
		}
		if res.RowsAffected == 0 {
			return p.Conflict
		}
	}
	return memoryChanged(ctx, tx, revision)
}

func (s *Service) SaveMemory(ctx context.Context, r *assistantpb.MemoryWrite) (*assistantpb.Memory, error) {
	ref := new(assistantpb.Memory)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "save_memory", r.OperationId, r, ref, func() error {
			return s.saveMemory(ctx, tx, r, ref)
		})
	})
	if err != nil {
		return nil, err
	}
	var row Memory
	err = s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx), "memory_id": ref.MemoryId}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	return row.view(), err
}

func (s *Service) ListMemories(ctx context.Context, _ *commonpb.Empty) (*assistantpb.Memories, error) {
	var rows []Memory
	err := s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx)}).
		Order(p.Desc("pinned")).Order(p.Desc("updated_at")).Order(p.Desc("memory_id")).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(assistantpb.Memories)
	for _, row := range rows {
		out.Memories = append(out.Memories, row.view())
	}
	return out, nil
}

func (s *Service) DeleteMemory(ctx context.Context, r *assistantpb.MemoryDelete) (*commonpb.Empty, error) {
	if !p.ValidID(r.MemoryId) || r.ExpectedVersion < 1 {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "delete_memory", r.OperationId, r, &commonpb.Empty{}, func() error {
			revision, err := lockMemory(ctx, tx)
			if err != nil {
				return err
			}
			res := tx.Where(p.Fields{"uid": p.UID(ctx), "memory_id": r.MemoryId, "version": r.ExpectedVersion}).Delete(&Memory{})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return p.Conflict
			}
			return memoryChanged(ctx, tx, revision)
		})
	})
}

// Local lexical ranking avoids exporting the entire memory store to a
// second embedding provider. Adjacent Han characters work without spaces.
func terms(text string) map[string]bool {
	out := map[string]bool{}
	var prev rune
	var word []rune
	flush := func() {
		if len(word) > 1 {
			out[string(word)] = true
		}
		word = word[:0]
	}
	for _, r := range strings.ToLower(text) {
		if unicode.Is(unicode.Han, r) {
			flush()
			if prev != 0 {
				out[string([]rune{prev, r})] = true
			}
			prev = r
		} else {
			prev = 0
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				word = append(word, r)
			} else {
				flush()
			}
		}
	}
	flush()
	return out
}

func recall(query string, memories []*assistantpb.Memory, limit int, excluded map[string]bool) []*assistantpb.Memory {
	if limit <= 0 {
		return nil
	}
	words := terms(query)
	type match struct {
		memory *assistantpb.Memory
		score  int
	}
	var matches []match
	for _, m := range memories {
		if excluded[m.MemoryId] {
			continue
		}
		score := 0
		for k := range terms(m.Text) {
			if words[k] {
				score++
			}
		}
		if m.Pinned {
			score += 1024
		}
		if score > 0 {
			matches = append(matches, match{m, score})
		}
	}
	slices.SortStableFunc(matches, func(a, b match) int { return b.score - a.score })
	var result []*assistantpb.Memory
	for _, m := range matches[:min(limit, len(matches))] {
		result = append(result, m.memory)
	}
	return result
}
