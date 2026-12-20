package assistant

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	authpb "qingbook/internal/services/auth/proto"
)

// Only the current preview's proof survives the request. Never retain an
// editor's input, a redaction map, a model candidate or a bearer credential.
type ExpressionDraft struct {
	DraftScope    string `gorm:"column:draft_scope;type:char(64);primaryKey"`
	Proof         string `gorm:"column:proof;type:char(64);not null;uniqueIndex:ux_expression_drafts_proof"`
	SourceVersion string `gorm:"column:source_version;type:char(64);not null"`
	ExpiresAt     int64  `gorm:"column:expires_at;type:bigint;not null;index:ix_expression_drafts_expires_at"`
}

func (ExpressionDraft) TableName() string { return "expression_drafts" }

func currentDraft(db *gorm.DB, scope string, version int64) error {
	var head CompletionHead
	err := db.Where(p.Fields{"draft_scope": scope}).Take(&head).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && (head.DraftVersion != version || head.Cancelled) {
		return obsolete
	}
	return err
}

func (s *Service) checkDraft(ctx context.Context, version int64) error {
	return currentDraft(s.DB.WithContext(ctx), draftScope(ctx), version)
}

func (s *Service) rememberPreview(ctx context.Context, version int64, proof, sourceVersion string) error {
	row := ExpressionDraft{DraftScope: draftScope(ctx), Proof: p.CommandKey(p.UID(ctx), "preview", proof), SourceVersion: sourceVersion,
		ExpiresAt: p.Now() + (10 * time.Minute).Milliseconds()}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := currentDraft(p.Lock(tx), row.DraftScope, version); err != nil {
			return err
		}
		return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&row).Error
	})
}

// A greeting can be confirmed from either of the owner's devices while
// the originating draft is current. Privacy consent is limited to the
// original editor and consumed atomically before a single inference.
func (s *Service) checkPreview(ctx context.Context, version int64, proof string, consume bool) (string, error) {
	var row ExpressionDraft
	db := s.DB.WithContext(ctx)
	key := p.Fields{"proof": p.CommandKey(p.UID(ctx), "preview", proof)}
	if consume {
		key["draft_scope"] = draftScope(ctx)
	}
	err := db.Where(key).Where(p.Gt("expires_at", p.Now())).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", obsolete
	}
	if err != nil {
		return "", err
	}
	if !consume {
		if _, err := s.RPC.Auth.CheckDraftOrigin(ctx, &authpb.DraftOrigin{Scope: "assistant-draft", Digest: row.DraftScope}); err != nil {
			return "", err
		}
	}
	if err := currentDraft(db, row.DraftScope, version); err != nil {
		return "", err
	}
	if consume {
		spent := db.Where(key).Delete(&row)
		if spent.Error != nil {
			return "", spent.Error
		}
		if spent.RowsAffected == 0 {
			return "", obsolete
		}
	}
	return row.SourceVersion, nil
}
