package space

import (
	"context"
	"errors"
	"net/http"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func (row ContentReport) status() *spacepb.ReportStatus {
	return &spacepb.ReportStatus{ReportId: row.ReportID, TargetType: row.TargetType, TargetId: row.TargetID,
		ReportedAt: row.ReportedAt, Status: row.ReportStatus, ResultReason: row.ResultReason, ResolvedAt: row.ResolvedAt}
}

// Status queries must not fetch private evidence or reviewer credentials.
func reportStatuses(q *gorm.DB) *gorm.DB {
	return q.Select("report_id", "target_type", "target_id", "reported_at", "report_status", "result_reason", "resolved_at")
}

func reportStatus(q *gorm.DB) (*spacepb.ReportStatus, error) {
	var row ContentReport
	err := reportStatuses(q).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	return row.status(), err
}

func (s *Service) ReportContent(ctx context.Context, r *spacepb.ContentReport) (*spacepb.ReportStatus, error) {
	if !p.ValidText(r.Reason, 500) {
		return nil, p.Invalid
	}
	post, all, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	if r.CommentId != "" {
		c, err := comment(s.DB.WithContext(ctx), r.PostId, r.CommentId)
		if err != nil {
			return nil, err
		}
		rel, err := s.relations(ctx, []string{c.AuthorId})
		if err != nil {
			return nil, err
		}
		if c.Deleted || rel.restricted[c.AuthorId] {
			return nil, p.Missing
		}
	}
	ref := new(spacepb.ReportStatus)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "report", r.OperationId, r, ref, func() error {
			if err := lockChain(tx, all); err != nil {
				return err
			}
			kind, id, author, body, image, version := "post", post.PostId, post.AuthorId, post.Text, post.image, post.Version
			if r.CommentId != "" {
				c, err := comment(tx, r.PostId, r.CommentId)
				if err != nil {
					return err
				}
				if c.Deleted {
					return p.Missing
				}
				kind, id, author, body, image, version = "comment", c.CommentId, c.AuthorId, c.Text, "", 1
			}
			if author == p.UID(ctx) {
				return p.Invalid
			}
			if err := p.TakeQuota(tx, "reports:"+p.UID(ctx), time.Minute, 20); err != nil {
				return err
			}
			row := ContentReport{ReportID: p.ID("rep"), Reporter: p.UID(ctx), TargetType: kind, TargetID: id, TargetVersion: version,
				TargetAuthor: author, EvidenceText: body, EvidenceImage: image, Reason: r.Reason, ReportedAt: p.Now()}
			if err := p.InsertOnce(tx, &row); err != nil {
				return err
			}
			var stored ContentReport
			err := tx.Select("report_id").Where(p.Fields{"reporter": row.Reporter, "target_id": id, "target_version": version}).Take(&stored).Error
			ref.ReportId = stored.ReportID
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return reportStatus(s.DB.WithContext(ctx).Where(p.Fields{"reporter": p.UID(ctx), "report_id": ref.ReportId}))
}

func (s *Service) reports(ctx context.Context, filter p.Fields, r *commonpb.Cursor) (*spacepb.ReportList, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || r.AfterRevision != 0 {
		return nil, p.Invalid
	}
	q := reportStatuses(s.DB.WithContext(ctx)).Where(filter)
	if at > 0 {
		q = q.Where(p.Before("reported_at", at, "report_id", id))
	}
	limit := p.Limit(r.Limit)
	var rows []ContentReport
	err = q.Order(p.Desc("reported_at")).Order(p.Desc("report_id")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(spacepb.ReportList)
	for _, row := range rows {
		if len(out.Reports) == limit {
			v := out.Reports[limit-1]
			out.Next = p.Cursor(v.ReportedAt, v.ReportId)
			break
		}
		out.Reports = append(out.Reports, row.status())
	}
	return out, nil
}

func (s *Service) ListMyReports(ctx context.Context, r *commonpb.Cursor) (*spacepb.ReportList, error) {
	return s.reports(ctx, p.Fields{"reporter": p.UID(ctx)}, r)
}

// RegisterModeration grants access only to evidence selected by an existing
// pending report. No unrestricted post, profile, or message lookup exists.
func (s *Service) RegisterModeration(mux *http.ServeMux, token string) {
	if token == "" {
		return
	}
	mux.HandleFunc("GET /admin/v1/reports", p.Admin(token, func(r *http.Request) (any, error) {
		return s.reports(r.Context(), p.Fields{"report_status": "pending"}, &commonpb.Cursor{Cursor: r.URL.Query().Get("cursor")})
	}))
	mux.HandleFunc("GET /admin/v1/reports/{id}", p.Admin(token, s.evidence))
	reviewer := "credential-" + p.Hash([]byte(token))[:16]
	mux.HandleFunc("PUT /admin/v1/reports/{id}", p.Admin(token, func(r *http.Request) (any, error) {
		var d struct {
			Status string `json:"status"`
			Reason string `json:"reason"`
		}
		if p.DecodeJSON(r.Body, &d) != nil || !p.ValidText(d.Reason, 500) || d.Status != "upheld" && d.Status != "dismissed" {
			return nil, p.Invalid
		}
		return s.resolveReport(r.Context(), r.PathValue("id"), reviewer, d.Status, d.Reason)
	}))
}

func (s *Service) evidence(r *http.Request) (any, error) {
	id := r.PathValue("id")
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	ctx := r.Context()
	var row ContentReport
	err := s.DB.WithContext(ctx).Where(p.Fields{"report_id": id, "report_status": "pending"}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	kind, target, reporter, key := row.TargetType, row.TargetID, row.Reporter, row.EvidenceImage
	v := &friendpb.Evidence{AuthorId: row.TargetAuthor, Text: row.EvidenceText, Reason: row.Reason}
	if kind == "greeting" {
		v, err = s.Friend.GreetingEvidence(p.WithIdentity(ctx, p.Identity{UID: reporter}), &friendpb.Report{GreetingId: target, UserId: v.AuthorId})
		if err != nil {
			return nil, err
		}
	}
	result := map[string]any{"report_id": id, "target_type": kind, "target_id": target, "evidence": v}
	if key != "" {
		data, err := s.Objects.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		result["image"] = &commonpb.Avatar{Data: data, ContentType: "image/jpeg"}
	}
	return result, nil
}

func (s *Service) resolveReport(ctx context.Context, id, reviewer, state, reason string) (*spacepb.ReportStatus, error) {
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		var row ContentReport
		err := p.Lock(tx).Select("target_type", "target_id", "target_version", "reporter", "report_status").
			Where(p.Fields{"report_id": id}).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return p.Missing
		}
		if err != nil {
			return err
		}
		if row.ReportStatus != "pending" {
			return p.Conflict
		}
		if state == "upheld" {
			target := row.TargetID
			switch row.TargetType {
			case "post":
				// The reviewed version alone may be removed. A subsequent edit was
				// not part of this report and requires its own review.
				if err = deletePost(ctx, tx, target, row.TargetVersion); err != nil {
					return err
				}
			case "comment":
				var ref Comment
				if err = tx.Select("post_id").Where(p.Fields{"comment_id": target}).Take(&ref).Error; err != nil {
					return err
				}
				if err = p.Lock(tx).Select("post_id").Where(p.Fields{"post_id": ref.PostID}).Take(&Post{}).Error; err != nil {
					return err
				}
				c, err := comment(tx, ref.PostID, target)
				if err != nil {
					return err
				}
				if err = deleteComment(ctx, tx, c); err != nil {
					return err
				}
			}
		}
		err = tx.Model(&ContentReport{}).Where(p.Fields{"report_id": id}).Updates(p.Fields{
			"report_status": state, "result_reason": reason, "resolved_at": p.Now(), "reviewer": reviewer, "evidence_text": "", "evidence_image": "",
		}).Error
		if err != nil {
			return err
		}
		return s.addNotice(ctx, tx, p.ID("nt"), row.Reporter, "report_resolved", "", id, "", p.Now(), 1)
	})
	if err != nil {
		return nil, err
	}
	return reportStatus(s.DB.WithContext(ctx).Where(p.Fields{"report_id": id}))
}
