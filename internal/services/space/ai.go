package space

import (
	"context"
	"fmt"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	spacepb "qingbook/internal/services/space/proto"
)

const spaceAINotice = "开启后，其他用户可将你公开的评论或原帖选段发送给已配置的模型，用于整理观点或拟招呼。评论摘要由青书为生成者长期保存。关闭后停止使用，已发送给供应商的内容无法收回。"

func (s *Service) GetSpaceAI(ctx context.Context, _ *commonpb.Empty) (*spacepb.SpaceAI, error) {
	var row AIPolicy
	err := s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx)}).Find(&row).Error
	return &spacepb.SpaceAI{Enabled: row.Enabled, Version: row.Version, Notice: spaceAINotice}, err
}

func (s *Service) SetSpaceAI(ctx context.Context, r *spacepb.SpaceAISetting) (*spacepb.SpaceAI, error) {
	if r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "space_ai", r.OperationId, r, &commonpb.Empty{}, func() error {
			if err := p.InsertOnce(tx, &AIPolicy{UID: uid}); err != nil {
				return err
			}
			var row AIPolicy
			if err := p.Lock(tx).Where(p.Fields{"uid": uid}).Take(&row).Error; err != nil {
				return err
			}
			if row.Version != r.ExpectedVersion {
				return p.Conflict
			}
			if row.Enabled == r.Enabled {
				return nil
			}
			if err := tx.Model(&row).Updates(p.Fields{"enabled": r.Enabled, "version": row.Version + 1}).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "space.changed", Key: uid, Version: row.Version + 1, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetSpaceAI(ctx, &commonpb.Empty{})
}

func (s *Service) authorGrants(ctx context.Context, authors []string) (map[string]int64, error) {
	var rows []AIPolicy
	if err := s.DB.WithContext(ctx).Where(p.Fields{"uid": authors, "enabled": true}).Find(&rows).Error; err != nil {
		return nil, err
	}
	grants := make(map[string]int64, len(rows))
	for _, row := range rows {
		grants[row.UID] = row.Version
	}
	return grants, nil
}

// The ordinary reader checks accounts, blocks and all repost ancestors.
// AI access additionally requires that every link is still public and
// authorized. A later re-enable must not revive a revoked preview or summary.
func (s *Service) GetSpaceAISources(ctx context.Context, r *spacepb.SpaceAIQuery) (*spacepb.SpaceAISources, error) {
	post, all, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	var authors []string
	for _, link := range all {
		if link.Visibility != "public" {
			return nil, p.Forbidden
		}
		authors = append(authors, link.AuthorId)
	}
	grants, err := s.authorGrants(ctx, authors)
	if err != nil {
		return nil, err
	}
	var version strings.Builder
	for link := post; link != nil; link = all[link.RepostId] {
		grant := grants[link.AuthorId]
		if grant == 0 {
			return nil, p.Forbidden
		}
		fmt.Fprintf(&version, "%s/%d/%d;", link.PostId, link.Version, grant)
	}
	out := &spacepb.SpaceAISources{SourceVersion: p.Hash([]byte(version.String()))}
	if r.RootCommentId != "" {
		if !p.ValidID(r.RootCommentId) || r.SelectionStart != 0 || r.SelectionEnd != 0 || r.ExpectedVersion != 0 ||
			r.VerifyOnly != (len(r.CommentIds) > 0) || len(r.CommentIds) > 100 {
			return nil, p.Invalid
		}
		return out, s.commentSources(ctx, r, out)
	}
	if len(r.CommentIds) > 0 || post.RepostId != "" || post.AuthorId == p.UID(ctx) {
		return nil, p.Forbidden
	}
	out.AuthorId = post.AuthorId
	if r.VerifyOnly {
		return out, nil
	}
	if post.Version != r.ExpectedVersion {
		return nil, p.Conflict
	}
	body := []rune(post.Text)
	if r.SelectionStart < 0 || r.SelectionEnd <= r.SelectionStart || int(r.SelectionEnd) > len(body) {
		return nil, p.Invalid
	}
	out.Excerpt = string(body[r.SelectionStart:r.SelectionEnd])
	if !p.ValidText(out.Excerpt, 4096) {
		return nil, p.Invalid
	}
	return out, nil
}

// Check permissions using metadata first. Comment bodies are immutable apart
// from deletion; neither older history checks nor disallowed rows need them.
func (s *Service) commentSources(ctx context.Context, r *spacepb.SpaceAIQuery, out *spacepb.SpaceAISources) error {
	q := s.DB.WithContext(ctx)
	thread := clause.Or(p.Eq("root_id", r.RootCommentId),
		clause.And(p.Eq("root_id", ""), p.Eq("comment_id", r.RootCommentId)))
	var ids []string
	var pos key
	for {
		page := q.Select("comment_id", "author", "parent_id", "created_at", "deleted").
			Where(p.Fields{"post_id": r.PostId}).Where(thread)
		if r.VerifyOnly {
			page = page.Where(p.Fields{"comment_id": r.CommentIds})
		} else if pos.At > 0 {
			page = page.Where(p.Before("created_at", pos.At, "comment_id", pos.ID))
		}
		var rows []Comment
		if err := page.Order(p.Desc("created_at")).Order(p.Desc("comment_id")).Limit(101).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		batch, err := s.allowedComments(ctx, r.PostId, rows)
		if err != nil {
			return err
		}
		out.Partial = out.Partial || len(batch) < len(rows) || len(ids)+len(batch) > 100
		for _, c := range batch {
			if len(ids) >= 100 {
				break
			}
			ids = append(ids, c.CommentId)
			out.Comments = append(out.Comments, c)
		}
		if len(rows) <= 100 || len(ids) >= 100 {
			break
		}
		last := rows[len(rows)-1]
		pos = key{last.CreatedAt, last.CommentID}
	}
	if r.VerifyOnly {
		if len(ids) != len(r.CommentIds) {
			return p.Missing
		}
		return nil
	}
	if len(ids) == 0 {
		return nil
	}
	var bodies []Comment
	if err := q.Select("comment_id", "body_text").Where(p.Fields{"post_id": r.PostId, "comment_id": ids, "deleted": false}).Find(&bodies).Error; err != nil {
		return err
	}
	if len(bodies) != len(ids) {
		return p.Missing
	}
	text := make(map[string]string, len(ids))
	for _, row := range bodies {
		text[row.CommentID] = row.BodyText
	}
	for _, c := range out.Comments {
		c.Text = text[c.CommentId]
	}
	return nil
}

func (s *Service) allowedComments(ctx context.Context, post string, rows []Comment) ([]*spacepb.AIComment, error) {
	var authors, parentIDs []string
	for _, c := range rows {
		authors = append(authors, c.Author)
		if c.ParentID != "" {
			parentIDs = append(parentIDs, c.ParentID)
		}
	}
	parents := map[string]string{}
	if len(parentIDs) > 0 {
		var parentRows []Comment
		err := s.DB.WithContext(ctx).Select("comment_id", "author").
			Where(p.Fields{"post_id": post, "comment_id": parentIDs, "deleted": false}).Find(&parentRows).Error
		if err != nil {
			return nil, err
		}
		for _, row := range parentRows {
			parents[row.CommentID] = row.Author
			authors = append(authors, row.Author)
		}
	}
	grants, err := s.authorGrants(ctx, authors)
	if err != nil || len(grants) == 0 {
		return nil, err
	}
	rel, err := s.relations(ctx, authors)
	if err != nil {
		return nil, err
	}
	accounts, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: authors})
	if err != nil {
		return nil, err
	}
	allowed := map[string]int64{}
	for _, uid := range accounts.UserIds {
		if !rel.restricted[uid] {
			allowed[uid] = grants[uid]
		}
	}
	var out []*spacepb.AIComment
	for _, c := range rows {
		// Skip replies with an inaccessible parent instead of inferring
		// what a phrase such as "I agree" referred to.
		grant, parent := allowed[c.Author], allowed[parents[c.ParentID]]
		if c.Deleted || grant == 0 || c.ParentID != "" && parent == 0 {
			continue
		}
		out = append(out, &spacepb.AIComment{CommentId: c.CommentID, ParentCommentId: c.ParentID, CreatedAt: c.CreatedAt,
			SourceVersion: fmt.Sprintf("%d/%d", grant, parent)})
	}
	return out, nil
}
