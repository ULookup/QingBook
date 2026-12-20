package space

import (
	"context"
	"errors"
	"strings"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func (c Comment) view() *spacepb.Comment {
	x := &spacepb.Comment{CommentId: c.CommentID, PostId: c.PostID, AuthorId: c.Author, Text: c.BodyText, MentionIds: splitIDs(c.Mentions),
		RootCommentId: c.RootID, ParentCommentId: c.ParentID, ReplyToUserId: c.ReplyUID, CreatedAt: c.CreatedAt, Deleted: c.Deleted}
	if x.RootCommentId == "" {
		x.RootCommentId = x.CommentId
	}
	return x
}

func comment(q *gorm.DB, post, id string) (*spacepb.Comment, error) {
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	var row Comment
	err := q.Where(p.Fields{"post_id": post, "comment_id": id}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	return row.view(), err
}

func hide(x *spacepb.Comment) {
	x.Deleted, x.AuthorId, x.Text, x.MentionIds, x.ReplyToUserId = true, "", "", nil, ""
}

func (s *Service) CreateComment(ctx context.Context, r *spacepb.CommentWrite) (*spacepb.Comment, error) {
	if !p.ValidText(r.Text, 2000) {
		return nil, p.Invalid
	}
	if err := s.mentions(ctx, r.MentionIds); err != nil {
		return nil, err
	}
	post, all, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	root, reply := "", ""
	if r.ParentCommentId != "" {
		parent, err := comment(s.DB.WithContext(ctx), r.PostId, r.ParentCommentId)
		if err != nil {
			return nil, err
		}
		rel, err := s.relations(ctx, []string{parent.AuthorId})
		if err != nil {
			return nil, err
		}
		if rel.restricted[parent.AuthorId] {
			return nil, p.Restricted
		}
		root, reply = parent.RootCommentId, parent.AuthorId
	}
	ref := new(spacepb.Comment)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "comment", r.OperationId, r, ref, func() error {
			if err := lockChain(tx, all); err != nil {
				return err
			}
			if err := p.TakeQuota(tx, "comments:"+p.UID(ctx), time.Minute, 120); err != nil {
				return err
			}
			if reply != "" {
				parent, err := comment(tx, r.PostId, r.ParentCommentId)
				if err != nil {
					return err
				}
				if parent.Deleted {
					return p.Missing
				}
			}
			ref.CommentId = p.ID("cmt")
			row := Comment{CommentID: ref.CommentId, PostID: r.PostId, Author: p.UID(ctx), BodyText: r.Text,
				Mentions: strings.Join(r.MentionIds, ","), RootID: root, ParentID: r.ParentCommentId, ReplyUID: reply, CreatedAt: p.Now()}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
			if err := tx.Model(&Post{}).Where(p.Fields{"post_id": r.PostId}).Update("comment_count", field.NewInt64("", "comment_count").Add(1)).Error; err != nil {
				return err
			}
			recipients := map[string]string{}
			for _, id := range r.MentionIds {
				recipients[id] = "mention"
			}
			if reply != "" {
				recipients[reply] = "reply"
			} else {
				recipients[post.AuthorId] = "comment"
			}
			if err := projectPost(ctx, tx, r.PostId, false); err != nil {
				return err
			}
			return s.notify(ctx, tx, r.PostId, ref.CommentId, recipients)
		})
	})
	if err != nil {
		return nil, err
	}
	if _, _, err = s.resolve(ctx, r.PostId); err != nil {
		return nil, err
	}
	c, err := comment(s.DB.WithContext(ctx), r.PostId, ref.CommentId)
	if err == nil && c.Deleted {
		hide(c)
	}
	return c, err
}

func deleteComment(ctx context.Context, tx *gorm.DB, c *spacepb.Comment) error {
	if c.Deleted {
		return nil
	}
	err := tx.Model(&Comment{}).Where(p.Fields{"comment_id": c.CommentId}).Updates(p.Fields{"deleted": true, "body_text": "", "mentions": ""}).Error
	if err != nil {
		return err
	}
	if err = tx.Model(&Post{}).Where(p.Fields{"post_id": c.PostId}).Update("comment_count", field.NewInt64("", "comment_count").Sub(1)).Error; err != nil {
		return err
	}
	return projectPost(ctx, tx, c.PostId, false)
}

func (s *Service) DeleteComment(ctx context.Context, r *spacepb.CommentDelete) (*commonpb.Empty, error) {
	post, all, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "delete_comment", r.OperationId, r, &commonpb.Empty{}, func() error {
			if err := lockChain(tx, all); err != nil {
				return err
			}
			c, err := comment(tx, r.PostId, r.CommentId)
			if err != nil {
				return err
			}
			if c.AuthorId != p.UID(ctx) && post.AuthorId != p.UID(ctx) {
				return p.Forbidden
			}
			return deleteComment(ctx, tx, c)
		})
	})
}

func (s *Service) ListComments(ctx context.Context, r *spacepb.CommentQuery) (*spacepb.Comments, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || r.RootCommentId != "" && !p.ValidID(r.RootCommentId) {
		return nil, p.Invalid
	}
	if _, _, err = s.resolve(ctx, r.PostId); err != nil {
		return nil, err
	}
	limit := p.Limit(r.Limit)
	var rows []Comment
	err = s.DB.WithContext(ctx).Where(p.Fields{"post_id": r.PostId, "root_id": r.RootCommentId}).
		Where(p.After("created_at", at, "comment_id", id)).
		Order(p.Asc("created_at")).Order(p.Asc("comment_id")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(spacepb.Comments)
	var authors []string
	for _, row := range rows {
		c := row.view()
		if len(out.Comments) == limit {
			last := out.Comments[limit-1]
			out.Next = p.Cursor(last.CreatedAt, last.CommentId)
			break
		}
		out.Comments = append(out.Comments, c)
		authors = append(authors, c.AuthorId)
		if c.ReplyToUserId != "" {
			authors = append(authors, c.ReplyToUserId)
		}
	}
	rel, err := s.relations(ctx, authors)
	if err != nil {
		return nil, err
	}
	for _, c := range out.Comments {
		if c.Deleted || rel.restricted[c.AuthorId] {
			hide(c)
		}
		if rel.restricted[c.ReplyToUserId] {
			c.ReplyToUserId = ""
		}
	}
	return out, nil
}
