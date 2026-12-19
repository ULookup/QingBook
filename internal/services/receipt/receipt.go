package receipt

import (
	"context"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"
	"gorm.io/gorm/clause"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

type Service struct {
	receiptpb.UnimplementedReceiptServer
	DB          *p.DB
	Friend      friendpb.FriendClient
	Group       grouppb.GroupClient
	Message     messagepb.MessageClient
	SnapshotTTL time.Duration
	Cache       *cache.Store
	BatchSize   int
	Window      time.Duration
	Timeout     time.Duration
	views       viewQueue
	snapshots   singleflight.Group
}

// Bound both the database result and the RPC. Even two maximum-width sequence
// numbers per span leave a page well below 1 MiB on the wire.
const rangePage = 32_768

func (s *Service) GetReadState(ctx context.Context, r *receiptpb.ReadQuery) (*receiptpb.Viewed, error) {
	scope := &commonpb.Scope{ConversationId: r.GetConversationId(), MembershipEpoch: r.GetMembershipEpoch()}
	v, err := s.BatchGetReadState(ctx, &receiptpb.ReadScopes{
		Scopes: []*commonpb.Scope{scope}, AfterStartSeq: r.GetAfterStartSeq(), Version: r.GetVersion(),
	})
	if err != nil {
		return nil, err
	}
	return v.States[0], nil
}

// BatchGetReadState checks grants again inside the Receipt trust boundary.
// A full read uses one statement for both version and intervals, including
// while ReportViewed is committing a new version on another replica.
func (s *Service) BatchGetReadState(ctx context.Context, r *receiptpb.ReadScopes) (*receiptpb.ReadStates, error) {
	if len(r.GetScopes()) == 0 || len(r.Scopes) > 100 {
		return nil, p.Invalid
	}
	if r.AfterStartSeq != 0 || r.Version != 0 {
		if len(r.Scopes) != 1 || r.VersionsOnly || r.AfterStartSeq < 1 || r.Version < 1 {
			return nil, p.Invalid
		}
	}
	directs := new(friendpb.DirectReads)
	groups := new(grouppb.ReadScopes)
	out := new(receiptpb.ReadStates)
	byID := make(map[string]*receiptpb.Viewed, len(r.Scopes))
	keys := make([]clause.Expression, 0, len(r.Scopes))
	for _, v := range r.Scopes {
		cid := v.GetConversationId()
		if !p.ValidID(cid) || byID[cid] != nil {
			return nil, p.Invalid
		}
		switch {
		case strings.HasPrefix(cid, "g-"):
			groups.Scopes = append(groups.Scopes, v)
		case strings.HasPrefix(cid, "d-") && v.MembershipEpoch == 0:
			directs.ConversationIds = append(directs.ConversationIds, cid)
		default:
			return nil, p.Invalid
		}
		byID[cid] = new(receiptpb.Viewed)
		out.States = append(out.States, byID[cid])
		keys = append(keys, clause.And(p.Eq(p.Col("read_heads", "cid"), cid), p.Eq(p.Col("read_heads", "epoch"), v.MembershipEpoch)))
	}
	if len(groups.Scopes) > 0 {
		if _, err := s.Group.BatchCheckGroupRead(ctx, groups); err != nil {
			return nil, err
		}
	}
	if len(directs.ConversationIds) > 0 {
		if _, err := s.Friend.CheckDirectReads(ctx, directs); err != nil {
			return nil, err
		}
	}
	q := s.DB.WithContext(ctx).Model(&ReadHead{}).Where(p.Eq(p.Col("read_heads", "uid"), p.UID(ctx))).Where(clause.Or(keys...))
	var rows []struct {
		CID                       string `gorm:"column:cid"`
		Version, StartSeq, EndSeq int64
	}
	if r.VersionsOnly {
		q = q.Select("cid", "version")
	} else {
		on := []clause.Expression{
			p.Eq(p.Col("read_heads", "cid"), p.Col("read_ranges", "cid")),
			p.Eq(p.Col("read_heads", "uid"), p.Col("read_ranges", "uid")),
			p.Eq(p.Col("read_heads", "epoch"), p.Col("read_ranges", "epoch")),
		}
		if r.AfterStartSeq != 0 {
			// The head must still be returned when a concurrent report has
			// merged all remaining ranges into an earlier one.
			on = append(on, p.Gt(p.Col("read_ranges", "start_seq"), r.AfterStartSeq))
		}
		join := p.Join(clause.LeftJoin, ReadRange{}, on...)
		q = q.Clauses(clause.From{Joins: []clause.Join{join}}).Select("read_heads.cid", "version", "start_seq", "end_seq").
			Order(p.Asc("read_heads.cid")).Order(p.Asc("start_seq")).Limit(rangePage + 1)
	}
	if err := q.Find(&rows).Error; err != nil {
		return nil, err
	}
	for i, v := range rows {
		dst := byID[v.CID]
		if dst == nil {
			return nil, p.Unavailable
		}
		if i == rangePage {
			out.MoreFrom = v.CID
			if n := len(dst.Ranges); n > 0 {
				dst.NextStartSeq = dst.Ranges[n-1].Start
			}
			break
		}
		dst.Version = v.Version
		if v.StartSeq > 0 {
			dst.Ranges = append(dst.Ranges, &commonpb.Span{Start: v.StartSeq, End: v.EndSeq})
		}
	}
	if r.Version != 0 && out.States[0].Version != r.Version {
		return nil, p.Conflict
	}
	return out, nil
}
