package friend

import (
	"context"
	"slices"
	"strings"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/friend/proto"
)

// Labels are owned by one account, never part of the shared contact view.
type PrivateLabel struct {
	Owner   string `gorm:"type:varchar(80);primaryKey"`
	Peer    string `gorm:"type:varchar(80);primaryKey"`
	Alias   string `gorm:"type:varchar(256);not null"`
	Version int64
}

type PrivateGroup struct {
	Owner      string `gorm:"type:varchar(80);primaryKey;uniqueIndex:ux_label_name"`
	GroupID    string `gorm:"type:varchar(80);primaryKey"`
	Name       string `gorm:"type:varchar(128)"`
	Normalized string `gorm:"type:varchar(128);uniqueIndex:ux_label_name"`
	Version    int64
}

type LabelMembership struct {
	Owner   string `gorm:"type:varchar(80);primaryKey;index:ix_label_group"`
	Peer    string `gorm:"type:varchar(80);primaryKey"`
	GroupID string `gorm:"type:varchar(80);primaryKey;index:ix_label_group"`
}

func clearLabel(tx *gorm.DB, owner, peer string) error {
	key := p.Fields{"owner": owner, "peer": peer}
	if err := tx.Where(key).Delete(&LabelMembership{}).Error; err != nil {
		return err
	}
	return tx.Where(key).Delete(&PrivateLabel{}).Error
}

func signalLabel(ctx context.Context, tx *gorm.DB) error {
	uid := p.UID(ctx)
	return p.Emit(ctx, tx, p.Event{Kind: "contact_label.changed", Key: uid, Users: []string{uid}})
}

func (s *Service) ManageContactGroup(ctx context.Context, r *pb.GroupEdit) (*pb.ContactGroup, error) {
	name := strings.TrimSpace(r.Name)
	if r.Action != "delete" && !p.ValidText(name, 32) || r.Action == "delete" && r.Name != "" {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	ref := new(pb.ContactGroup)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "label_group", r.OperationId, r, ref, func() error {
			g := PrivateGroup{Owner: uid, GroupID: r.GroupId}
			switch r.Action {
			case "create":
				if r.GroupId != "" || r.ExpectedVersion != 0 {
					return p.Invalid
				}
				g.GroupID = p.ID("lg")
			case "rename", "delete":
				if !p.ValidID(r.GroupId) || r.ExpectedVersion < 1 {
					return p.Invalid
				}
				if err := p.Lock(tx).Where(&g).Limit(1).Find(&g).Error; err != nil {
					return err
				}
				if g.Version == 0 {
					return p.Missing
				}
				if g.Version != r.ExpectedVersion {
					return p.Conflict
				}
			default:
				return p.Invalid
			}
			ref.GroupId = g.GroupID
			if r.Action == "delete" {
				key := p.Fields{"owner": uid, "group_id": g.GroupID}
				if err := tx.Where(key).Delete(&LabelMembership{}).Error; err != nil {
					return err
				}
				if err := tx.Where(key).Delete(&PrivateGroup{}).Error; err != nil {
					return err
				}
			} else {
				g.Version++
				g.Name = name
				g.Normalized = strings.ToLower(name)
				var err error
				if r.Action == "create" {
					err = tx.Create(&g).Error
				} else {
					err = tx.Model(&g).Updates(&g).Error
				}
				if p.Unique(err) {
					return p.Conflict
				} else if err != nil {
					return err
				}
			}
			return signalLabel(ctx, tx)
		})
	})
	if err != nil {
		return nil, err
	}
	var g PrivateGroup
	err = s.DB.WithContext(ctx).Where(p.Fields{"owner": uid, "group_id": ref.GroupId}).Limit(1).Find(&g).Error
	ref.Name, ref.Version = g.Name, g.Version
	return ref, err
}

func (s *Service) SetContactLabel(ctx context.Context, r *pb.LabelWrite) (*pb.ContactLabel, error) {
	uid := p.UID(ctx)
	if uid == r.PeerId || !p.ValidID(r.PeerId) || r.Alias != "" && !p.ValidText(r.Alias, 64) || len(r.GroupIds) > 32 || r.RelationVersion < 1 {
		return nil, p.Invalid
	}
	if err := account.Contactable(ctx, s.Auth, r.PeerId); err != nil {
		return nil, err
	}
	ids := slices.Clone(r.GroupIds)
	slices.Sort(ids)
	for i, id := range ids {
		if !p.ValidID(id) || i > 0 && id == ids[i-1] {
			return nil, p.Invalid
		}
	}
	key := p.Fields{"owner": uid, "peer": r.PeerId}
	var out pb.ContactLabel
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		x, err := s.lock(ctx, tx, r.PeerId)
		if err != nil {
			return err
		}
		if !x.canSend() {
			return p.Restricted
		}
		err = s.DB.Command(ctx, tx, "set_label", r.OperationId, r, &commonpb.Empty{}, func() error {
			if r.RelationVersion != x.version {
				return p.Conflict
			}
			if len(ids) > 0 {
				var groups []PrivateGroup
				if err := p.Lock(tx).Where(p.Fields{"owner": uid, "group_id": ids}).Order(p.Asc("group_id")).Find(&groups).Error; err != nil {
					return err
				}
				if len(groups) != len(ids) {
					return p.Conflict
				}
			}
			var row PrivateLabel
			if err := tx.Where(key).Limit(1).Find(&row).Error; err != nil {
				return err
			}
			if row.Version != r.LabelVersion {
				return p.Conflict
			}
			row.Owner, row.Peer, row.Alias, row.Version = uid, r.PeerId, strings.TrimSpace(r.Alias), row.Version+1
			if err := tx.Save(&row).Error; err != nil {
				return err
			}
			if err := tx.Where(key).Delete(&LabelMembership{}).Error; err != nil {
				return err
			}
			for _, id := range ids {
				if err := tx.Create(&LabelMembership{Owner: uid, Peer: r.PeerId, GroupID: id}).Error; err != nil {
					return err
				}
			}
			return signalLabel(ctx, tx)
		})
		if err != nil {
			return err
		}
		var row PrivateLabel
		if err := tx.Where(key).Limit(1).Find(&row).Error; err != nil {
			return err
		}
		out.PeerId, out.Alias, out.Version = r.PeerId, row.Alias, row.Version
		return tx.Model(&LabelMembership{}).Where(key).Order(p.Asc("group_id")).Pluck("group_id", &out.GroupIds).Error
	})
	return &out, err
}

func (s *Service) ListContactLabels(ctx context.Context, r *pb.LabelQuery) (*pb.Labels, error) {
	uid := p.UID(ctx)
	if r.GroupId != "" && !p.ValidID(r.GroupId) || r.Limit < 0 || r.Cursor != "" && !p.ValidID(r.Cursor) {
		return nil, p.Invalid
	}
	out := new(pb.Labels)
	db := s.DB.WithContext(ctx)
	owner := p.Fields{"owner": uid}
	var groups []PrivateGroup
	if err := db.Where(owner).Order(p.Asc("group_id")).Find(&groups).Error; err != nil {
		return nil, err
	}
	for _, g := range groups {
		out.Groups = append(out.Groups, &pb.ContactGroup{GroupId: g.GroupID, Name: g.Name, Version: g.Version})
	}
	q := db.Where(owner).Where(p.Gt("peer", r.Cursor))
	if r.GroupId != "" {
		var peers []string
		if err := db.Model(&LabelMembership{}).Where(p.Fields{"owner": uid, "group_id": r.GroupId}).Where(p.Gt("peer", r.Cursor)).Order(p.Asc("peer")).Limit(p.Limit(r.Limit)+1).Pluck("peer", &peers).Error; err != nil {
			return nil, err
		}
		if len(peers) == 0 {
			return out, nil
		}
		q = q.Where(p.Fields{"peer": peers})
	}
	var rows []PrivateLabel
	limit := p.Limit(r.Limit)
	if err := q.Order(p.Asc("peer")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) > limit {
		out.Next = rows[limit-1].Peer
		rows = rows[:limit]
	}
	if len(rows) == 0 {
		return out, nil
	}
	byPeer := map[string][]string{}
	var peers []string
	for _, row := range rows {
		peers = append(peers, row.Peer)
	}
	var edges []LabelMembership
	if err := db.Where(p.Fields{"owner": uid, "peer": peers}).Order(p.Asc("group_id")).Find(&edges).Error; err != nil {
		return nil, err
	}
	for _, edge := range edges {
		byPeer[edge.Peer] = append(byPeer[edge.Peer], edge.GroupID)
	}
	active, err := s.activePeers(ctx, peers)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if active[row.Peer] {
			out.Labels = append(out.Labels, &pb.ContactLabel{PeerId: row.Peer, Alias: row.Alias, Version: row.Version, GroupIds: byPeer[row.Peer]})
		}
	}
	return out, nil
}
