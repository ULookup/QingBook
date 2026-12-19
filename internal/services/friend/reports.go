package friend

import (
	"context"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

func (s *Service) enqueueReport(ctx context.Context, tx *gorm.DB, id, reporter, sender string, at int64) error {
	err := tx.Create(&GreetingReportNotice{GreetingID: id, Reporter: reporter}).Error
	if p.Unique(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "greeting.reported", Key: id, Actor: sender, Users: []string{reporter}, Reference: id, Time: at})
}

// RecoverReports publishes reports retained by pre-inbox servers. The marker
// and outbox entry commit together, including during a rolling upgrade.
// The original reason and greeting stay in the owning databases.
func (s *Service) RecoverReports(ctx context.Context) error {
	type entry struct {
		id, reporter, sender string
		at                   int64
	}
	var last entry
	for {
		q := s.DB.WithContext(ctx)
		sent := q.Model(&GreetingReportNotice{}).Select("greeting_id", "reporter")
		key := []field.Expr{field.NewString("", "greeting_id"), field.NewString("", "reporter")}
		var rows []GreetingReport
		err := q.Select("greeting_id", "reporter", "reported_at").
			Where(clause.Or(p.Gt("greeting_id", last.id), clause.And(p.Eq("greeting_id", last.id), p.Gt("reporter", last.reporter)))).
			Not(field.ContainsSubQuery(key, sent)).
			Order(p.Asc("greeting_id")).Order(p.Asc("reporter")).Limit(100).Find(&rows).Error
		if err != nil {
			return err
		}
		byUser := make(map[string]map[string]*entry)
		var batch []*entry
		for _, row := range rows {
			e := &entry{id: row.GreetingID, reporter: row.Reporter, at: row.ReportedAt}
			if byUser[e.reporter] == nil {
				byUser[e.reporter] = make(map[string]*entry)
			}
			byUser[e.reporter][e.id] = e
			batch = append(batch, e)
		}
		if len(batch) == 0 {
			return nil
		}
		last = *batch[len(batch)-1]
		for uid, reports := range byUser {
			err = s.each(p.WithIdentity(ctx, p.Identity{UID: uid}), nil, func(x *pair) {
				if e := reports[x.Greeting.ID]; e != nil && x.GreetingMessage != "" && x.Greeting.From == x.other(uid) {
					e.sender = x.Greeting.From
				}
			})
			if err != nil {
				return err
			}
		}
		if err = s.DB.Write(ctx, func(tx *gorm.DB) error {
			for _, e := range batch {
				if e.sender == "" {
					p.Count("greeting_report_missing_contact")
					continue
				}
				if err := s.enqueueReport(ctx, tx, e.id, e.reporter, e.sender, e.at); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if len(batch) < 100 {
			return nil
		}
	}
}
