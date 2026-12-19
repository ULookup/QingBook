// Package events separates durable, at-least-once work from lossy online hints.
package events

import (
	"context"
	"encoding/json"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

type Handler func(context.Context, []p.Event) error

type Relay struct {
	DB      *p.DB
	Deliver Handler
}

// Pump leases a short batch under row locks, releases the transaction before
// Kafka IO, and only marks rows after broker acknowledgement. A failed or
// expired lease may cause redelivery, never early removal.
func (r *Relay) Pump(ctx context.Context) (int, error) {
	var batch []p.Event
	var ids []string
	owner := p.Random(16)
	now := p.Now()
	err := r.DB.Write(ctx, func(tx *gorm.DB) error {
		var rows []p.Outbox
		err := p.SkipLocked(tx).Select("payload").Where(p.Fields{"published_at": 0}).
			Where(p.Lte("lease_until", now)).Order(p.Asc("occurred_at")).Order(p.Asc("event_id")).
			Limit(256).Find(&rows).Error
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, row := range rows {
			var e p.Event
			if err := json.Unmarshal(row.Payload, &e); err != nil {
				return err
			}
			batch = append(batch, e)
			ids = append(ids, e.ID)
		}
		return tx.Model(&p.Outbox{}).Where(p.Fields{"event_id": ids}).
			Updates(p.Fields{"lease_owner": owner, "lease_until": now + 30000}).Error
	})
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	ack, cancel := context.WithTimeout(ctx, 15*time.Second)
	publishErr := r.Deliver(ack, batch)
	cancel()
	var published, lease int64
	if publishErr == nil {
		published = p.Now()
	} else {
		lease = p.Now() + 1000
		p.Count("relay_failure")
	}
	err = r.DB.WithContext(ctx).Model(&p.Outbox{}).Where(p.Fields{"lease_owner": owner, "event_id": ids}).
		Updates(p.Fields{"published_at": published, "lease_until": lease, "lease_owner": ""}).Error
	if err != nil {
		return 0, err
	}
	return len(batch), publishErr
}

func (r *Relay) Measure(ctx context.Context) error {
	var pending struct{ Total, Oldest int64 }
	at := field.NewInt64("", "occurred_at")
	err := r.DB.WithContext(ctx).Model(&p.Outbox{}).
		Clauses(p.Project(at.Count().As("total"), at.Min().As("oldest"))).
		Where(p.Fields{"published_at": 0}).Find(&pending).Error
	if err != nil {
		return err
	}
	var age float64
	if pending.Total > 0 {
		age = float64(max(0, p.Now()-pending.Oldest)) / 1000
	}
	p.Gauges.WithLabelValues("outbox_age_seconds_" + r.DB.Domain).Set(age)
	p.Gauges.WithLabelValues("outbox_pending_" + r.DB.Domain).Set(float64(pending.Total))
	return nil
}

func (r *Relay) Run(ctx context.Context) {
	next := time.Time{}
	for ctx.Err() == nil {
		if time.Now().After(next) {
			if r.Measure(ctx) != nil {
				p.Count("outbox_measure_failure")
			}
			next = time.Now().Add(5 * time.Second)
		}
		n, e := r.Pump(ctx)
		if e != nil {
			p.Count("outbox_error")
			Pause(ctx, time.Second)
		} else if n == 0 {
			Pause(ctx, 100*time.Millisecond)
		}
	}
}

func Pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
