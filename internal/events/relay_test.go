package events

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	p "qingbook/internal/platform"
)

func TestRelayOnlyAcknowledgesItsOwnLease(t *testing.T) {
	ctx := t.Context()
	db, err := p.Open(ctx, "relay-test", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}

	r := Relay{DB: db}
	check := func(want float64, minAge float64) {
		t.Helper()
		if err := r.Measure(ctx); err != nil {
			t.Fatal(err)
		}
		count := testutil.ToFloat64(p.Gauges.WithLabelValues("outbox_pending_" + db.Domain))
		age := testutil.ToFloat64(p.Gauges.WithLabelValues("outbox_age_seconds_" + db.Domain))
		if count != want || age < minAge || (want == 0 && age != 0) {
			t.Fatalf("pending %v, age %v, want %v pending with age >= %v", count, age, want, minAge)
		}
	}
	check(0, 0)
	now := p.Now()
	if err := p.EmitBatch(ctx, db.DB, []p.Event{{Key: "older", Time: now - 5000}, {Key: "newer", Time: now}}); err != nil {
		t.Fatal(err)
	}
	check(2, 5)

	r.Deliver = func(ctx context.Context, batch []p.Event) error {
		if len(batch) != 2 || batch[0].Key != "older" {
			t.Fatalf("unexpected delivery order: %+v", batch)
		}
		// A competing relay took over during the network call.
		return db.WithContext(ctx).Model(&p.Outbox{}).Where(p.Fields{"event_id": batch[0].ID}).
			Updates(p.Fields{"lease_owner": "other", "lease_until": p.Now() + 60000}).Error
	}
	if _, err = r.Pump(ctx); err != nil {
		t.Fatal(err)
	}
	check(1, 5)
	if n, err := r.Pump(ctx); err != nil || n != 0 {
		t.Fatalf("active lease was taken over: %d, %v", n, err)
	}
	if err := db.Model(&p.Outbox{}).Where(p.Fields{"lease_owner": "other"}).Update("lease_until", 0).Error; err != nil {
		t.Fatal(err)
	}
	r.Deliver = func(_ context.Context, batch []p.Event) error {
		if len(batch) != 1 || batch[0].Key != "older" {
			t.Fatalf("unexpected redelivery: %+v", batch)
		}
		return nil
	}
	if _, err = r.Pump(ctx); err != nil {
		t.Fatal(err)
	}
	check(0, 0)
}
