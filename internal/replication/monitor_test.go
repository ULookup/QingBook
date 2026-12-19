package replication

import (
	"context"
	"database/sql"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

func TestStatus(t *testing.T) {
	base := map[string]string{
		"Source_UUID":           "source",
		"Auto_Position":         "1",
		"Replica_IO_Running":    "Yes",
		"Replica_SQL_Running":   "Yes",
		"Seconds_Behind_Source": "0",
	}
	status := func(fields map[string]string, source, replica string, gtid, subset bool) state {
		s := state{up: true, readOnly: true, writable: true}
		s.evaluate(fields, source, replica, gtid, subset)
		return s
	}
	if s := status(base, "source", "spare", true, true); !s.healthy || !s.caughtUp || s.lag != 0 {
		t.Fatal(s)
	}
	// An IO receiver can be behind its primary while reporting zero SQL lag.
	if s := status(base, "source", "spare", true, false); !s.healthy || s.caughtUp || s.lag != 0 {
		t.Fatal(s)
	}
	if s := status(nil, "source", "spare", true, true); s.healthy || s.caughtUp || s.lag != -1 {
		t.Fatal(s)
	}
	for _, tc := range []struct {
		name, key, value string
		unknownLag       bool
	}{
		{"io_stopped", "Replica_IO_Running", "No", true},
		{"io_connecting", "Replica_IO_Running", "Connecting", true},
		{"sql_stopped", "Replica_SQL_Running", "No", true},
		{"null_lag", "Seconds_Behind_Source", "", true},
		{"invalid_lag", "Seconds_Behind_Source", "-2", true},
		{"anonymous", "Auto_Position", "0", false},
		{"filter", "Replicate_Wild_Ignore_Table", "timelines.%", false},
		{"channel", "Channel_Name", "another", false},
		{"wrong_shard", "Source_UUID", "other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := maps.Clone(base)
			fields[tc.key] = tc.value
			s := status(fields, "source", "spare", true, true)
			if s.healthy || tc.unknownLag != (s.lag < 0) {
				t.Fatal(s)
			}
		})
	}
	for _, s := range []state{
		status(base, "source", "source", true, true),
		status(base, "", "spare", true, true),
		status(base, "source", "spare", false, true),
	} {
		if s.healthy || s.caughtUp {
			t.Fatal(s)
		}
	}
	for _, s := range []state{{up: true, readOnly: true}, {up: true, writable: true}, {readOnly: true, writable: true}} {
		s.evaluate(base, "source", "spare", true, true)
		if s.healthy {
			t.Fatal(s)
		}
	}
}

func TestColumnsAndChannels(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		suffix string
		single bool
	}{
		{"", true}, {" WHERE 0", false}, {" UNION ALL SELECT 1, 'No', 5", false},
	} {
		rows, err := db.Query("SELECT 42 AS Extra_Column, 'Yes' AS Replica_IO_Running, NULL AS Seconds_Behind_Source" + tc.suffix)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readStatus(rows)
		rows.Close()
		if err != nil || (got != nil) != tc.single {
			t.Fatalf("status=%v error=%v", got, err)
		}
		if tc.single && (got["Replica_IO_Running"] != "Yes" || got["Seconds_Behind_Source"] != "") {
			t.Fatal(got)
		}
	}
}

func TestMonitorConfigAndMetrics(t *testing.T) {
	if m, err := New(nil, nil); err != nil {
		t.Fatal(err)
	} else {
		m.Run(context.Background())
	}
	if _, err := New(nil, []string{"secret"}); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("expected redacted error")
	}
	if _, err := New([]*p.DB{nil}, []string{"secret"}); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("expected redacted error")
	}

	// In particular, a probe failure must not leave the previous healthy sample visible.
	for _, s := range []state{
		{up: true, io: true, sql: true, readOnly: true, sourceMatch: true, caughtUp: true, writable: true, healthy: true, lag: 8},
		{lag: -1, pending: -1, unreceived: -1},
	} {
		s.report("0")
		found := 0
		metrics, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range metrics {
			if !strings.HasPrefix(m.GetName(), "qs_mysql_") {
				continue
			}
			for _, v := range m.Metric {
				if len(v.Label) != 1 || v.Label[0].GetName() != "shard" {
					t.Fatal(m.GetName())
				}
				if v.Label[0].GetValue() != "0" {
					continue
				}
				want := 0.0
				if s.healthy {
					want = 1
				}
				if m.GetName() == "qs_mysql_replica_lag_seconds" {
					want = float64(s.lag)
				}
				switch m.GetName() {
				case "qs_mysql_replica_gtid_pending":
					want = float64(s.pending)
				case "qs_mysql_replica_gtid_unreceived":
					want = float64(s.unreceived)
				}
				if v.GetGauge().GetValue() != want {
					t.Fatalf("metric %s = %v, want %v", m.GetName(), v.GetGauge().GetValue(), want)
				}
				found++
			}
		}
		if found != 11 {
			t.Fatalf("got %d gauges", found)
		}
	}
}

func TestMonitorStartupAndCancellation(t *testing.T) {
	// Construct a MySQL pool without contacting a server. Losing a standby
	// must never prevent the message service from opening its own pool.
	pool, err := sql.Open("mysql", "app@tcp(primary.invalid:3306)/test")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: pool, SkipInitializeWithVersion: true}),
		&gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	primaries := []*p.DB{{DB: db}}
	if _, err = New(primaries, []string{"bad:secret@tcp(malformed"}); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("invalid DSN was accepted or its contents were exposed")
	}
	m, err := New(primaries, []string{"monitor@tcp(standby.invalid:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if m.shards[0].replica.Stats().MaxOpenConnections != 1 {
		t.Fatal("unexpected standby connection budget")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s := m.shards[0].probe(ctx); s != (state{lag: -1, pending: -1, unreceived: -1}) {
		t.Fatal("cancelled probe retained stale status", s)
	}
	m.Run(ctx)
}

// Optional read-only integration check. Run on an idle pair so the sampled
// GTID watermark is stable. Only the caller controls any fault injection.
func TestMySQLMonitor(t *testing.T) {
	source, target := os.Getenv("QS_TEST_MYSQL_PRIMARY_DSN"), os.Getenv("QS_TEST_MYSQL_REPLICA_DSN")
	if source == "" && target == "" {
		t.Skip("[requires:replication] set QS_TEST_MYSQL_PRIMARY_DSN and QS_TEST_MYSQL_REPLICA_DSN")
	}
	if source == "" || target == "" {
		t.Fatal("both MySQL test DSNs are required")
	}
	db, err := p.Open(t.Context(), "message-store", source, "", 2)
	if err != nil {
		t.Fatal("cannot open test primary")
	}
	defer db.Close()
	m, err := New([]*p.DB{db}, []string{target})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	s := m.shards[0].probe(t.Context())
	t.Logf("replication state %+v", s)
	switch os.Getenv("QS_TEST_MYSQL_REPLICA_STATE") {
	case "":
		if !s.healthy || !s.caughtUp || s.pending != 0 || s.unreceived != 0 {
			t.Fatal("expected healthy, caught-up replica")
		}
	case "paused":
		if !s.up || !s.io || s.sql || s.healthy || s.caughtUp || s.lag != -1 || s.pending < 1 || s.unreceived != 0 {
			t.Fatal("expected stopped applier with a missing GTID")
		}
	case "receiver_paused":
		if !s.up || s.io || !s.sql || s.healthy || s.caughtUp || s.lag != -1 || s.pending < 1 || s.unreceived < 1 {
			t.Fatal("expected stopped receiver with an unreceived GTID")
		}
	case "mismatched":
		if !s.up || !s.writable || s.sourceMatch || s.caughtUp || s.healthy || s.pending != -1 || s.unreceived != -1 {
			t.Fatal("expected mismatched pair")
		}
	case "down":
		if s.up || s.healthy || s.caughtUp || !s.writable || s.lag != -1 {
			t.Fatal("expected unavailable replica")
		}
	default:
		t.Fatal("invalid QS_TEST_MYSQL_REPLICA_STATE")
	}
}

func TestPendingTransactionCount(t *testing.T) {
	for set, want := range map[string]int64{
		"": 0, "a:1": 1, "a:2-7:10-12:16,\nb:1-2": 12,
		"no-id": -1, ":1-2": -1, "a:0": -1, "a:3-2": -1, "a:1-x": -1,
		"a:1-9223372036854775807,b:1": -1, "a:9223372036854775808": -1,
	} {
		if got := transactions(set); got != want {
			t.Errorf("%q: got %d, want %d", set, got, want)
		}
	}
}
