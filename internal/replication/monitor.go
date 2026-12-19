// Package replication inspects the MySQL disaster recovery replicas for message
// shards. Its connections are never used for serving reads or deciding failover.
package replication

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	p "qingbook/internal/platform"
)

func gauge(name, help string) *prometheus.GaugeVec {
	return promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "qs_mysql_" + name, Help: help}, []string{"shard"})
}

var (
	up          = gauge("replica_up", "Could read MySQL replica status on the last probe.")
	ioThread    = gauge("replica_io_running", "MySQL replica receiver is connected to its source.")
	sqlThread   = gauge("replica_sql_running", "MySQL replica SQL applier is running.")
	readOnly    = gauge("replica_read_only", "Replica has both read_only and super_read_only enabled.")
	sourceMatch = gauge("replica_source_match", "Replica source UUID matches the configured primary.")
	lag         = gauge("replica_lag_seconds", "Seconds_Behind_Source, or -1 if unknown or replication is stopped.")
	caughtUp    = gauge("replica_gtid_caught_up", "Replica executed the sampled primary GTID set.")
	pending     = gauge("replica_gtid_pending", "Transactions from the sampled primary not yet executed, or -1 if unknown.")
	unreceived  = gauge("replica_gtid_unreceived", "Outstanding source transactions absent from the sampled retrieved set, or -1 if unknown.")
	writable    = gauge("primary_writable", "Primary is reachable with both read-only flags disabled.")
	healthy     = gauge("replica_healthy", "Single unfiltered GTID channel is live, correctly paired and read-only. Check lag separately.")
)

type pair struct {
	label            string
	primary, replica *sql.DB
}

// Monitor owns only the read-only probe connections. Each process exports a
// fixed set of shard numbers. Addresses, UUIDs and SQL errors are never labels.
type Monitor struct{ shards []pair }

// New validates the monitor's configuration without making startup depend on
// replica availability. Empty replicaDSNs disables monitoring.
func New(primaries []*p.DB, replicaDSNs []string) (*Monitor, error) {
	m := &Monitor{}
	if len(replicaDSNs) == 0 {
		return m, nil
	}
	if len(replicaDSNs) != len(primaries) || len(primaries) > 64 {
		return nil, errors.New("one replica DSN is required per message shard")
	}
	for i, dsn := range replicaDSNs {
		s, err := newPair(primaries[i], dsn)
		if err != nil {
			m.Close()
			return nil, errors.New("invalid MySQL replication configuration for shard " + strconv.Itoa(i))
		}
		s.label = strconv.Itoa(i)
		m.shards = append(m.shards, s)
	}
	return m, nil
}

func newPair(primary *p.DB, dsn string) (pair, error) {
	if primary == nil || primary.DB == nil || primary.Dialector.Name() != "mysql" {
		return pair{}, errors.New("expected MySQL primary")
	}
	db, err := primary.DB.DB()
	if err != nil {
		return pair{}, err
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.Net != "tcp" || cfg.User == "" || cfg.Addr == "" {
		return pair{}, errors.New("expected MySQL replica DSN")
	}
	cfg.Timeout = time.Second
	cfg.ReadTimeout = time.Second
	cfg.WriteTimeout = time.Second
	cfg.MultiStatements = false
	cfg.AllowAllFiles = false
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return pair{}, err
	}
	replica := sql.OpenDB(connector)
	replica.SetMaxOpenConns(1)
	replica.SetMaxIdleConns(1)
	replica.SetConnMaxLifetime(3 * time.Minute)
	return pair{primary: db, replica: replica}, nil
}

// Run samples each shard independently. An inaccessible replica should have
// no effect on readiness or on the freshness of any other shard's metrics.
func (m *Monitor) Run(ctx context.Context) {
	defer m.Close()
	var workers sync.WaitGroup
	for _, s := range m.shards {
		workers.Go(func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for ctx.Err() == nil {
				start := time.Now()
				s.probe(ctx).report(s.label)
				p.Observe("replication_probe", time.Since(start))
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
	workers.Wait()
}

func (m *Monitor) Close() {
	for _, s := range m.shards {
		_ = s.replica.Close()
	}
}

type state struct {
	up, io, sql, readOnly, sourceMatch, caughtUp, writable, healthy bool
	lag, pending, unreceived                                        int64
}

func (s state) report(label string) {
	set := func(g *prometheus.GaugeVec, ok bool) {
		v := 0.0
		if ok {
			v = 1
		}
		g.WithLabelValues(label).Set(v)
	}
	set(up, s.up)
	set(ioThread, s.io)
	set(sqlThread, s.sql)
	set(readOnly, s.readOnly)
	set(sourceMatch, s.sourceMatch)
	set(caughtUp, s.caughtUp)
	set(writable, s.writable)
	set(healthy, s.healthy)
	lag.WithLabelValues(label).Set(float64(s.lag))
	pending.WithLabelValues(label).Set(float64(s.pending))
	unreceived.WithLabelValues(label).Set(float64(s.unreceived))
}

// Count normalized MySQL 8.0 GTID intervals, including disjoint intervals
// after a source change. Unknown formats must not look like a gap of zero.
func transactions(set string) int64 {
	if set == "" {
		return 0
	}
	var count int64
	for entry := range strings.SplitSeq(set, ",") {
		source, ranges, ok := strings.Cut(strings.TrimSpace(entry), ":")
		if !ok || source == "" {
			return -1
		}
		for interval := range strings.SplitSeq(ranges, ":") {
			lower, upper, span := strings.Cut(interval, "-")
			if !span {
				upper = lower
			}
			lo, err1 := strconv.ParseInt(lower, 10, 64)
			hi, err2 := strconv.ParseInt(upper, 10, 64)
			if err1 != nil || err2 != nil || lo < 1 || hi < lo || count > math.MaxInt64-(hi-lo+1) {
				return -1
			}
			count += hi - lo + 1
		}
	}
	return count
}

// Sample the primary first, then distinguish a slow receiver from a slow
// applier. The two standby samples can differ slightly while writes continue.
// Use parameters so GTID sets never appear as metric labels or in query text.
func (s pair) probe(ctx context.Context) state {
	v := state{lag: -1, pending: -1, unreceived: -1}
	var uuid, gtids string
	var primaryGTID bool
	source, cancel := context.WithTimeout(ctx, time.Second)
	err := s.primary.QueryRowContext(source,
		"SELECT @@server_uuid, @@global.gtid_executed, @@global.gtid_mode='ON', NOT @@global.read_only AND NOT @@global.super_read_only").
		Scan(&uuid, &gtids, &primaryGTID, &v.writable)
	cancel()
	if err != nil {
		uuid, gtids, primaryGTID, v.writable = "", "", false, false
	}

	target, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	rows, err := s.replica.QueryContext(target, "SHOW REPLICA STATUS")
	if err != nil {
		return v
	}
	fields, err := readStatus(rows)
	rows.Close() // release the monitor's single connection before the SELECT
	if err != nil {
		return v
	}
	var replicaUUID, missing, absent string
	var replicaGTID bool
	retrieved, hasSet := fields["Retrieved_Gtid_Set"]
	err = s.replica.QueryRowContext(target,
		"SELECT @@server_uuid, @@global.gtid_mode='ON', @@global.read_only AND @@global.super_read_only, "+
			"GTID_SUBTRACT(?, @@global.gtid_executed), GTID_SUBTRACT(GTID_SUBTRACT(?, @@global.gtid_executed), ?)",
		gtids, gtids, retrieved).Scan(&replicaUUID, &replicaGTID, &v.readOnly, &missing, &absent)
	if err != nil {
		return v
	}
	v.up = true
	v.evaluate(fields, uuid, replicaUUID, primaryGTID && replicaGTID, missing == "")
	if v.sourceMatch && primaryGTID && replicaGTID {
		v.pending = transactions(missing)
		if hasSet {
			v.unreceived = transactions(absent)
		}
	}
	return v
}

// MySQL may add or reorder columns across versions. An absent or ambiguous
// channel is unhealthy even though the replica itself is reachable.
func readStatus(rows *sql.Rows) (map[string]string, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if !rows.Next() {
		return nil, rows.Err()
	}
	values := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range values {
		ptrs[i] = &values[i]
	}
	if err = rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	if rows.Next() {
		return nil, nil
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	fields := make(map[string]string, len(cols))
	for i, c := range cols {
		fields[c] = values[i].String
	}
	return fields, nil
}

func (v *state) evaluate(f map[string]string, primary, replica string, gtid, subset bool) {
	v.io = f["Replica_IO_Running"] == "Yes"
	v.sql = f["Replica_SQL_Running"] == "Yes"
	v.sourceMatch = primary != "" && replica != "" && primary != replica && f["Source_UUID"] == primary
	v.lag = -1
	if n, e := strconv.ParseInt(f["Seconds_Behind_Source"], 10, 64); e == nil && n >= 0 && v.io && v.sql {
		v.lag = n
	}
	// Filtered transactions may have applied GTIDs without their row changes.
	full := gtid && f["Auto_Position"] == "1" && f["Channel_Name"] == ""
	for _, field := range []string{"Replicate_Do_DB", "Replicate_Ignore_DB", "Replicate_Do_Table", "Replicate_Ignore_Table", "Replicate_Wild_Do_Table", "Replicate_Wild_Ignore_Table", "Replicate_Rewrite_DB", "Replicate_Ignore_Server_Ids"} {
		if f[field] != "" {
			full = false
		}
	}
	v.caughtUp = v.sourceMatch && full && subset
	v.healthy = v.up && v.writable && v.readOnly && v.sourceMatch && full && v.lag >= 0
}
