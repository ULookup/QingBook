package messagestore

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

// Report contains only row counts. Commands counts distinct operation keys,
// including claims whose original transaction still needs a retry.
type Report struct {
	Conversations int64
	Messages      int64
	Events        int64
	Reactions     int64
	Segments      int64
	Failures      int64
	Commands      int64
	Uploads       int64
	Parts         int64
	Replies       int64
}

type copyFailure struct {
	stage string
	error
}

func (e *copyFailure) Unwrap() error { return e.error }

// ReshardStage is safe for operator logs. A raw database error can contain
// credentials, a duplicate key value or the contents of a failed insert.
func ReshardStage(err error) string {
	if err == nil {
		return "complete"
	}
	var failure *copyFailure
	if errors.As(err, &failure) {
		return failure.stage
	}
	return "configuration_or_connection"
}

// Reshard copies a quiesced, migrated store into fresh, dedicated primaries.
// It never mutates the source or switches live traffic. Source writers,
// consumers, archival and relays must remain stopped through cutover.
func Reshard(ctx context.Context, source []*p.DB, sourceTables int, targets []*p.DB, targetTables int) (report Report, err error) {
	stage := "source_layout"
	defer func() {
		if err != nil {
			err = &copyFailure{stage, err}
		}
	}()
	from, err := OpenShards(ctx, source, sourceTables, false)
	if err != nil {
		return Report{}, err
	}
	stage = "target_preflight"
	to, err := newShards(targets, targetTables)
	if err != nil {
		return Report{}, err
	}
	// This also rejects the same schema opened through a different DSN.
	// Check every destination before touching any of them.
	for i, db := range targets {
		names, err := db.WithContext(ctx).Migrator().GetTables()
		if err != nil {
			return Report{}, fmt.Errorf("inventory target %d: %w", i, err)
		}
		if slices.Contains(source, db) || len(names) != 0 {
			return Report{}, fmt.Errorf("target %d must be a distinct empty database", i)
		}
	}
	stage = "source_drain"
	before, err := drained(ctx, source)
	if err != nil {
		return Report{}, err
	}
	// Validate the small mutation ledger before copying potentially large
	// timelines. A malformed or conflicting receipt cannot be repaired by
	// moving it, and this way the empty destinations remain reusable.
	stage = "source_commands"
	if err := walkCommands(ctx, from, nil); err != nil {
		return Report{}, fmt.Errorf("source command preflight: %w", err)
	}
	stage = "target_prepare"
	generation := p.ID("layout")
	for i, db := range targets {
		// A plain insert reserves this target for exactly one offline copy.
		if err := db.Migrate(ctx, []any{&ShardLayout{}}); err != nil {
			return Report{}, fmt.Errorf("prepare target %d: %w", i, err)
		}
		marker := ShardLayout{ID: 1, Route: copyingRoute, Generation: generation,
			Database: i, Databases: len(targets), Tables: targetTables}
		if err := db.WithContext(ctx).Create(&marker).Error; err != nil {
			return Report{}, fmt.Errorf("reserve target %d: %w", i, err)
		}
		start := i * targetTables
		if err := ensureTables(ctx, db, to.physical[start:start+targetTables], nil, true); err != nil {
			return Report{}, fmt.Errorf("create target %d: %w", i, err)
		}
	}

	stage = "copy"
	job := copyJob{ctx: ctx, from: from, to: to}
	report, err = job.run()
	if err != nil {
		return Report{}, fmt.Errorf("copy store: %w", err)
	}
	// Re-read the independent source and target. Check every column,
	// including binary bodies, in addition to counting target rows.
	stage = "verify"
	job.verify = true
	verified, err := job.run()
	if err != nil {
		return Report{}, fmt.Errorf("verify store: %w", err)
	}
	if report != verified {
		return Report{}, errors.New("source changed during offline copy")
	}
	if err := job.countTargets(report); err != nil {
		return Report{}, fmt.Errorf("count targets: %w", err)
	}
	stage = "source_recheck"
	after, err := drained(ctx, source)
	if err != nil {
		return Report{}, err
	}
	if !slices.Equal(before, after) {
		return Report{}, errors.New("source Outbox changed during offline copy")
	}
	// The first primary is the final gate. If any earlier update fails,
	// normal startup still refuses the incomplete generation.
	stage = "target_activate"
	for i := len(targets) - 1; i >= 0; i-- {
		result := targets[i].WithContext(ctx).Model(&ShardLayout{}).
			Where(p.Fields{"id": 1, "generation": generation, "route": copyingRoute, "db_index": i}).
			Updates(p.Fields{"route": routeVersion, "ready": true})
		if result.Error != nil {
			return Report{}, fmt.Errorf("activate target %d: %w", i, result.Error)
		}
		if result.RowsAffected != 1 {
			return Report{}, fmt.Errorf("target %d lost migration marker", i)
		}
	}
	return report, nil
}

// Completed Outbox rows are historical audit data retained on the source.
// They must never become pending through copying or a replay of this job.
func drained(ctx context.Context, dbs []*p.DB) ([]int64, error) {
	volumes := make([]int64, len(dbs))
	for i, db := range dbs {
		q := db.WithContext(ctx)
		var n int64
		if err := q.Model(&p.Outbox{}).Where(clause.Or(p.Eq("published_at", 0), p.Ne("lease_until", 0), p.Ne("lease_owner", ""))).Count(&n).Error; err != nil {
			return nil, err
		}
		if n != 0 {
			return nil, fmt.Errorf("primary %d contains pending or leased Outbox events", i)
		}
		if err := q.Model(&p.Outbox{}).Count(&volumes[i]).Error; err != nil {
			return nil, err
		}
		if err := q.Model(&p.Quota{}).Count(&n).Error; err != nil {
			return nil, err
		}
		if n != 0 {
			return nil, fmt.Errorf("primary %d contains unexpected MessageStore quotas", i)
		}
	}
	return volumes, nil
}

type copyJob struct {
	ctx      context.Context
	from, to *Shards
	verify   bool
}

func (j copyJob) run() (Report, error) {
	var report Report
	for _, sh := range j.from.physical {
		if err := j.tables(sh, &report); err != nil {
			return Report{}, fmt.Errorf("source primary %d table %d: %w", sh.Database, sh.Table, err)
		}
	}
	if err := j.commands(&report); err != nil {
		return Report{}, fmt.Errorf("commands: %w", err)
	}
	return report, nil
}

func (j copyJob) countTargets(expected Report) error {
	var counts Report
	for _, sh := range j.to.physical {
		for _, t := range []struct {
			model storageModel
			count *int64
		}{
			{TimelineHead{}, &counts.Conversations}, {Message{}, &counts.Messages},
			{ConversationEvent{}, &counts.Events}, {Reaction{}, &counts.Reactions},
			{ArchiveSegment{}, &counts.Segments}, {SendFailure{}, &counts.Failures},
			{ChatUpload{}, &counts.Uploads}, {ChatPart{}, &counts.Parts}, {ThreadReply{}, &counts.Replies},
		} {
			var n int64
			if err := sh.On(sh.DB.WithContext(j.ctx), t.model).Count(&n).Error; err != nil {
				return err
			}
			*t.count += n
		}
		if sh.Table == 0 {
			var n int64
			q := sh.DB.WithContext(j.ctx)
			if err := q.Model(&p.CommandResult{}).Count(&n).Error; err != nil {
				return err
			}
			counts.Commands += n
			if err := q.Model(&p.Outbox{}).Count(&n).Error; err != nil {
				return err
			}
			if n != 0 {
				return errors.New("unexpected Outbox records on target")
			}
		}
	}
	if counts != expected {
		return errors.New("target row counts differ")
	}
	return nil
}
