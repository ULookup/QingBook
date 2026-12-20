package app

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/receipt"
	"qingbook/internal/writequeue"
)

func (a *Runtime) background(fn func()) {
	a.workers.Add(1)
	go func() { defer a.workers.Done(); fn() }()
}

func (a *Runtime) every(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	a.background(func() {
		for ctx.Err() == nil {
			task, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := fn(task); err != nil && ctx.Err() == nil {
				p.Count(name + "_failure")
				slog.Warn("background task failed", "task", name, "code", p.Code(err))
			}
			cancel()
			events.Pause(ctx, interval)
		}
	})
}

func projector(stage string, fn func(context.Context, p.Event) error) events.Handler {
	return func(ctx context.Context, batch []p.Event) error {
		for _, event := range batch {
			linked, span := p.Continue(ctx, event.Parent, stage)
			err := fn(p.WithIdentity(linked, p.Identity{Trace: event.Trace}), event)
			p.Finish(span, err)
			if err != nil {
				return err
			}
		}
		return nil
	}
}

func (a *Runtime) projections() map[string]events.Handler {
	return map[string]events.Handler{
		events.ProjectorGroup: a.projectConversationBatch,
		events.SpaceGroup:     projector("space.project", a.Space.Project),
		events.CalendarGroup:  projector("calendar.project", a.Calendar.ProjectMembership),
	}
}

// Project is used by the local relay and deterministic replay tests only.
func (a *Runtime) Project(ctx context.Context, batch []p.Event) error {
	shared, ranking := events.SplitTopics(batch)
	if err := projector("recommendation.project", a.Recommendation.Project)(ctx, ranking); err != nil {
		return err
	}
	for _, project := range a.projections() {
		if err := project(ctx, shared); err != nil {
			return err
		}
	}
	if a.localIndex != nil {
		a.enqueueIndex(shared)
	}
	return nil
}

func (a *Runtime) runWorkers(ctx context.Context) error {
	c := a.Config
	local := c.Role == "local"
	if c.AsyncWrites {
		// Initialize before the first broker probe or command. A first error
		// must be observable as an increment even with low traffic.
		for _, kind := range []string{"backpressure", "publish_failure", "lag_failure", "offset_failure", "consumer_restart", "decode_failure", "fetch_failure", "handle_failure", "commit_failure", "rollback"} {
			p.Add("write_queue_"+kind, 0)
		}
	}
	seeds := strings.Split(c.Kafka, ",")
	push := &events.Push{Friend: a.RPC.Friend, Group: a.RPC.Group, Bus: a.Bus}
	if local || c.Role == "recommendation" {
		a.every(ctx, "recommendation_cleanup", time.Minute, a.Recommendation.Cleanup)
	}
	var indexReady <-chan struct{}
	if a.Indexer != nil {
		indexReady = a.runIndexWorkers(ctx)
	}
	if local || c.Role == "conversation" {
		a.every(ctx, "later_reminders", c.ReminderInterval, func(ctx context.Context) error { return a.Conversation.RunLaterReminders(ctx, p.Now()) })
	}
	if local || c.Role == "calendar" {
		a.every(ctx, "meetups", time.Second, a.Calendar.RecoverMeetups)
		a.every(ctx, "cards", time.Second, a.Calendar.RecoverCards)
	}
	if local || c.Role == "reminder-worker" {
		a.every(ctx, "reminders", c.ReminderInterval, func(ctx context.Context) error { return a.Calendar.RunReminders(ctx, p.Now()) })
	}
	if local || c.Role == "assistant" {
		a.every(ctx, "ai_cleanup", time.Minute, a.Assistant.Cleanup)
		a.every(ctx, "ai_learning", time.Second, a.Assistant.LearnOnce)
	}
	if a.MemoryWorker != nil {
		a.every(ctx, "ai_memory_expiry", time.Minute, a.MemoryWorker.Cleanup)
		if a.MemoryWorker.Client != nil {
			a.every(ctx, "ai_vector_sync", time.Second, a.MemoryWorker.Sync)
			a.every(ctx, "ai_vector_reconcile", 30*time.Second, a.MemoryWorker.Reconcile)
		}
	}
	if local || c.Role == "friend" {
		a.every(ctx, "greeting", time.Second, a.Friend.RecoverGreetings)
		a.every(ctx, "greeting_reports", 10*time.Minute, a.Friend.RecoverReports)
	}
	if a.replicas != nil {
		a.background(func() { a.replicas.Run(ctx) })
	}
	if local || c.Role == "message-store" {
		a.every(ctx, "media_gc", time.Minute, a.Store.CleanupUploads)
	}
	if local || c.Role == "message-store" || c.Role == "message-writer" {
		a.every(ctx, "budget", 5*time.Second, func(ctx context.Context) error { return a.Store.RefreshBudget(ctx, c.MaxPending) })
	}
	if c.AsyncWrites && (local || c.Role == "message-writer") {
		a.background(func() {
			for ctx.Err() == nil {
				err := writequeue.Consume(ctx, c.WriteQueue, a.consumeWrites)
				if ctx.Err() == nil {
					p.Count("write_queue_consumer_restart")
					slog.Warn("message writer restarting", "code", p.Code(err))
					events.Pause(ctx, time.Second)
				}
			}
		})
	}
	if local || c.Role == "archive-worker" {
		a.every(ctx, "archive_backlog", 15*time.Second, func(ctx context.Context) error {
			return a.Store.PendingArchives(ctx, time.Now().Add(-c.HotTTL).UnixMilli())
		})
		a.background(func() {
			for ctx.Err() == nil {
				task, cancel := context.WithTimeout(ctx, 30*time.Second)
				ok, err := a.Store.ArchiveOnce(task, time.Now().Add(-c.HotTTL).UnixMilli(), 256, c.Prune)
				cancel()
				if err != nil {
					p.Count("archive_write_failure")
				}
				if !ok {
					events.Pause(ctx, c.ArchiveInterval)
				} else {
					p.Count("archived")
				}
			}
		})
	}
	if local || c.Role == "outbox-relay" {
		var deliver events.Handler
		if c.Kafka != "" {
			k, err := events.NewProducer(seeds, c.Topic)
			if err != nil {
				return err
			}
			a.producer = k
			deliver = func(ctx context.Context, b []p.Event) error {
				return k.PublishTopics(ctx, b, c.RecommendationTopic)
			}
		} else {
			deliver = func(ctx context.Context, b []p.Event) error {
				if e := a.Project(ctx, b); e != nil {
					return e
				}
				shared, _ := events.SplitTopics(b)
				return push.Process(ctx, shared)
			}
		}
		for _, db := range a.DB {
			if db.Domain == "config-center" || db.Domain == "recommendation" {
				continue
			}
			relay := &events.Relay{DB: db, Deliver: deliver}
			a.background(func() { relay.Run(ctx) })
			a.every(ctx, "cleanup_"+db.Domain, 10*time.Minute, func(ctx context.Context) error {
				// Keep a bounded diagnostic window after broker acknowledgement.
				q := db.WithContext(ctx)
				if err := q.Where(p.Gt("published_at", 0)).Where(p.Lt("published_at", time.Now().Add(-24*time.Hour).UnixMilli())).Delete(&p.Outbox{}).Error; err != nil {
					return err
				}
				if err := q.Where(p.Lt("until_ms", p.Now())).Delete(&p.Quota{}).Error; err != nil {
					return err
				}
				switch db.Domain {
				case "receipt":
					return q.Where(p.Lt("expires_at", p.Now())).Delete(&receipt.ReaderSnapshot{}).Error
				}
				return nil
			})
		}
	}
	if c.Kafka != "" {
		handlers := a.projections()
		handlers[events.PushGroup] = push.Process
		handlers[events.RecommendationGroup] = projector("recommendation.project", a.Recommendation.Project)
		if a.Indexer != nil {
			handlers[events.SearchGroup] = a.indexChanges
		}
		for group, handler := range handlers {
			if !local && "qs-"+c.Role != group {
				continue
			}
			topic := c.Topic
			if group == events.RecommendationGroup {
				topic = c.RecommendationTopic
			}
			a.background(func() {
				if group == events.SearchGroup {
					select {
					case <-ctx.Done():
						return
					case <-indexReady:
					}
				}
				for ctx.Err() == nil {
					err := events.Consume(ctx, seeds, topic, group, handler)
					if err != nil && ctx.Err() == nil {
						p.Count("consumer_restarted")
						slog.Warn("consumer restarting", "group", group, "code", p.Code(err))
						events.Pause(ctx, time.Second)
					}
				}
			})
		}
	}
	a.every(ctx, "pools", 5*time.Second, func(ctx context.Context) error {
		for _, db := range a.DB {
			stats := db.Stats()
			p.Gauges.WithLabelValues("db_in_use_" + db.Domain).Set(float64(stats.InUse))
			p.Gauges.WithLabelValues("db_wait_seconds_" + db.Domain).Set(stats.WaitDuration.Seconds())
		}
		return nil
	})
	return nil
}
