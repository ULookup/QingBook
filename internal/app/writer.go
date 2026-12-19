package app

import (
	"context"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/message"
	messagestore "qingbook/internal/services/message-store"
	"qingbook/internal/writequeue"
)

// The consumer chooses a single ordered transaction by count and byte size.
// Each retry obtains fresh policy decisions before taking any database lock.
// Broker order is kept even if independent checks complete out of order.
func (a *Runtime) consumeWrites(ctx context.Context, commands []writequeue.Command) (err error) {
	if len(commands) == 0 {
		return nil
	}
	if len(commands) > 64 || len(commands) > a.Config.AppendBatch {
		return p.Invalid
	}
	entries := make([]messagestore.QueuedSend, len(commands))
	checks := make([]message.QueuedCheck, len(commands))
	for i, cmd := range commands {
		linked, span := p.Continue(cmd.Context(ctx), cmd.Parent, "message-writer.append")
		defer func() { p.Finish(span, err) }()
		entries[i] = messagestore.QueuedSend{Context: linked, Request: cmd.Send, AcceptedAt: cmd.CreatedAt}
		checks[i] = message.QueuedCheck{Context: linked, Request: cmd.Send}
	}
	start := time.Now()
	err = a.message.CheckQueued(checks, a.Config.Timeout)
	p.Observe("write_queue_authorize", time.Since(start))
	if err != nil {
		return err
	}
	for i, check := range checks {
		entries[i].PolicyError = check.Err
	}
	return a.Store.AppendQueued(ctx, entries)
}
