package app

import (
	"context"

	"go.opentelemetry.io/otel/trace"

	p "qingbook/internal/platform"
)

// Only the conversation high-water mark can be coalesced. A personal change
// still owns its event ID, user revision, trace and notification. Do not modify
// the shared batch: other projectors and Push may still consume it locally.
func (a *Runtime) projectConversationBatch(ctx context.Context, batch []p.Event) error {
	heads := make(map[string]int64)
	var spans []trace.Span
	n := 0
	for i := range batch {
		event := &batch[i]
		if event.Kind != "conversation.changed" {
			continue
		}
		n++
		heads[event.CID] = max(heads[event.CID], event.Seq)
		if _, span := p.Continue(ctx, event.Parent, "conversation.project"); span != nil {
			spans = append(spans, span)
		}
	}
	individual := projector("conversation.project", a.Conversation.Project)
	if n == 0 {
		return individual(ctx, batch)
	}
	err := a.Conversation.ProjectHeads(ctx, heads)
	for _, span := range spans {
		p.Finish(span, err)
	}
	if err != nil {
		return err
	}
	p.Add("conversation_projected_heads", len(heads))
	p.Add("conversation_merged_events", n-len(heads))
	if n == len(batch) {
		return nil
	}
	// Preserve input order for all personal changes, including multiple
	// revisions for one recipient interleaved with conversation events.
	for i := range batch {
		if batch[i].Kind != "conversation.changed" {
			if err := individual(ctx, batch[i:i+1]); err != nil {
				return err
			}
		}
	}
	return nil
}
