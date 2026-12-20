package assistant

import (
	"context"
	"encoding/json"
	"time"

	"golang.org/x/sync/errgroup"

	p "qingbook/internal/platform"
	calendarpb "qingbook/internal/services/calendar/proto"
)

// One question may overlap two independent reads. All questions also share
// the instance budget so a burst of tool calls cannot multiply RPC load by four.
const readParallelism = 2

// readBatch receives only validated, read-only calls. The result positions
// belong to the model's original call IDs, regardless of RPC completion order.
func (s *Service) readBatch(ctx context.Context, calls []toolCall, inputs []toolInput, loc *time.Location) ([]message, error) {
	results := make([]message, len(calls))
	var now string
	// The user is bound by ctx. Coalesce normalized windows only within this
	// batch, never across accounts, turns or even separate model rounds.
	windows := make(map[[2]int64]int)
	reads := make([]int, 0, len(inputs))
	var duplicates [][2]int
	for i, input := range inputs {
		results[i] = message{Role: "tool", CallID: calls[i].ID}
		q := input.availability
		if q == nil {
			if calls[i].Function.Name != "current_time" {
				return nil, toolRejected
			}
			if now == "" {
				now = time.Now().In(loc).Format(time.RFC3339)
			}
			results[i].Content = now
			continue
		}
		key := [2]int64{q.FromTime, q.ToTime}
		if first, ok := windows[key]; ok {
			duplicates = append(duplicates, [2]int{i, first})
			continue
		}
		windows[key] = i
		reads = append(reads, i)
	}

	// The usual single lookup needs no worker or group. In both paths the
	// caller owns the exchange and publishes it only after every read succeeds.
	var err error
	if len(reads) == 1 {
		i := reads[0]
		results[i].Content, err = s.readAvailability(ctx, inputs[i].availability)
	} else if len(reads) > 1 {
		group, work := errgroup.WithContext(ctx)
		group.SetLimit(readParallelism)
		for _, i := range reads {
			group.Go(func() error {
				body, err := s.readAvailability(work, inputs[i].availability)
				results[i].Content = body
				return err
			})
		}
		err = group.Wait()
	}
	if ctx.Err() != nil {
		return nil, modelFailure(ctx)
	}
	if err != nil {
		return nil, err
	}
	if len(duplicates) > 0 {
		p.Add("ai_tool_read_coalesced", len(duplicates))
	}
	for _, pair := range duplicates {
		results[pair[0]].Content = results[pair[1]].Content
	}
	return results, nil
}

func (s *Service) readAvailability(ctx context.Context, q *calendarpb.CalendarQuery) (body string, err error) {
	if s.readSlots == nil || s.RPC.Calendar == nil {
		return "", p.Unavailable
	}
	start := time.Now()
	select {
	case s.readSlots <- struct{}{}:
		defer func() { <-s.readSlots }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	// A canceled waiter may have acquired a free slot at the same time.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// The gRPC request boundary cannot recover a panic in a child goroutine.
	defer func() {
		if recover() != nil {
			p.Count("tool_read_panic")
			body, err = "", p.Unavailable
		}
	}()
	p.Observe("ai_tool_read_wait", time.Since(start))
	page, err := s.RPC.Calendar.CheckAvailability(ctx, q)
	if err != nil {
		return "", err
	}
	if page == nil {
		return "", p.Unavailable
	}
	data, _ := json.Marshal(map[string]bool{"busy": page.Busy})
	return string(data), nil
}
