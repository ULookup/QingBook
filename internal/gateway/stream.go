package gateway

import (
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
)

const (
	previewInterval = 50 * time.Millisecond
	previewWait     = 2 * time.Second
)

var staleStream = status.Error(codes.FailedPrecondition, "AI_CONTEXT_STALE")

// A stream is scoped to one authenticated socket. The request ID stays
// reserved until the single writer reaches its terminal response.
type aiStream struct {
	ctx           context.Context
	cancel        context.CancelCauseFunc
	input         proto.Message
	operationID   string
	stopAck       <-chan struct{} // assigned only by an accepted stop under requestMu
	received      time.Time       // zero after the first visible text was delivered
	version       int64           // guarded by client.requestMu, -1 until previews start
	groupRevision int64           // last notification for this in-flight group request
}

type streamEvent struct {
	Version   int               `json:"protocol_version"`
	ID        string            `json:"request_id"`
	Trace     string            `json:"trace_id"`
	Operation string            `json:"operation"`
	Event     string            `json:"event"`
	Seq       int               `json:"seq"`
	Payload   map[string]string `json:"payload"`

	ctx     context.Context
	written chan struct{}
}

// Reserve synchronously, before scheduling model work. Even a stop frame
// arriving immediately after the question can find the correct operation.
// Unary IDs also occupy their position until their one response is written.
func (c *client) reserve(ctx context.Context, cmd *parsedCommand, rt route) bool {
	if !p.ValidID(cmd.ID) {
		return true
	}
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	if _, exists := c.requests[cmd.ID]; exists {
		return false
	}
	if rt.stream && cmd.err == nil {
		in, err := rt.decode(cmd.Payload)
		req, ok := in.(interface{ GetOperationId() string })
		if err != nil || !ok || !p.ValidID(req.GetOperationId()) {
			cmd.err = p.Invalid
		} else {
			work, cancel := context.WithCancelCause(ctx)
			cmd.stream = &aiStream{ctx: work, cancel: cancel, input: in, operationID: req.GetOperationId(), received: cmd.received, version: -1}
		}
	}
	if c.requests == nil {
		c.requests = make(map[string]*aiStream)
	}
	c.requests[cmd.ID] = cmd.stream
	return true
}

func (c *client) release(id string) {
	c.requestMu.Lock()
	delete(c.requests, id)
	c.requestMu.Unlock()
}

func (c *client) stopStream(data json.RawMessage, ack <-chan struct{}) (json.RawMessage, error) {
	var stop struct {
		Target    string `json:"target_request_id"`
		Operation string `json:"operation_id"`
	}
	if decode(data, &stop) != nil || !p.ValidID(stop.Target) || !p.ValidID(stop.Operation) {
		return nil, p.Invalid
	}
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	s := c.requests[stop.Target]
	if s == nil || s.operationID != stop.Operation || s.ctx.Err() != nil {
		return json.RawMessage(`{"accepted":false}`), nil
	}
	s.stopAck = ack
	s.cancel(context.Canceled)
	return json.RawMessage(`{"accepted":true}`), nil
}

// Cancel upstream immediately, but queue the stop acknowledgement before
// its target terminal. Other commands and streams need not wait for it.
func (c *client) finishStream(s *aiStream) {
	c.requestMu.Lock()
	s.cancel(nil)
	ack := s.stopAck
	c.requestMu.Unlock()
	if ack != nil {
		<-ack
	}
}

// Personal authorization has one high-water mark per connection. For
// groups, remember notifications only while a matching request is active,
// including the interval before its first metadata and progress arrive.
func (c *client) authorizationChanged(cid string, version int64) {
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	if cid == "" {
		if version <= c.authorization {
			return
		}
		c.authorization = version
	}
	for _, s := range c.requests {
		if s == nil {
			continue
		}
		if group, ok := s.input.(*assistantpb.GroupQuestion); ok {
			if cid == "" || group.ConversationId != cid {
				continue
			}
			s.groupRevision = max(s.groupRevision, version)
		} else if cid != "" {
			continue
		}
		if s.version >= 0 && s.version < version {
			s.cancel(staleStream)
		}
	}
}

func (c *client) bindVersion(s *aiStream, version int64) error {
	c.requestMu.Lock()
	defer c.requestMu.Unlock()
	s.version = version
	required := c.authorization
	if _, ok := s.input.(*assistantpb.GroupQuestion); ok {
		required = s.groupRevision
	}
	if version < required {
		s.cancel(staleStream)
	}
	return context.Cause(s.ctx)
}

// Each preview must leave the writer before this stream can enqueue another
// one. A single deadline covers both queue admission and the actual write.
func (c *client) preview(ctx context.Context, out Response, seq int, kind, value string) error {
	payload := map[string]string{}
	switch kind {
	case "delta":
		payload["text"] = value
	case "progress":
		payload["stage"] = value
	}
	wait, cancel := context.WithTimeout(ctx, previewWait)
	defer cancel()
	event := &streamEvent{Version: 1, ID: out.ID, Trace: out.Trace, Operation: out.Operation,
		Event: kind, Seq: seq, Payload: payload, ctx: wait, written: make(chan struct{})}
	select {
	case <-wait.Done():
	case c.replies <- Response{preview: event}:
		select {
		case <-wait.Done():
		case <-event.written:
			if wait.Err() == nil {
				return nil
			}
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	p.Count("ws_stream_slow")
	return context.Canceled
}

// Use typed gRPC methods. No provider JSON, tool arguments or arbitrary
// progress messages are accepted at this boundary.
func openStream(ctx context.Context, rt route, s *aiStream) (func() (proto.Message, error), int64, error) {
	api := assistantpb.NewAssistantClient(rt.conn)
	var stream grpc.ClientStream
	var recv func() (proto.Message, error)
	switch req := s.input.(type) {
	case *assistantpb.AssistantRequest:
		rpc, err := api.AskAssistantStream(ctx, req)
		if err != nil {
			return nil, 0, err
		}
		stream = rpc
		recv = func() (proto.Message, error) { return rpc.Recv() }
	case *assistantpb.GroupQuestion:
		rpc, err := api.AskGroupStream(ctx, req)
		if err != nil {
			return nil, 0, err
		}
		stream = rpc
		recv = func() (proto.Message, error) { return rpc.Recv() }
	default:
		return nil, 0, p.Invalid
	}
	headers, err := stream.Header()
	if err != nil {
		return nil, 0, err
	}
	var version int64
	if values := headers.Get("x-qingbook-ai-version"); len(values) > 0 {
		version, err = strconv.ParseInt(values[0], 10, 64)
		if err != nil || version < 0 || len(values) != 1 {
			return nil, 0, p.Unavailable
		}
	}
	return recv, version, nil
}

type streamPart struct {
	kind, value string
	final       proto.Message
}

func decodePart(request, msg proto.Message) (streamPart, error) {
	switch in := request.(type) {
	case *assistantpb.AssistantRequest:
		if v, ok := msg.(*assistantpb.AssistantUpdate); ok {
			switch x := v.GetBody().(type) {
			case *assistantpb.AssistantUpdate_Delta:
				return streamPart{kind: "delta", value: x.Delta}, nil
			case *assistantpb.AssistantUpdate_Reset_:
				if x.Reset_ {
					return streamPart{kind: "reset"}, nil
				}
			case *assistantpb.AssistantUpdate_Progress:
				switch x.Progress {
				case "thinking", "searching", "verifying", "checking_calendar", "preparing_schedule", "tool", "writing":
					return streamPart{kind: "progress", value: x.Progress}, nil
				}
			case *assistantpb.AssistantUpdate_FinalTurn:
				if x.FinalTurn != nil && x.FinalTurn.OperationId == in.OperationId && x.FinalTurn.ThreadId == in.ThreadId {
					return streamPart{final: x.FinalTurn}, nil
				}
			}
		}
	case *assistantpb.GroupQuestion:
		if v, ok := msg.(*assistantpb.GroupUpdate); ok {
			switch x := v.GetBody().(type) {
			case *assistantpb.GroupUpdate_Progress:
				if x.Progress == "searching" || x.Progress == "verifying" {
					return streamPart{kind: "progress", value: x.Progress}, nil
				}
			case *assistantpb.GroupUpdate_FinalRecord:
				if x.FinalRecord != nil && x.FinalRecord.ConversationId == in.ConversationId && x.FinalRecord.MembershipEpoch == in.MembershipEpoch && x.FinalRecord.Kind == "question" {
					return streamPart{final: x.FinalRecord}, nil
				}
			}
		}
	}
	return streamPart{}, p.Unavailable
}

// The receiver is independent of the merge timer. An RPC failure invalidates
// a queued preview before the socket writer can release it. The unbuffered
// handoff keeps slow devices subject to gRPC's normal flow control.
func (c *client) relay(ctx context.Context, rt route, s *aiStream, out Response) (json.RawMessage, error) {
	ctx, cancel := context.WithCancel(ctx)
	next, version, err := openStream(ctx, rt, s)
	if err != nil {
		cause := context.Cause(ctx)
		cancel()
		if cause != nil {
			return nil, cause
		}
		return nil, err
	}
	updates := make(chan streamPart)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(updates)
		for {
			msg, err := next()
			if err == io.EOF {
				return
			}
			if err != nil {
				s.cancel(err)
				return
			}
			part, err := decodePart(s.input, msg)
			if err != nil {
				s.cancel(err)
				return
			}
			select {
			case updates <- part:
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); <-done }()
	return c.forward(ctx, s, out, updates, version)
}

func (c *client) forward(ctx context.Context, s *aiStream, out Response, updates <-chan streamPart, version int64) (json.RawMessage, error) {
	var final proto.Message
	var pending strings.Builder
	var last time.Time
	var tick <-chan time.Time
	seq := 0
	send := func(kind, value string) error {
		seq++
		if seq == 1 {
			if err := c.bindVersion(s, version); err != nil {
				return err
			}
		}
		return c.preview(ctx, out, seq, kind, value)
	}
	flush := func() error {
		tick = nil
		if pending.Len() == 0 {
			return nil
		}
		text := pending.String()
		pending.Reset()
		last = time.Now()
		if err := send("delta", text); err != nil {
			return err
		}
		if !s.received.IsZero() && strings.TrimSpace(text) != "" {
			p.Observe("gateway_AskAssistantStream_first_delta", time.Since(s.received))
			s.received = time.Time{}
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-tick:
			if err := flush(); err != nil {
				return nil, err
			}
		case part, ok := <-updates:
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			if !ok {
				if final == nil {
					return nil, p.Unavailable
				}
				if err := flush(); err != nil {
					return nil, err
				}
				return marshalPublic(final)
			}
			if final != nil {
				return nil, p.Unavailable
			}
			if part.final != nil {
				final = part.final
				continue
			}
			switch part.kind {
			case "delta":
				if part.value == "" {
					continue
				}
				if pending.Len()+len(part.value) > 65536 {
					return nil, p.Unavailable
				}
				pending.WriteString(part.value)
				if wait := previewInterval - time.Since(last); wait <= 0 {
					if err := flush(); err != nil {
						return nil, err
					}
				} else if tick == nil {
					tick = time.After(wait)
				}
			case "reset":
				pending.Reset()
				last, tick = time.Time{}, nil
				if err := send("reset", ""); err != nil {
					return nil, err
				}
			case "progress":
				if err := send("progress", part.value); err != nil {
					return nil, err
				}
			default:
				return nil, p.Unavailable
			}
		}
	}
}
