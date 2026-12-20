package assistant

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
)

type streamGroup struct {
	grouppb.GroupClient
	enabled bool
}

func (g *streamGroup) GetGroupAI(_ context.Context, q *commonpb.Scope, _ ...grpc.CallOption) (*grouppb.GroupAI, error) {
	if q.MembershipEpoch != 1 {
		return nil, p.Forbidden
	}
	return &grouppb.GroupAI{GroupVersion: 2, GroupEnabled: g.enabled}, nil
}

type streamSources struct {
	messagepb.MessageClient
	hidden, empty bool
}

func (s *streamSources) GetGroupSources(_ context.Context, q *messagepb.GroupSourceQuery, _ ...grpc.CallOption) (*messagepb.GroupSources, error) {
	if q.GroupVersion != 2 || q.Purpose != "question" || q.MembershipEpoch != 1 {
		return nil, p.Invalid
	}
	if s.empty {
		return &messagepb.GroupSources{}, nil
	}
	return &messagepb.GroupSources{Messages: []*messagepb.Item{
		{Type: "text", MessageId: "m1", Text: "报名不是周五截止，而是周四截止。", Seq: 4, ServerTime: p.Now()},
	}}, nil
}

func (s *streamSources) CheckVisible(_ context.Context, q *messagepb.Targets, _ ...grpc.CallOption) (*messagepb.Visible, error) {
	if s.hidden || q.MembershipEpoch != 1 || q.ConversationId != "g-example" || !slices.Equal(q.MessageIds, []string{"m1"}) {
		return nil, p.Missing
	}
	return &messagepb.Visible{}, nil
}

type groupReply struct {
	grpc.ServerStream
	ctx    context.Context
	header metadata.MD
	stages []string
	result *assistantpb.AIRecord
	failAt string
}

func (r *groupReply) Context() context.Context { return r.ctx }
func (r *groupReply) SetHeader(header metadata.MD) error {
	if len(r.stages) > 0 || r.header != nil {
		return p.Invalid
	}
	r.header = header
	return nil
}
func (r *groupReply) Send(u *assistantpb.GroupUpdate) error {
	if r.result != nil {
		return p.Invalid
	}
	stage := u.GetProgress()
	if u.GetFinalRecord() != nil {
		stage = "final"
	}
	if r.failAt == stage {
		return context.Canceled
	}
	r.stages = append(r.stages, stage)
	r.result = u.GetFinalRecord()
	return nil
}

func TestGroupStreamVerificationAndRecovery(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	s, _ := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var in request
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.Stream || len(in.Tools) != 0 {
			t.Error("group used personal stream")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
			"message":       message{Role: "assistant", Content: `{"points":[{"category":"answer","text":"周五截止","sources":[1]}]}`},
			"finish_reason": "stop",
		}}})
	})
	group := &streamGroup{enabled: true}
	sources := &streamSources{}
	s.DB, s.RPC.Group, s.RPC.Message = db, group, sources
	req := &assistantpb.GroupQuestion{ConversationId: "g-example", MembershipEpoch: 1, Question: "报名何时截止？", OperationId: "ask-1"}
	q := &assistantpb.AIHistoryQuery{ConversationId: req.ConversationId, MembershipEpoch: 1, OperationId: req.OperationId}
	history := func(ctx context.Context, query *assistantpb.AIHistoryQuery, n int) *assistantpb.AIRecord {
		t.Helper()
		out, err := s.ListAIHistory(ctx, query)
		if err != nil || len(out.Records) != n || out.Next != "" {
			t.Fatalf("history %v, %v", out, err)
		}
		if n == 0 {
			return nil
		}
		return out.Records[0]
	}
	// Failed delivery before the model starts must release the claim.
	for _, stage := range []string{"searching", "verifying"} {
		if err = s.AskGroupStream(req, &groupReply{ctx: ctx, failAt: stage}); err != context.Canceled {
			t.Fatal(err)
		}
		history(ctx, q, 0)
	}
	if requests.Load() != 0 {
		t.Fatal("started model after send error")
	}
	// A lost final send leaves a complete, recoverable record.
	lost := &groupReply{ctx: ctx, failAt: "final"}
	if err = s.AskGroupStream(req, lost); err != context.Canceled || !slices.Equal(lost.stages, []string{"searching", "verifying"}) {
		t.Fatal("lost final", lost.stages, err)
	}
	saved := history(ctx, q, 1)
	if saved.RecordId == "" || saved.Answer != "报名不是周五截止，而是周四截止" || !slices.Equal(saved.SourceIds, []string{"m1"}) {
		t.Fatal("unverified answer", saved)
	}
	replay := &groupReply{ctx: ctx}
	if err = s.AskGroupStream(req, replay); err != nil || replay.header != nil || !slices.Equal(replay.stages, []string{"final"}) || !proto.Equal(saved, replay.result) || requests.Load() != 1 {
		t.Fatal("stream replay", replay, err)
	}
	other := proto.Clone(req).(*assistantpb.GroupQuestion)
	other.Question = "别的问题"
	if err = s.AskGroupStream(other, &groupReply{ctx: ctx}); err != p.Duplicate {
		t.Fatal("operation reused", err)
	}
	history(p.WithIdentity(ctx, p.Identity{UID: "other"}), q, 0)
	history(ctx, &assistantpb.AIHistoryQuery{ConversationId: "g-else", MembershipEpoch: 1, OperationId: q.OperationId}, 0)
	sources.hidden = true
	history(ctx, q, 0)
	sources.hidden = false
	for _, invalid := range []*assistantpb.AIHistoryQuery{
		{Limit: 1}, {Cursor: p.Cursor(p.Now(), "id")}, {MessageId: "m1"}, {OperationId: "invalid op"},
	} {
		query := proto.Clone(q).(*assistantpb.AIHistoryQuery)
		proto.Merge(query, invalid)
		if _, err = s.ListAIHistory(ctx, query); err != p.Invalid {
			t.Errorf("accepted %v, %v", query, err)
		}
	}
	if _, err = s.ListAIHistory(ctx, &assistantpb.AIHistoryQuery{PostId: "post", RootCommentId: "root", OperationId: q.OperationId}); err != p.Invalid {
		t.Fatal("queried comment by operation", err)
	}
	if _, err = s.ListAIHistory(ctx, &assistantpb.AIHistoryQuery{ConversationId: q.ConversationId, MembershipEpoch: 2, OperationId: q.OperationId}); err != p.Forbidden {
		t.Fatal("ignored epoch", err)
	}
	group.enabled = false
	history(ctx, q, 1)
	replay = &groupReply{ctx: ctx}
	if err = s.AskGroupStream(req, replay); err != nil || replay.header != nil || !proto.Equal(saved, replay.result) {
		t.Fatal("revocation blocked a readable replay", err)
	}
	req.OperationId = "ask-2"
	if err = s.AskGroupStream(req, &groupReply{ctx: ctx}); err != p.Forbidden {
		t.Fatal("disabled group generated an answer", err)
	}
	group.enabled = true
	sources.empty = true
	empty := &groupReply{ctx: ctx}
	if err = s.AskGroupStream(req, empty); err != nil || empty.result.GetRecordId() != "" || empty.result.GetAnswer() != noEvidence || requests.Load() != 1 {
		t.Fatal("empty evidence", empty, err)
	}
	sources.empty = false
	reply := &groupReply{ctx: ctx}
	if err = s.AskGroupStream(req, reply); err != nil || !slices.Equal(reply.stages, []string{"searching", "verifying", "final"}) || reply.result.GetRecordId() == saved.RecordId || requests.Load() != 2 {
		t.Fatal("normal stream", reply, err)
	}
	if !slices.Equal(reply.header.Get("x-qingbook-ai-version"), []string{"2"}) {
		t.Fatal("wrong group authorization version")
	}
	if _, err = s.DeleteAIRecord(ctx, &assistantpb.AIRecordID{RecordId: saved.RecordId}); err != nil {
		t.Fatal(err)
	}
	history(ctx, q, 0)
}
