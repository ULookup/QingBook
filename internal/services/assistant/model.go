// Package assistant mediates all model interaction. Assistant conversations,
// personal memory and ephemeral group completion are independent inputs.
package assistant

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
	spacepb "qingbook/internal/services/space/proto"
)

// Clients limits the assistant to its own downstream services.
type Clients struct {
	Auth         authpb.AuthClient
	Calendar     calendarpb.CalendarClient
	ConfigCenter configcenterpb.ConfigCenterClient
	Friend       friendpb.FriendClient
	Space        spacepb.SpaceClient
	Group        grouppb.GroupClient
	Message      messagepb.MessageClient
}

type Service struct {
	assistantpb.UnimplementedAssistantServer
	memoryServices
	DB        *p.DB
	RPC       Clients
	token     string
	client    *http.Client
	loopback  bool
	slots     chan struct{}
	readSlots chan struct{}
	versions  modelVersionChecks
}

var (
	busy     = status.Error(codes.ResourceExhausted, "AI_BUSY")
	failed   = status.Error(codes.Unavailable, "MODEL_UNAVAILABLE")
	timedOut = status.Error(codes.DeadlineExceeded, "MODEL_TIMEOUT")
	obsolete = status.Error(codes.FailedPrecondition, "AI_CONTEXT_STALE")
	tooLarge = status.Error(codes.InvalidArgument, "CONTEXT_TOO_LARGE")
	expired  = status.Error(codes.FailedPrecondition, "ACTION_EXPIRED")
)

func New(db *p.DB, clients Clients, token string, loopback bool, concurrency int) *Service {
	dialer := &net.Dialer{Timeout: 4 * time.Second, Control: func(network, address string, _ syscall.RawConn) error {
		addr, err := netip.ParseAddrPort(address)
		if err != nil || !modelconfig.AllowedIP(addr.Addr(), loopback) {
			return p.Forbidden
		}
		return nil
	}}
	tr := &http.Transport{DialContext: dialer.DialContext, MaxIdleConns: 16, MaxIdleConnsPerHost: 8,
		IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: 4 * time.Second, MaxResponseHeaderBytes: 32 << 10,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Service{
		DB: db, RPC: clients, token: token, client: client, loopback: loopback,
		slots:     make(chan struct{}, max(1, concurrency)),
		readSlots: make(chan struct{}, max(readParallelism, concurrency)),
	}
}

func (s *Service) Close() { s.client.CloseIdleConnections() }

func (s *Service) settings(ctx context.Context, versionOnly bool) (*configcenterpb.ModelConfig, error) {
	if s.token == "" {
		return nil, modelconfig.Disabled
	}
	// Service discovery can stall during a configuration-center outage.
	// Never spend the model's entire inference budget on a missing snapshot.
	lookup, cancel := context.WithTimeout(ctx, modelConfigTimeout)
	defer cancel()
	var c *configcenterpb.ModelConfig
	var err error
	if versionOnly {
		c, err = s.checkModelVersion(lookup)
	} else {
		c, err = s.RPC.ConfigCenter.ReadModelConfig(lookup, &configcenterpb.ModelAccess{Token: s.token})
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if p.Code(err) == "AI_DISABLED" {
		return nil, modelconfig.Disabled
	}
	if err != nil || c.GetSettings().GetVersion() < 1 {
		p.Count("model_config_read_failure")
		return nil, p.Unavailable
	}
	if !versionOnly {
		if modelconfig.Validate(c, s.loopback) != nil {
			return nil, failed
		}
		// A rolling upgrade may still reach an older ConfigCenter.
		modelconfig.ApplyAgentDefaults(c.Settings)
	}
	return c, nil
}

// Each invocation has a per-process concurrency bound in addition to the
// durable per-account quota. No IM request takes a model slot.
func (s *Service) acquire() error {
	select {
	case s.slots <- struct{}{}:
		p.Gauges.WithLabelValues("ai_inflight").Inc()
		return nil
	default:
		return busy
	}
}
func (s *Service) release() {
	<-s.slots
	p.Gauges.WithLabelValues("ai_inflight").Dec()
}

type functionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}
type toolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function functionCall `json:"function"`
}
type message struct {
	Role    string     `json:"role"`
	Content string     `json:"content"`
	Calls   []toolCall `json:"tool_calls,omitempty"`
	CallID  string     `json:"tool_call_id,omitempty"`
}
type request struct {
	Stream    bool              `json:"stream,omitempty"`
	Model     string            `json:"model"`
	Messages  []message         `json:"messages"`
	MaxTokens int32             `json:"max_tokens"`
	Tools     []tool            `json:"tools,omitempty"`
	Thinking  map[string]string `json:"thinking,omitempty"`
}

// Budget the actual provider fields along with the messages and tools.
// Flash needs no reasoning transcript between tool rounds.
func modelRequest(c *configcenterpb.ModelSettings) request {
	r := request{Model: c.Model, MaxTokens: c.MaxOutputTokens}
	if c.Model == "deepseek-flash" {
		r.Thinking = map[string]string{"type": "disabled"}
	}
	return r
}

type response struct {
	Choices []struct {
		Message message `json:"message"`
		Finish  string  `json:"finish_reason"`
	} `json:"choices"`
}

const maxResponse = 1 << 20

// The serialized request (including roles, tools, escaped user text and
// tool results) is measured before every round. No provider-specific token
// estimate is treated as a hard limit.
func (s *Service) requestModel(ctx context.Context, c *configcenterpb.ModelConfig, in request) (*http.Response, error) {
	data, err := json.Marshal(in)
	if err != nil || len(data) > int(c.Settings.ContextBytes) {
		return nil, tooLarge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Settings.Endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, failed
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.ApiKey)
	if in.Stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	p.Count("model_request")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, modelFailure(ctx)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			p.Count("model_throttled")
		}
		return nil, failed
	}
	return resp, nil
}

func modelFailure(ctx context.Context) error {
	if ctx.Err() == context.DeadlineExceeded {
		return timedOut
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return failed
}

func (s *Service) generate(ctx context.Context, c *configcenterpb.ModelConfig, in request) (message, error) {
	start := time.Now()
	defer func() { p.Observe("model_api", time.Since(start)) }()
	resp, err := s.requestModel(ctx, c, in)
	if err != nil {
		return message{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	var out response
	if err != nil || len(body) > maxResponse || !utf8.Valid(body) || json.Unmarshal(body, &out) != nil || len(out.Choices) != 1 {
		return message{}, modelFailure(ctx)
	}
	choice := out.Choices[0]
	if choice.Finish != "" && choice.Finish != "stop" && choice.Finish != "tool_calls" ||
		len(c.ApiKey) >= 8 && bytes.Contains(body, []byte(c.ApiKey)) {
		return message{}, failed
	}
	return checkedMessage(choice.Message, c.ApiKey)
}

const (
	maxReplyRunes = 16384
	maxReplyBytes = 65536
	maxToolCalls  = 4
	maxToolArgs   = 8192
)

func checkedMessage(m message, key string) (message, error) {
	if m.Role != "assistant" || m.CallID != "" || len(m.Calls) > maxToolCalls ||
		len(m.Calls) == 0 && !p.ValidText(m.Content, maxReplyRunes) || len(m.Content) > maxReplyBytes ||
		strings.Contains(m.Content, key) {
		return message{}, failed
	}
	// Tool arguments are a JSON string inside the provider's JSON response.
	// Check the decoded values too, so an escaped echo cannot enter a draft.
	for _, call := range m.Calls {
		args := call.Function.Arguments
		if strings.Contains(call.ID, key) || strings.Contains(call.Function.Name, key) || strings.Contains(args, key) {
			return message{}, failed
		}
		if strings.Contains(args, "\\") && len(args) <= maxToolArgs {
			var fields map[string]any
			if json.Unmarshal([]byte(args), &fields) == nil {
				for _, value := range fields {
					if s, ok := value.(string); ok && strings.Contains(s, key) {
						return message{}, failed
					}
				}
			}
		}
	}
	return m, nil
}

func (s *Service) guarded(ctx context.Context, c *configcenterpb.ModelConfig, in request, valid func(context.Context) error) (message, error) {
	return s.guardedResponse(ctx, c, in, valid, nil)
}

// A revocation guard is run before transmission, while awaiting a slow API,
// and again after completion. The final check also catches short requests
// that finish between polls. The callback must perform only read operations.
func (s *Service) guardedResponse(ctx context.Context, c *configcenterpb.ModelConfig, in request, valid func(context.Context) error, emit func(*assistantpb.AssistantUpdate) error) (message, error) {
	return s.generateChecked(ctx, c, in, func(work context.Context) error {
		if _, err := s.RPC.Auth.CheckSession(work, &commonpb.Empty{}); err != nil {
			return err
		}
		return valid(work)
	}, emit)
}

func (s *Service) generateChecked(ctx context.Context, c *configcenterpb.ModelConfig, in request, valid func(context.Context) error, emit func(*assistantpb.AssistantUpdate) error) (message, error) {
	check := func(parent context.Context) error {
		ctx, stop := context.WithTimeout(parent, 2*time.Second)
		defer stop()
		latest, err := s.settings(ctx, true)
		if err != nil && err != modelconfig.Disabled {
			// Unknown state fails the request but is retryable for leased jobs.
			return err
		}
		if err != nil || latest.Settings.Version != c.Settings.Version {
			return obsolete
		}
		return valid(ctx)
	}
	if err := check(ctx); err != nil {
		return message{}, err
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if ctx.Err() == context.DeadlineExceeded {
			p.Count("model_timeout")
		}
	}()
	type reply struct {
		msg message
		err error
	}
	done := make(chan reply, 1)
	// An unbuffered handoff pauses delivery during every authorization
	// check. Only this caller emits, and cancellation unblocks the reader
	// whether it is awaiting the next HTTP chunk or handing one off.
	var updates chan *assistantpb.AssistantUpdate
	if emit != nil {
		updates = make(chan *assistantpb.AssistantUpdate)
	}
	go func() {
		var out reply
		if emit == nil {
			out.msg, out.err = s.generate(work, c, in)
		} else {
			out.msg, out.err = s.generateStream(work, c, in, func(u *assistantpb.AssistantUpdate) error {
				select {
				case updates <- u:
					return nil
				case <-work.Done():
					return work.Err()
				}
			})
		}
		done <- out
	}()
	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return message{}, modelFailure(ctx)
		case update := <-updates:
			if ctx.Err() != nil {
				return message{}, modelFailure(ctx)
			}
			if err := emit(update); err != nil {
				return message{}, err
			}
		case <-tick.C:
			if err := check(ctx); err != nil {
				p.Count("ai_discarded")
				return message{}, err
			}
		case out := <-done:
			if ctx.Err() != nil {
				return message{}, modelFailure(ctx)
			}
			if out.err != nil {
				return message{}, out.err
			}
			if err := check(ctx); err != nil {
				p.Count("ai_discarded")
				return message{}, err
			}
			return out.msg, nil
		}
	}
}
