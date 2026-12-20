// Package gateway implements the only client-facing HTTP and WebSocket API.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
	userpb "qingbook/internal/services/user/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type Command struct {
	Trace     string          `json:"trace_id,omitempty"` // The server issues a fresh trace for each command.
	Version   int             `json:"protocol_version"`
	ID        string          `json:"request_id"`
	Operation string          `json:"operation"`
	Payload   json.RawMessage `json:"payload"`
}
type Response struct {
	Version    int             `json:"protocol_version"`
	ID         string          `json:"request_id,omitempty"`
	Trace      string          `json:"trace_id"`
	Operation  string          `json:"operation,omitempty"`
	Code       string          `json:"code"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	RetryAfter int             `json:"retry_after_seconds,omitempty"`
	preview    *streamEvent    // queued internally, written as a separate envelope
}
type route struct {
	method            string
	conn              grpc.ClientConnInterface
	request, response protoreflect.MessageType
	auth, stream      bool
}
type Gateway struct {
	TrustedHops  int
	PauseSharing bool
	requestAuth  *sessionValidator
	pushAuth     *sessionValidator
	user         userpb.UserClient
	routes       map[string]route
	origin       string
	hub          *hub
	draining     atomic.Bool
	Timeout      time.Duration
}

func New(conns map[string]grpc.ClientConnInterface, auth authpb.AuthClient, bus events.Bus, origin string) (*Gateway, error) {
	g := &Gateway{
		requestAuth: newValidator(auth), pushAuth: newValidator(auth),
		user: userpb.NewUserClient(conns["user"]), origin: origin, routes: map[string]route{},
		Timeout: 5 * time.Second, hub: newHub(bus),
	}
	for target, service := range rpc.Services() {
		methods := service.Methods()
		for j := 0; j < methods.Len(); j++ {
			m := methods.Get(j)
			access := proto.GetExtension(m.Options(), commonpb.E_Access).(commonpb.Access)
			if access != commonpb.Access_SESSION && access != commonpb.Access_ANONYMOUS {
				continue
			}
			op := string(m.Name())
			conn := conns[target]
			if m.IsStreamingClient() || m.IsStreamingServer() && (target != "assistant" || access != commonpb.Access_SESSION || op != "AskAssistantStream" && op != "AskGroupStream") {
				return nil, errors.New("unsupported public stream " + op)
			}
			if conn == nil || g.routes[op].conn != nil || op == "CancelAIStream" {
				return nil, errors.New("invalid public route " + op)
			}
			in, e := protoregistry.GlobalTypes.FindMessageByName(m.Input().FullName())
			if e != nil {
				return nil, e
			}
			out, e := protoregistry.GlobalTypes.FindMessageByName(m.Output().FullName())
			if e != nil {
				return nil, e
			}
			g.routes[op] = route{"/" + string(service.FullName()) + "/" + op, conn, in, out, access == commonpb.Access_SESSION, m.IsStreamingServer()}
		}
	}
	return g, nil
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/command", g.http)
	mux.HandleFunc("GET /ws", g.websocket)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if g.draining.Load() {
			http.Error(w, "UNAVAILABLE", http.StatusServiceUnavailable)
			return
		}
		if !g.allowed(r) {
			http.Error(w, "FORBIDDEN", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (g *Gateway) allowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	if g.origin != "" {
		return origin == g.origin
	}
	u, err := url.Parse(origin)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && strings.EqualFold(u.Host, r.Host)
}

func bearer(r *http.Request) string {
	t, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return t
}

func (g *Gateway) remote(r *http.Request) string {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	// Only enable hop processing behind a trusted proxy chain. Select from
	// the right so client-prepended XFF entries cannot replace its source.
	if g.TrustedHops > 0 {
		chain := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
		if n := len(chain) - g.TrustedHops; n >= 0 {
			if ip := net.ParseIP(strings.TrimSpace(chain[n])); ip != nil {
				host = ip.String()
			}
		}
	}
	return p.Hash([]byte(host))
}

func (g *Gateway) http(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1536*1024)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "INVALID_ARGUMENT", http.StatusRequestEntityTooLarge)
		return
	}
	out, code := g.dispatch(r.Context(), parseCommand(data), bearer(r), g.remote(r), nil)
	w.Header().Set("Content-Type", "application/json")
	if out.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(out.RetryAfter))
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(out)
}

func decode(data []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(dst) != nil || decoder.Decode(new(any)) != io.EOF {
		return p.Invalid
	}
	return nil
}

// The WebSocket reader needs the operation before it can schedule the
// request. Pass its decoded envelope to dispatch without parsing it twice.
type parsedCommand struct {
	Command
	received time.Time
	err      error
	stream   *aiStream
	stopAck  chan struct{}
}

func parseCommand(data []byte) parsedCommand {
	cmd := parsedCommand{received: time.Now()}
	cmd.err = decode(data, &cmd.Command)
	return cmd
}

func (g *Gateway) validate(ctx context.Context, token string, bound *authpb.Session) (context.Context, error) {
	session, e := g.requestAuth.validate(ctx, token, bound, g.Timeout)
	if e != nil {
		return ctx, e
	}
	id := p.Who(ctx)
	id.UID = session.UserId
	id.Device = session.DeviceId
	id.Session = session.SessionId
	return p.WithIdentity(ctx, id), nil
}

// Keep slow model work off the WebSocket reader so an edit, cancellation
// or ordinary message can overtake it on the same connection.
func modelOperation(op string) bool {
	switch op {
	case "AskAssistant", "AskAssistantStream", "AskGroupStream", "CompleteGroup", "SummarizeGroup", "AskGroup", "TranslateMessage",
		"ListGroupRequests", "PreviewEvent", "PreviewActivityTasks", "ParseTimeConstraints", "RewriteDraft",
		"CheckPostPrivacy", "SummarizeComments", "DraftSpaceGreeting":
		return true
	}
	return false
}

func (g *Gateway) dispatch(parent context.Context, cmd parsedCommand, token, origin string, socket *client) (Response, int) {
	e := cmd.err
	rt, ok := g.routes[cmd.Operation]
	op := cmd.Operation
	if op == "CancelAIStream" {
		rt.auth, ok = true, true
	} else if !ok {
		op = "unknown"
	}
	var bound *authpb.Session
	if socket != nil {
		bound = socket.session
	}
	budget := g.Timeout
	if op == "CompleteGroup" {
		budget = max(budget, 12*time.Second)
	} else if modelOperation(op) {
		budget = max(budget, 45*time.Second)
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	ctx, span := p.Start(p.WithIdentity(ctx, p.Identity{Origin: origin}), "gateway."+op)
	defer span.End()
	out := Response{Version: 1, Trace: p.Who(ctx).Trace, Operation: op}
	// Rejected operations still need to be correlated on a multiplexed
	// WebSocket. Reflect only a syntactically valid request identifier.
	if p.ValidID(cmd.ID) {
		out.ID = cmd.ID
	}
	if e != nil || !ok || out.ID == "" || cmd.Version != 0 && cmd.Version != 1 {
		e = p.Invalid
	} else {
		if rt.auth {
			ctx, e = g.validate(ctx, token, bound)
		} else if bound != nil {
			e = p.Forbidden
		}
		if e == nil {
			switch {
			case rt.stream && (socket == nil || cmd.stream == nil), op == "CancelAIStream" && socket == nil:
				e = p.Invalid
			case op == "CancelAIStream":
				out.Payload, e = socket.stopStream(cmd.Payload, cmd.stopAck)
			case rt.stream:
				out.Payload, e = socket.relay(ctx, rt, cmd.stream, out)
			default:
				out.Payload, e = g.invoke(ctx, rt, cmd.Payload)
			}
		}
	}
	out.Code = p.Code(e)
	p.Observe("gateway_"+op, time.Since(cmd.received))
	p.Result("gateway_"+op, e)
	if e == nil {
		return out, http.StatusOK
	}
	if out.Code == "DEADLINE_EXCEEDED" {
		return out, http.StatusGatewayTimeout
	}
	if out.Code == "UNAVAILABLE" || out.Code == "ARCHIVE_UNAVAILABLE" {
		return out, http.StatusServiceUnavailable
	}
	switch status.Code(e) {
	case codes.InvalidArgument:
		return out, 400
	case codes.Unauthenticated:
		return out, 401
	case codes.PermissionDenied:
		return out, 403
	case codes.NotFound:
		return out, 404
	case codes.ResourceExhausted:
		if out.Code == "RATE_LIMITED" {
			out.RetryAfter = 60
			if op == "EnqueueMessage" {
				out.RetryAfter = 1
			}
			return out, 429
		}
		return out, 409
	case codes.FailedPrecondition, codes.Aborted, codes.AlreadyExists:
		return out, 409
	default:
		return out, 503
	}
}

func (rt route) decode(data json.RawMessage) (proto.Message, error) {
	in := rt.request.New().Interface()
	if len(data) == 0 {
		data = []byte("{}")
	}
	if protojson.Unmarshal(data, in) != nil {
		return nil, p.Invalid
	}
	return in, nil
}

func (g *Gateway) invoke(ctx context.Context, rt route, data json.RawMessage) (json.RawMessage, error) {
	in, err := rt.decode(data)
	if err != nil {
		return nil, err
	}
	if g.PauseSharing && sharingWrite(rt.method, in) {
		return nil, p.Forbidden
	}
	out := rt.response.New().Interface()
	if e := rt.conn.Invoke(ctx, rt.method, in, out); e != nil {
		return nil, e
	}
	if capabilities, ok := out.(*userpb.BusinessCapabilities); ok && g.PauseSharing {
		capabilities.Paused = []string{"QB07", "QB13", "QB16", "QB17", "QB19"}
	}
	if query, ok := in.(*receiptpb.ReaderQuery); ok && query.IncludeProfiles {
		g.readerProfiles(ctx, out.(*receiptpb.Readers))
	}
	return marshalPublic(out)
}

// The receipt snapshot contains IDs only. Re-evaluate disclosure for each
// page with the viewer's identity, without making a count depend on User.
func (g *Gateway) readerProfiles(ctx context.Context, page *receiptpb.Readers) {
	if len(page.Readers) == 0 {
		return
	}
	lookup, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	profiles, err := g.user.BatchProfiles(lookup, &commonpb.IDs{UserIds: page.Readers})
	if err != nil {
		page.ProfilesRetryable = true
		p.Count("reader_profiles_failure")
		return
	}
	page.Profiles = profiles.Profiles
}
