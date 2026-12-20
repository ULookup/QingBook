package gateway

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
	authpb "qingbook/internal/services/auth/proto"
)

type client struct {
	id, token     string
	session       *authpb.Session
	socket        *websocket.Conn
	cancel        context.CancelFunc
	replies       chan Response
	hints         hintQueue
	drain         chan struct{}
	endMu         sync.Mutex
	ended         chan Response
	requestMu     sync.Mutex
	requests      map[string]*aiStream
	authorization int64
}
type localUser struct {
	clients     map[string]*client
	ready       chan struct{}
	unsubscribe func()
	failed      bool
}
type hub struct {
	mu     sync.Mutex
	users  map[string]*localUser
	bus    events.Bus
	closed bool
}

func newHub(bus events.Bus) *hub { return &hub{users: map[string]*localUser{}, bus: bus} }

func (h *hub) attach(c *client) bool {
	uid := c.session.UserId
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return false
	}
	u := h.users[uid]
	first := u == nil
	if first {
		u = &localUser{clients: map[string]*client{}, ready: make(chan struct{})}
		h.users[uid] = u
	}
	u.clients[c.id] = c
	h.mu.Unlock()
	if first {
		// Flush outside the hub lock so a NATS outage cannot serialize handshakes.
		un, e := h.bus.Subscribe(uid, func(v events.Hint) {
			p.Count("gateway_receive")
			h.mu.Lock()
			defer h.mu.Unlock()
			if h.users[uid] != u {
				return
			}
			for _, local := range u.clients {
				local.enqueue(v)
			}
		})
		if e != nil {
			p.Count("subscribe_failed")
			u.failed = true
		}
		u.unsubscribe = un
		close(u.ready)
	} else {
		<-u.ready
	}
	p.Gauges.WithLabelValues("connections").Inc()
	if u.failed {
		// The hub cannot repair a missing subscription on reconnect.
		// Let the device reconnect instead of silently keeping it online.
		h.detach(c)
		return false
	}
	return true
}

func (c *client) enqueue(h events.Hint) {
	if h.Kind == "assistant.authorization" {
		c.authorizationChanged("", h.Revision)
	} else if h.Kind == "group_ai.changed" && h.CID != "" {
		c.authorizationChanged(h.CID, h.Revision)
	}
	if !c.hints.enqueue(h) {
		p.Count("ws_slow")
		c.cancel()
	}
}

func (h *hub) detach(c *client) {
	uid := c.session.UserId
	h.mu.Lock()
	u := h.users[uid]
	delete(u.clients, c.id)
	last := len(u.clients) == 0
	if last {
		delete(h.users, uid)
	}
	h.mu.Unlock()
	if last && u.unsubscribe != nil {
		u.unsubscribe()
	}
	p.Gauges.WithLabelValues("connections").Dec()
	p.Gauges.WithLabelValues("queued_hints").Sub(float64(len(c.hints.ready)))
}

func (g *Gateway) Resync() {
	h := g.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, u := range h.users {
		for _, c := range u.clients {
			c.enqueue(events.Hint{Kind: "sync.required"})
		}
	}
}

func (g *Gateway) Drain(ctx context.Context) {
	g.draining.Store(true)
	started := time.Now()
	defer func() { p.Observe("gateway_drain", time.Since(started)) }()
	h := g.hub
	h.mu.Lock()
	h.closed = true
	var all []*client
	for _, u := range h.users {
		for _, c := range u.clients {
			all = append(all, c)
		}
	}
	h.mu.Unlock()
	// Spread reconnect handoffs over at most 20 waves.
	width := max(1, (len(all)+19)/20)
	for i, c := range all {
		if i > 0 && i%width == 0 {
			events.Pause(ctx, 100*time.Millisecond)
		}
		select {
		case c.drain <- struct{}{}:
		default:
		}
	}
	for {
		h.mu.Lock()
		n := len(h.users)
		h.mu.Unlock()
		if n == 0 {
			return
		}
		if ctx.Err() != nil {
			for _, c := range all {
				c.cancel()
			}
			return
		}
		events.Pause(ctx, 20*time.Millisecond)
	}
}

func (g *Gateway) websocket(w http.ResponseWriter, r *http.Request) {
	up := websocket.Upgrader{CheckOrigin: g.allowed, HandshakeTimeout: 5 * time.Second, ReadBufferSize: 1024, WriteBufferSize: 1024}
	conn, e := up.Upgrade(w, r, nil)
	if e != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(64 << 10)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	token := bearer(r)
	if token == "" {
		var auth struct {
			Token string `json:"access_token"`
		}
		kind, data, e := conn.ReadMessage()
		if e != nil || kind != websocket.TextMessage || decode(data, &auth) != nil {
			return
		}
		token = auth.Token
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	session, e := g.requestAuth.validate(ctx, token, nil, g.Timeout)
	if e != nil {
		p.Count("ws_auth_failure")
		code := 1013
		if status.Code(e) == codes.Unauthenticated {
			code = 1008
		}
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, p.Code(e)), time.Now().Add(time.Second))
		return
	}
	c := &client{
		id: p.ID("conn"), token: token, session: session, socket: conn, cancel: cancel,
		replies: make(chan Response, 8), hints: newHintQueue(), drain: make(chan struct{}, 1),
		ended: make(chan Response, 1),
	}
	if !g.hub.attach(c) {
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1013, "UNAVAILABLE"), time.Now().Add(time.Second))
		return
	}
	defer g.hub.detach(c)
	p.Count("ws_connected")
	_ = conn.SetReadDeadline(time.Now().Add(75 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(75 * time.Second)) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		g.writer(ctx, c)
		_ = conn.Close()
	}()
	// Slow model calls may overlap typed cancellation or ordinary IM
	// commands on this same socket. Only the writer touches the connection.
	modelSlots := make(chan struct{}, 3)
	var pending sync.WaitGroup
	remote := g.remote(r)
	sendReply := func(out Response) {
		select {
		case c.replies <- out:
		case <-ctx.Done():
		}
	}
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			break
		}
		cmd := parseCommand(data)
		if !c.reserve(ctx, &cmd, g.routes[cmd.Operation]) {
			// Reflecting a duplicate ID would terminate the original request
			// on the client. Reject it as an uncorrelatable envelope.
			sendReply(Response{Version: 1, Trace: p.Random(16), Code: "INVALID_ARGUMENT"})
			continue
		}
		if cmd.err == nil && modelOperation(cmd.Operation) && p.ValidID(cmd.ID) {
			select {
			case modelSlots <- struct{}{}:
				pending.Add(1)
				go func() {
					defer pending.Done()
					defer func() { <-modelSlots }()
					work := ctx
					if cmd.stream != nil {
						work = cmd.stream.ctx
					}
					out, _ := g.dispatch(work, cmd, token, remote, c)
					if cmd.stream != nil {
						c.finishStream(cmd.stream)
					}
					sendReply(out)
				}()
			default:
				if cmd.stream != nil {
					cmd.stream.cancel(nil)
				}
				sendReply(Response{Version: 1, Trace: p.Random(16), ID: cmd.ID, Operation: cmd.Operation, Code: "AI_BUSY"})
			}
		} else if cmd.endsSession(session.SessionId) {
			// Auth may notify the writer before returning the RPC result.
			// Only this empty acknowledgment may be sent after revocation.
			c.endMu.Lock()
			out, _ := g.dispatch(ctx, cmd, token, remote, c)
			if out.Code == "OK" {
				c.ended <- out
			}
			c.endMu.Unlock()
			if out.Code == "OK" {
				<-done
				break
			}
			sendReply(out)
		} else {
			if cmd.Operation == "CancelAIStream" {
				cmd.stopAck = make(chan struct{})
			}
			out, _ := g.dispatch(ctx, cmd, token, remote, c)
			sendReply(out)
			if cmd.stopAck != nil {
				close(cmd.stopAck)
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	cancel()
	pending.Wait()
	<-done
	p.Count("ws_disconnected")
}

func (cmd parsedCommand) endsSession(sid string) bool {
	if cmd.err != nil {
		return false
	}
	switch cmd.Operation {
	case "Logout":
		return true
	case "RevokeSession":
		var target authpb.SessionID
		return protojson.Unmarshal(cmd.Payload, &target) == nil && target.SessionId == sid
	}
	return false
}

func (g *Gateway) checkPush(ctx context.Context, c *client) error {
	// A queued revocation is covered by the check we are about to issue.
	// If it arrives during that check, do not write on a superseded grant.
	select {
	case <-c.hints.recheck:
	default:
	}
	until := time.Now().Add(g.Timeout)
	for {
		if _, err := g.pushAuth.validate(ctx, c.token, c.session, time.Until(until)); err != nil {
			return err
		}
		select {
		case <-c.hints.recheck:
		default:
			return nil
		}
	}
}

func (g *Gateway) writer(ctx context.Context, c *client) {
	conn := c.socket
	write := func(v any) error {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return conn.WriteJSON(v)
	}
	end := func(r Response) {
		_ = write(r)
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1000, "logout"), time.Now().Add(time.Second))
	}
	check := func() bool {
		if e := g.checkPush(ctx, c); e != nil {
			c.endMu.Lock()
			defer c.endMu.Unlock()
			select {
			case r := <-c.ended:
				end(r)
				return false
			default:
			}
			code := 1013
			if status.Code(e) == codes.Unauthenticated {
				code = 1008
				p.Count("ws_revoked")
			}
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, p.Code(e)), time.Now().Add(time.Second))
			return false
		}
		return true
	}
	if write(events.Hint{Kind: "sync.required"}) != nil {
		return
	}
	heartbeat := time.NewTicker(25 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-c.ended:
			end(r)
			return
		case <-c.drain:
			_ = write(events.Hint{Kind: "reconnect"})
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1012, "reconnect"), time.Now().Add(time.Second))
			return
		case <-heartbeat.C:
			if !check() || conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)) != nil {
				return
			}
		case r := <-c.replies:
			if event := r.preview; event != nil {
				if event.ctx.Err() == nil && !check() {
					return
				}
				// A stop or revocation may have arrived during checkPush.
				if event.ctx.Err() == nil && write(event) != nil {
					return
				}
				close(event.written)
				continue
			}
			// Successful replies may contain history or model output. The
			// session could have changed while dispatching or queued here.
			if r.Code == "OK" && !check() {
				return
			}
			// The terminal is now committed to this sole writer. Release
			// before WriteJSON so a peer that immediately reuses the ID
			// after reading the terminal cannot race the bookkeeping.
			c.release(r.ID)
			if write(r) != nil || r.Code == "UNAUTHENTICATED" {
				return
			}
		case <-c.hints.recheck:
			if !check() {
				return
			}
		case pending := <-c.hints.ready:
			h := c.hints.take(pending)
			if !check() {
				return
			}
			_, span := p.Continue(ctx, h.Parent, "gateway.hint")
			h.Parent = "" // Internal propagation metadata ends at the gateway.
			start := time.Now()
			err := write(h)
			p.Observe("hint_socket_write", time.Since(start))
			p.Finish(span, err)
			if err != nil {
				return
			}
			p.Count("device_hint")
			if h.Time > 0 {
				p.Observe("commit_to_hint", time.Since(time.UnixMilli(h.Time)))
			}
		}
	}
}
