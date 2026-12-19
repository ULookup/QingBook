package gateway

import (
	"context"
	"sync"
	"time"
	"unicode/utf8"

	p "qingbook/internal/platform"
	authpb "qingbook/internal/services/auth/proto"
)

// A burst of socket hints should not monopolize the command path. Each lane
// has its own bounded admissions and in-flight RPCs. A batch is sealed before
// an Auth call starts, so no later request can join an old validation.
const (
	validationWindow = 500 * time.Microsecond
	validationLimit  = 256
)

type sessionValidator struct {
	auth     authpb.AuthClient
	admitted chan struct{}
	active   chan struct{}
	mu       sync.Mutex
	pending  *validationBatch
}

type validationBatch struct {
	calls []validationCall
	timer *time.Timer
}

type validationCall struct {
	ctx    context.Context
	token  string
	start  time.Time
	result chan validationResult
}

type validationResult struct {
	session *authpb.Session
	err     error
}

func newValidator(auth authpb.AuthClient) *sessionValidator {
	return &sessionValidator{
		auth:     auth,
		admitted: make(chan struct{}, 16*validationLimit),
		active:   make(chan struct{}, 8),
	}
}

func (v *sessionValidator) validate(parent context.Context, token string, bound *authpb.Session, timeout time.Duration) (*authpb.Session, error) {
	// A malformed HTTP header must not make protobuf marshaling fail for
	// every other device in a batch. Token syntax is otherwise Auth's job.
	if token == "" || len(token) > 256 || !utf8.ValidString(token) {
		return nil, p.Unauthorized
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	call := validationCall{ctx: ctx, token: token, start: time.Now(), result: make(chan validationResult, 1)}
	select {
	case v.admitted <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	v.mu.Lock()
	b := v.pending
	if b == nil {
		b = new(validationBatch)
		v.pending = b
		b.timer = time.AfterFunc(validationWindow, func() {
			v.mu.Lock()
			if v.pending != b {
				v.mu.Unlock()
				return
			}
			v.pending = nil
			v.mu.Unlock()
			v.execute(b.calls)
		})
	}
	b.calls = append(b.calls, call)
	if len(b.calls) == validationLimit {
		v.pending = nil
		b.timer.Stop()
		go v.execute(b.calls)
	}
	v.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-call.result:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if result.err != nil {
			return nil, result.err
		}
		s := result.session
		if s == nil || s.UserId == "" || s.SessionId == "" || s.DeviceId == "" ||
			bound != nil && (s.UserId != bound.UserId || s.SessionId != bound.SessionId || s.DeviceId != bound.DeviceId) {
			return nil, p.Unauthorized
		}
		return s, nil
	}
}

func (v *sessionValidator) execute(calls []validationCall) {
	defer func() {
		for range calls {
			<-v.admitted
		}
	}()
	// One canceled socket cannot cancel a batch containing other devices.
	var deadline time.Time
	for _, c := range calls {
		if d, ok := c.ctx.Deadline(); ok && d.After(deadline) {
			deadline = d
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	select {
	case v.active <- struct{}{}:
		defer func() { <-v.active }()
	case <-ctx.Done():
		// Every caller has already reached its own deadline.
		return
	}
	tokens := make([]string, 0, len(calls))
	index := make(map[string]int, len(calls))
	for _, c := range calls {
		if c.ctx.Err() != nil {
			continue
		}
		p.Observe("gateway_validation_wait", time.Since(c.start))
		if _, exists := index[c.token]; !exists {
			index[c.token] = len(tokens)
			tokens = append(tokens, c.token)
		}
	}
	if len(tokens) == 0 {
		return
	}

	var sessions []*authpb.Session
	var err error
	if len(tokens) == 1 {
		// Preserve the caller's cancellation and trace on a single lookup.
		if len(calls) == 1 {
			ctx = calls[0].ctx
		}
		var session *authpb.Session
		session, err = v.auth.ValidateSession(ctx, &authpb.Token{AccessToken: tokens[0]})
		sessions = []*authpb.Session{session}
	} else {
		p.Count("gateway_validation_batch")
		p.Add("gateway_validation_tokens", len(tokens))
		var out *authpb.Sessions
		out, err = v.auth.BatchValidateSessions(ctx, &authpb.SessionTokens{AccessTokens: tokens})
		sessions = out.GetSessions()
		if err == nil && len(sessions) != len(tokens) {
			err = p.Unavailable
		}
	}
	for _, c := range calls {
		if c.ctx.Err() != nil {
			continue
		}
		result := validationResult{err: err}
		if err == nil {
			result.session = sessions[index[c.token]]
		}
		c.result <- result
	}
}
