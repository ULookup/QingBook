// Package auth owns credentials, account status, quotas and device sessions
// in a dedicated persistent Redis primary. There is no SQL fallback.
package auth

import (
	"cmp"
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
)

type Service struct {
	authpb.UnimplementedAuthServer
	Redis                           *redis.Client
	Changed                         func(uid string)
	AccessTTL, RefreshTTL           time.Duration
	Cost, LoginLimit, RegisterLimit int
}

const (
	prefix = "qs:auth:v1:"
	users  = prefix + "users"
)

var (
	accountPattern     = regexp.MustCompile("^[a-z0-9_][a-z0-9_.-]{2,63}$")
	sessionPattern     = regexp.MustCompile("^s-[a-f0-9]{32}$")
	generationPattern  = regexp.MustCompile("^[a-f0-9]{32}$")
	invalidCredentials = status.Error(codes.Unauthenticated, "INVALID_CREDENTIALS")
)

func accountKey(account string) string { return prefix + "account:" + p.Hash([]byte(account)) }
func sessionKey(sid string) string     { return prefix + "session:" + sid }
func deviceKey(uid, device string) string {
	return prefix + "device:" + uid + ":" + p.Hash([]byte(device))
}
func indexKey(uid string) string { return prefix + "devices:" + uid }

func failed() error {
	p.Count("auth_redis_failure")
	return p.Unavailable
}

func (s *Service) changed(uid string) {
	if s.Changed != nil {
		s.Changed(uid)
	}
}

func (s *Service) check(ctx context.Context, r *authpb.Credentials, register bool) error {
	r.Account = strings.ToLower(strings.TrimSpace(r.Account))
	if !accountPattern.MatchString(r.Account) || len(r.Password) < 8 || len(r.Password) > 72 || !p.ValidID(r.DeviceId) || len(r.DeviceName) > 200 {
		return p.Invalid
	}
	key := func(value string) string { return prefix + "quota:" + p.Hash([]byte(value)) }
	keys := []string{key("login-ip:" + p.Who(ctx).Origin), key("login:" + r.Account)}
	limits := []any{s.LoginLimit * 10, s.LoginLimit}
	if register {
		keys = []string{key("register:" + p.Who(ctx).Origin)}
		limits = []any{s.RegisterLimit}
	}
	ok, err := takeQuota.Run(ctx, s.Redis, keys, limits...).Int()
	if err != nil {
		return failed()
	}
	if ok != 1 {
		return p.Limited
	}
	return nil
}

// The public session ID selects the verifier. The separate 256-bit random
// secrets are never stored, and a session ID alone is not a bearer credential.
func tokens(uid, sid string) *authpb.Tokens {
	return &authpb.Tokens{UserId: uid, SessionId: sid, AccessToken: sid + "." + p.Random(32), RefreshToken: sid + "." + p.Random(32)}
}

func tokenSID(token string) string {
	if len(token) != 99 || token[34] != '.' || !sessionPattern.MatchString(token[:34]) {
		return ""
	}
	return token[:34]
}

func (s *Service) issue(ctx context.Context, r *authpb.Credentials, uid, hash string) (*authpb.Tokens, error) {
	out := tokens(uid, p.ID("s"))
	device := deviceKey(uid, r.DeviceId)
	for attempt := 0; attempt < 8; attempt++ {
		prev, err := s.Redis.Get(ctx, device).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, failed()
		}
		if prev != "" && !sessionPattern.MatchString(prev) {
			return nil, failed()
		}
		keys := []string{users, accountKey(r.Account), device, indexKey(uid), sessionKey(out.SessionId), sessionKey(prev)}
		v, err := issue.Run(ctx, s.Redis, keys, uid, out.SessionId, r.DeviceId, r.DeviceName, hash, p.Random(16), prev,
			p.Hash([]byte(out.AccessToken)), p.Hash([]byte(out.RefreshToken)), s.AccessTTL.Milliseconds(), s.RefreshTTL.Milliseconds()).Slice()
		if err != nil || len(v) == 0 {
			return nil, failed()
		}
		switch v[0] {
		case "retry":
			continue
		case "taken":
			return nil, status.Error(codes.AlreadyExists, "ACCOUNT_UNAVAILABLE")
		case "disabled":
			return nil, invalidCredentials
		case "ok":
			out.ExpiresAt = v[1].(int64)
			out.RefreshUntil = v[2].(int64)
			if prev != "" {
				s.changed(uid)
			}
			return out, nil
		default:
			return nil, failed()
		}
	}
	return nil, p.Unavailable
}

func (s *Service) Register(ctx context.Context, r *authpb.Credentials) (*authpb.Tokens, error) {
	if err := s.check(ctx, r, true); err != nil {
		return nil, err
	}
	h, err := bcrypt.GenerateFromPassword([]byte(r.Password), s.Cost)
	if err != nil {
		return nil, err
	}
	return s.issue(ctx, r, p.ID("u"), string(h))
}

func (s *Service) Login(ctx context.Context, r *authpb.Credentials) (*authpb.Tokens, error) {
	if err := s.check(ctx, r, false); err != nil {
		return nil, err
	}
	v, err := s.Redis.HMGet(ctx, accountKey(r.Account), "uid", "password").Result()
	if err != nil {
		return nil, failed()
	}
	uid, _ := v[0].(string)
	password, _ := v[1].(string)
	if uid == "" || password == "" {
		_, _ = bcrypt.GenerateFromPassword([]byte(r.Password), s.Cost)
		return nil, invalidCredentials
	}
	if bcrypt.CompareHashAndPassword([]byte(password), []byte(r.Password)) != nil {
		return nil, invalidCredentials
	}
	return s.issue(ctx, r, uid, "")
}

func (s *Service) RefreshSession(ctx context.Context, r *authpb.Refresh) (*authpb.Tokens, error) {
	sid := tokenSID(r.RefreshToken)
	if sid == "" {
		return nil, p.Unauthorized
	}
	out := tokens("", sid)
	v, err := rotate.Run(ctx, s.Redis, []string{users, sessionKey(sid)}, p.Hash([]byte(r.RefreshToken)), p.Hash([]byte(out.AccessToken)),
		p.Hash([]byte(out.RefreshToken)), s.AccessTTL.Milliseconds()).Slice()
	if err != nil {
		return nil, failed()
	}
	if len(v) != 3 {
		return nil, p.Unauthorized
	}
	out.UserId = v[0].(string)
	out.ExpiresAt = v[1].(int64)
	out.RefreshUntil = v[2].(int64)
	s.changed(out.UserId)
	return out, nil
}

func (s *Service) ValidateSession(ctx context.Context, r *authpb.Token) (*authpb.Session, error) {
	v, err := s.BatchValidateSessions(ctx, &authpb.SessionTokens{AccessTokens: []string{r.AccessToken}})
	if err != nil {
		return nil, err
	}
	if v.Sessions[0].UserId == "" {
		return nil, p.Unauthorized
	}
	return v.Sessions[0], nil
}

func (s *Service) BatchValidateSessions(ctx context.Context, r *authpb.SessionTokens) (*authpb.Sessions, error) {
	n := len(r.AccessTokens)
	if n == 0 || n > 256 {
		return nil, p.Invalid
	}
	out := &authpb.Sessions{Sessions: make([]*authpb.Session, n)}
	keys, args := []string{users}, []any{""}
	var indexes []int
	for i, token := range r.AccessTokens {
		out.Sessions[i] = new(authpb.Session)
		if sid := tokenSID(token); sid != "" {
			keys = append(keys, sessionKey(sid))
			args = append(args, p.Hash([]byte(token)))
			indexes = append(indexes, i)
		}
	}
	if len(indexes) == 0 {
		return out, nil
	}
	v, err := validate.Run(ctx, s.Redis, keys, args...).StringSlice()
	if err != nil || len(v) != 2*len(indexes) {
		return nil, failed()
	}
	for j, i := range indexes {
		if v[2*j] != "" {
			out.Sessions[i] = &authpb.Session{UserId: v[2*j], SessionId: tokenSID(r.AccessTokens[i]), DeviceId: v[2*j+1]}
		}
	}
	p.Add("auth_validations", n)
	return out, nil
}

func (s *Service) CheckSession(ctx context.Context, _ *commonpb.Empty) (*commonpb.Empty, error) {
	id := p.Who(ctx)
	if id.UID == "" || !sessionPattern.MatchString(id.Session) {
		return nil, p.Unauthorized
	}
	v, err := validate.Run(ctx, s.Redis, []string{users, sessionKey(id.Session)}, id.UID, "").StringSlice()
	if err != nil {
		return nil, failed()
	}
	if len(v) != 2 || v[0] != id.UID {
		return nil, p.Unauthorized
	}
	return &commonpb.Empty{}, nil
}

func (s *Service) CheckDraftOrigin(ctx context.Context, r *authpb.DraftOrigin) (*commonpb.Empty, error) {
	if (r.GetScope() != "assistant-draft" && r.GetScope() != "calendar_plan") || len(r.Digest) != 64 {
		return nil, p.Invalid
	}
	empty, err := s.CheckSession(ctx, &commonpb.Empty{})
	if err != nil || p.CommandKey(p.UID(ctx), r.Scope, p.Who(ctx).Session) == r.Digest {
		return empty, err
	}
	// A second device may confirm while the originating login is still active.
	return s.checkOrigin(ctx, r.Scope, r.Digest)
}

// Only Assistant's offline extraction uses this internal, scoped proof. No
// access token, session identifier or list of devices leaves Auth.
func (s *Service) CheckLearningOrigin(ctx context.Context, r *authpb.LearningOrigin) (*commonpb.Empty, error) {
	if !p.ValidID(p.UID(ctx)) || len(r.GetDigest()) != 64 {
		return nil, p.Invalid
	}
	return s.checkOrigin(ctx, "assistant-learning", r.Digest)
}

func (s *Service) checkOrigin(ctx context.Context, scope, digest string) (*commonpb.Empty, error) {
	empty := &commonpb.Empty{}
	all, err := s.ListSessions(ctx, empty)
	if err != nil {
		return nil, err
	}
	for _, login := range all.Sessions {
		if login.RefreshUntil > p.Now() && p.CommandKey(p.UID(ctx), scope, login.SessionId) == digest {
			return empty, nil
		}
	}
	return nil, status.Error(codes.FailedPrecondition, "AI_CONTEXT_STALE")
}

func (s *Service) ListSessions(ctx context.Context, _ *commonpb.Empty) (*authpb.Sessions, error) {
	uid := p.UID(ctx)
	ids, err := s.Redis.ZRange(ctx, indexKey(uid), 0, -1).Result()
	if err != nil {
		return nil, failed()
	}
	pipe := s.Redis.Pipeline()
	generation := pipe.HGet(ctx, users, uid)
	rows := make([]*redis.SliceCmd, len(ids))
	for i, sid := range ids {
		rows[i] = pipe.HMGet(ctx, sessionKey(sid), "uid", "generation", "device", "name", "created", "deadline")
	}
	if _, err = pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, failed()
	}
	if !generationPattern.MatchString(generation.Val()) {
		return nil, p.Unauthorized
	}
	out := new(authpb.Sessions)
	for i, row := range rows {
		v, err := row.Result()
		if err != nil {
			return nil, failed()
		}
		if v[0] != uid || v[1] != generation.Val() {
			continue
		}
		device, hasDevice := v[2].(string)
		name, hasName := v[3].(string)
		start, _ := v[4].(string)
		end, _ := v[5].(string)
		created, err := strconv.ParseInt(start, 10, 64)
		if err != nil || !hasDevice || !hasName || !p.ValidID(device) || !sessionPattern.MatchString(ids[i]) {
			return nil, failed()
		}
		deadline, err := strconv.ParseInt(end, 10, 64)
		if err != nil || deadline <= created {
			return nil, failed()
		}
		out.Sessions = append(out.Sessions, &authpb.Session{UserId: uid, SessionId: ids[i], DeviceId: device,
			DeviceName: name, CreatedAt: created, RefreshUntil: deadline, Current: ids[i] == p.Who(ctx).Session})
	}
	// The sorted set is indexed by expiry for cleanup. Configured session
	// lifetimes can change between logins, so sort by creation explicitly.
	slices.SortStableFunc(out.Sessions, func(a, b *authpb.Session) int {
		return cmp.Compare(b.CreatedAt, a.CreatedAt)
	})
	return out, nil
}

func (s *Service) RevokeSession(ctx context.Context, r *authpb.SessionID) (*commonpb.Empty, error) {
	if !p.ValidID(r.SessionId) {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	dev, err := s.Redis.HGet(ctx, sessionKey(r.SessionId), "device").Result()
	if errors.Is(err, redis.Nil) {
		return &commonpb.Empty{}, nil
	}
	if err != nil {
		return nil, failed()
	}
	n, err := revoke.Run(ctx, s.Redis, []string{sessionKey(r.SessionId), indexKey(uid), deviceKey(uid, dev)}, uid, r.SessionId).Int()
	if err != nil {
		return nil, failed()
	}
	if n != 0 {
		s.changed(uid)
	}
	return &commonpb.Empty{}, nil
}

func (s *Service) Logout(ctx context.Context, _ *commonpb.Empty) (*commonpb.Empty, error) {
	return s.RevokeSession(ctx, &authpb.SessionID{SessionId: p.Who(ctx).Session})
}

func (s *Service) ExistingUsers(ctx context.Context, r *authpb.UserLookup) (*commonpb.IDs, error) {
	if len(r.UserIds) < 1 || len(r.UserIds) > 2000 {
		return nil, p.Invalid
	}
	states, err := s.Redis.HMGet(ctx, users, r.UserIds...).Result()
	if err != nil {
		return nil, failed()
	}
	out := new(commonpb.IDs)
	for i, state := range states {
		switch gen, _ := state.(string); {
		case gen == "-" || state == nil && !r.RequireKnown:
			continue
		case generationPattern.MatchString(gen):
			out.UserIds = append(out.UserIds, r.UserIds[i])
		default:
			// A writer must never make a permanent business rejection
			// based on a missing or corrupted account index.
			p.Count("auth_index_incomplete")
			return nil, failed()
		}
	}
	return out, nil
}

// SetEnabled is for trusted account administration, never a public RPC.
// Re-enabling requires a fresh login, including after a Redis restart.
func (s *Service) SetEnabled(ctx context.Context, uid string, enabled bool) error {
	if !p.ValidID(uid) {
		return p.Invalid
	}
	value := "-"
	if enabled {
		value = p.Random(16)
	}
	n, err := setEnabled.Run(ctx, s.Redis, []string{users}, uid, value).Int()
	if err != nil {
		return failed()
	}
	if n < 0 {
		return p.Missing
	}
	if n != 0 {
		s.changed(uid)
	}
	return nil
}
