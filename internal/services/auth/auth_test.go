package auth

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
)

func fixture(t *testing.T) (*Service, *miniredis.Miniredis) {
	t.Helper()
	var m *miniredis.Miniredis
	addr := os.Getenv("QS_TEST_AUTH_REDIS_ADDR")
	if addr == "" {
		m = miniredis.RunT(t)
		addr = m.Addr()
	}
	r := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, Password: os.Getenv("QS_TEST_AUTH_REDIS_PASSWORD")})
	t.Cleanup(func() { r.Close() })
	return &Service{Redis: r, AccessTTL: time.Minute, RefreshTTL: time.Hour, Cost: 4, LoginLimit: 100, RegisterLimit: 100}, m
}

func credentials(account, device string) *authpb.Credentials {
	return &authpb.Credentials{Account: account, Password: "test-password-only", DeviceId: device, DeviceName: "测试设备"}
}

func register(t *testing.T, s *Service) (*authpb.Tokens, string) {
	t.Helper()
	account := "u" + p.Random(12)
	v, err := s.Register(t.Context(), credentials(account, "phone"))
	if err != nil {
		t.Fatal("register", err)
	}
	return v, account
}

func check(t *testing.T, s *Service, tok *authpb.Tokens, code string) {
	t.Helper()
	session, err := s.ValidateSession(t.Context(), &authpb.Token{AccessToken: tok.AccessToken})
	if p.Code(err) != code {
		t.Fatalf("validation %v, expected %s", err, code)
	}
	if err == nil && (session.UserId != tok.UserId || session.SessionId != tok.SessionId || session.DeviceId == "") {
		t.Fatal("identity mismatch")
	}
}

func TestRotationAndDisable(t *testing.T) {
	s, m := fixture(t)
	v, name := register(t, s)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: v.UserId, Session: v.SessionId})
	check(t, s, v, "OK")
	if m != nil {
		raw := m.Dump()
		for _, secret := range []string{v.RefreshToken, v.AccessToken, name, "test-password-only"} {
			if strings.Contains(raw, secret) {
				t.Fatal("plaintext credential")
			}
		}
	}
	if _, err := s.CheckSession(ctx, &commonpb.Empty{}); err != nil {
		t.Fatal(err)
	}
	other, err := s.Login(ctx, credentials(strings.ToUpper(name), "desktop"))
	if err != nil {
		t.Fatal(err)
	}
	batch, err := s.BatchValidateSessions(ctx, &authpb.SessionTokens{AccessTokens: []string{v.AccessToken, v.RefreshToken, "", other.AccessToken, v.AccessToken}})
	if err != nil || len(batch.Sessions) != 5 || batch.Sessions[0].DeviceId != "phone" || batch.Sessions[1].UserId != "" || batch.Sessions[2].UserId != "" || batch.Sessions[3].DeviceId != "desktop" || batch.Sessions[4].SessionId != v.SessionId {
		t.Fatal("bad batch", err)
	}
	if _, err := s.BatchValidateSessions(ctx, &authpb.SessionTokens{AccessTokens: make([]string, 257)}); p.Code(err) != "INVALID_ARGUMENT" {
		t.Fatal("oversized batch")
	}
	var wg sync.WaitGroup
	ok := make(chan *authpb.Tokens, 8)
	for range 8 {
		wg.Go(func() {
			r, err := s.RefreshSession(ctx, &authpb.Refresh{RefreshToken: v.RefreshToken})
			if err == nil {
				ok <- r
			} else if p.Code(err) != "UNAUTHENTICATED" {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(ok) != 1 {
		t.Fatal("successful refreshes", len(ok))
	}
	next := <-ok
	if next.RefreshUntil != v.RefreshUntil || next.SessionId != v.SessionId {
		t.Fatal("refresh extended or replaced session")
	}
	check(t, s, v, "UNAUTHENTICATED")
	check(t, s, next, "OK")
	if err = s.SetEnabled(ctx, v.UserId, false); err != nil {
		t.Fatal(err)
	}
	check(t, s, next, "UNAUTHENTICATED")
	if _, err = s.CheckSession(ctx, &commonpb.Empty{}); p.Code(err) != "UNAUTHENTICATED" {
		t.Fatal("still enabled", err)
	}
	if _, err = s.Login(ctx, credentials(name, "phone")); p.Code(err) != "INVALID_CREDENTIALS" {
		t.Fatal("disabled login", err)
	}
	if err = s.SetEnabled(ctx, v.UserId, true); err != nil {
		t.Fatal(err)
	}
	check(t, s, other, "UNAUTHENTICATED")
	if _, err = s.RefreshSession(ctx, &authpb.Refresh{RefreshToken: next.RefreshToken}); p.Code(err) != "UNAUTHENTICATED" {
		t.Fatal("session resurrected", err)
	}
}

func TestReplaceAndExpire(t *testing.T) {
	s, m := fixture(t)
	first, name := register(t, s)
	var wg sync.WaitGroup
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: first.UserId})
	issued := make(chan *authpb.Tokens, 4)
	for range 4 {
		wg.Go(func() {
			v, err := s.Login(ctx, credentials(name, "phone"))
			if err != nil {
				t.Error(err)
				return
			}
			issued <- v
		})
	}
	wg.Wait()
	close(issued)
	check(t, s, first, "UNAUTHENTICATED")
	list, err := s.ListSessions(ctx, &commonpb.Empty{})
	if err != nil || len(list.Sessions) != 1 {
		t.Fatal("duplicate devices", err)
	}
	var current *authpb.Tokens
	for v := range issued {
		if v.SessionId == list.Sessions[0].SessionId {
			current = v
			check(t, s, v, "OK")
		} else {
			check(t, s, v, "UNAUTHENTICATED")
		}
	}
	if current == nil {
		t.Fatal("no active device")
	}
	if m == nil {
		return
	}
	m.SetTime(time.UnixMilli(current.ExpiresAt))
	check(t, s, current, "UNAUTHENTICATED")
	v, err := s.RefreshSession(ctx, &authpb.Refresh{RefreshToken: current.RefreshToken})
	if err != nil {
		t.Fatal(err)
	}
	check(t, s, v, "OK")
	m.SetTime(time.UnixMilli(v.RefreshUntil))
	if _, err = s.RefreshSession(ctx, &authpb.Refresh{RefreshToken: v.RefreshToken}); p.Code(err) != "UNAUTHENTICATED" {
		t.Fatal("expired refresh")
	}
	m.FastForward(2 * time.Hour)
	if m.Exists(sessionKey(v.SessionId)) || m.Exists(indexKey(v.UserId)) || !m.Exists(users) {
		t.Fatal("incorrect TTL")
	}
}

func TestQuotaAndRedisOutage(t *testing.T) {
	s, m := fixture(t)
	s.LoginLimit = 1
	v, account := register(t, s)
	if _, err := s.Login(t.Context(), credentials(account, "other")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Login(t.Context(), credentials(account, "other")); p.Code(err) != "RATE_LIMITED" {
		t.Fatal("quota", err)
	}
	if m == nil {
		return
	}
	m.Close()
	check(t, s, v, "UNAVAILABLE")
	if _, err := s.ExistingUsers(context.Background(), &authpb.UserLookup{UserIds: []string{v.UserId}}); p.Code(err) != "UNAVAILABLE" {
		t.Fatal("outage is not an account denial", err)
	}
}

func TestKnownSendersAndMalformedIndex(t *testing.T) {
	s, _ := fixture(t)
	ctx := t.Context()
	v, _ := register(t, s)
	missing := p.ID("u")
	q := &authpb.UserLookup{UserIds: []string{v.UserId, missing}}
	active, err := s.ExistingUsers(ctx, q)
	if err != nil || len(active.GetUserIds()) != 1 || active.UserIds[0] != v.UserId {
		t.Fatalf("ordinary lookup: %v, %v", active, err)
	}
	q.RequireKnown = true
	if _, err = s.ExistingUsers(ctx, q); p.Code(err) != "UNAVAILABLE" {
		t.Fatal("missing index for a known sender must be retried", err)
	}
	q.UserIds = q.UserIds[:1]
	if err = s.SetEnabled(ctx, v.UserId, false); err != nil {
		t.Fatal(err)
	}
	if active, err = s.ExistingUsers(ctx, q); err != nil || len(active.GetUserIds()) != 0 {
		t.Fatal("disabled sender must remain a business rejection", err)
	}
	if err = s.Redis.HSet(ctx, users, v.UserId, strings.Repeat("z", 32)).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ExistingUsers(ctx, q); p.Code(err) != "UNAVAILABLE" {
		t.Fatal("malformed generation", err)
	}
}

func TestSessionOrderAndIncompleteDevice(t *testing.T) {
	s, _ := fixture(t)
	v, name := register(t, s)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: v.UserId, Session: v.SessionId})
	s.RefreshTTL = 2 * time.Minute
	other, err := s.Login(ctx, credentials(name, "other"))
	if err != nil {
		t.Fatal(err)
	}
	list, err := s.ListSessions(ctx, &commonpb.Empty{})
	if err != nil || len(list.GetSessions()) != 2 || list.Sessions[0].SessionId != other.SessionId || !list.Sessions[1].Current {
		t.Fatal("newest device first despite shorter expiry", err)
	}
	if err = s.Redis.HDel(ctx, sessionKey(other.SessionId), "created").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ListSessions(ctx, &commonpb.Empty{}); p.Code(err) != "UNAVAILABLE" {
		t.Fatal("incomplete device data", err)
	}
}

func TestDraftOriginBoundToLiveSession(t *testing.T) {
	s, _ := fixture(t)
	phone, name := register(t, s)
	pc, err := s.Login(t.Context(), credentials(name, "desktop"))
	if err != nil {
		t.Fatal(err)
	}
	viewer := p.WithIdentity(t.Context(), p.Identity{UID: pc.UserId, Session: pc.SessionId})
	req := &authpb.DraftOrigin{Scope: "assistant-draft", Digest: p.CommandKey(phone.UserId, "assistant-draft", phone.SessionId)}
	if _, err = s.CheckDraftOrigin(viewer, req); err != nil {
		t.Fatal(err)
	}
	req.Scope = "calendar_plan"
	if _, err = s.CheckDraftOrigin(viewer, req); p.Code(err) != "AI_CONTEXT_STALE" {
		t.Fatal("another purpose accepted the preview", err)
	}
	req.Scope = "assistant-draft"
	other, _ := register(t, s)
	outsider := p.WithIdentity(t.Context(), p.Identity{UID: other.UserId, Session: other.SessionId})
	if _, err = s.CheckDraftOrigin(outsider, req); p.Code(err) != "AI_CONTEXT_STALE" {
		t.Fatal("another user accepted the preview", err)
	}
	if _, err = s.RevokeSession(viewer, &authpb.SessionID{SessionId: phone.SessionId}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CheckDraftOrigin(viewer, req); p.Code(err) != "AI_CONTEXT_STALE" {
		t.Fatal("revoked source accepted", err)
	}
}
