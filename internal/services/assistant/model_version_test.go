package assistant

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

type versionProbe func(context.Context, bool) (*configcenterpb.ModelConfig, error)

func (f versionProbe) ReadModelConfig(ctx context.Context, in *configcenterpb.ModelAccess, _ ...grpc.CallOption) (*configcenterpb.ModelConfig, error) {
	if in.Token != "reader" {
		return nil, p.Forbidden
	}
	return f(ctx, in.VersionOnly)
}

func versionSnapshot(n int64) *configcenterpb.ModelConfig {
	c := modelconfig.Defaults()
	c.Enabled, c.Version, c.Model, c.Endpoint = true, n, "demo", "https://provider.invalid/v1/chat/completions"
	return &configcenterpb.ModelConfig{Settings: c, ApiKey: "test-secret"}
}

func TestAgentDefaultsFromOlderConfigCenter(t *testing.T) {
	source := versionProbe(func(context.Context, bool) (*configcenterpb.ModelConfig, error) {
		v := versionSnapshot(7)
		c := v.Settings
		c.RollingSummary, c.HistorySearch, c.HistoryCrossThread = nil, nil, nil
		*c.HistoryPlanning = false
		c.ToolRounds = 0
		return v, nil
	})
	s := New(nil, Clients{ConfigCenter: source}, "reader", false, 1)
	defer s.Close()
	v, err := s.settings(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	c := v.Settings
	if !c.GetRollingSummary() || !c.GetHistorySearch() || !c.GetHistoryCrossThread() ||
		c.HistoryPlanning == nil || c.GetHistoryPlanning() || c.ToolRounds != 0 || c.Version != 7 {
		t.Fatal("missing settings must default on without changing explicit values")
	}
}

func TestModelVersionSharesOnlyPendingVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var probes, full atomic.Int64
		source := versionProbe(func(ctx context.Context, versionOnly bool) (*configcenterpb.ModelConfig, error) {
			if !versionOnly {
				full.Add(1)
				return versionSnapshot(1), nil
			}
			if md, _ := metadata.FromOutgoingContext(ctx); len(md) != 0 || p.Who(ctx) != (p.Identity{}) {
				t.Error("shared RPC carried caller metadata")
			}
			// Even a full response from a test double must yield only the version.
			return versionSnapshot(probes.Add(1)), nil
		})
		s := New(nil, Clients{ConfigCenter: source}, "reader", false, 64)
		defer s.Close()
		var wg sync.WaitGroup
		var out [64]*configcenterpb.ModelConfig
		for i := range out {
			wg.Go(func() {
				ctx := p.WithIdentity(t.Context(), p.Identity{UID: fmt.Sprint(i), Session: "login", Trace: "private"})
				c, err := s.settings(ctx, true)
				if err != nil || c.GetSettings().GetVersion() != 1 || c.ApiKey != "" || c.Settings.Endpoint != "" {
					t.Errorf("version-only result for %d contained incorrect fields, %v", i, err)
				}
				out[i] = c
			})
		}
		wg.Wait()
		if probes.Load() != 1 || t.Failed() {
			t.Fatalf("expected a single version read, got %d", probes.Load())
		}
		out[0].Settings.Version = 100
		if out[1].Settings.Version != 1 {
			t.Fatal("callers shared a mutable settings object")
		}
		again, err := s.settings(t.Context(), true)
		if err != nil || again.GetSettings().GetVersion() != 2 {
			t.Fatal("completed version was cached")
		}
		for range 4 {
			wg.Go(func() {
				c, err := s.settings(t.Context(), false)
				if err != nil || c.GetApiKey() == "" {
					t.Errorf("full read failed: %v", err)
				}
			})
		}
		wg.Wait()
		if full.Load() != 4 {
			t.Fatal("coalesced credential reads")
		}
	})
}

func TestModelVersionRechecksAfterDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var checks atomic.Int32
		started, release := make(chan struct{}), make(chan struct{})
		source := versionProbe(func(ctx context.Context, _ bool) (*configcenterpb.ModelConfig, error) {
			switch checks.Add(1) {
			case 1:
				close(started)
				select {
				case <-release:
					return versionSnapshot(1), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			case 2:
				return nil, modelconfig.Disabled
			default:
				return versionSnapshot(2), nil
			}
		})
		s := New(nil, Clients{ConfigCenter: source}, "reader", false, 2)
		defer s.Close()
		go func() {
			c, err := s.settings(t.Context(), true)
			if err != nil || c.GetSettings().GetVersion() != 1 {
				t.Errorf("wrong first read: %v", err)
			}
		}()
		<-started
		for range 2 {
			_, err := s.generateChecked(t.Context(), versionSnapshot(1), request{}, func(context.Context) error {
				t.Error("joined a stale probe")
				return p.Forbidden
			}, nil)
			if err != obsolete {
				t.Errorf("missed disabled or rotated model: %v", err)
			}
		}
		close(release)
		synctest.Wait()
		if checks.Load() != 3 {
			t.Fatalf("got %d reads", checks.Load())
		}
	})
}

type versionAuth struct {
	authpb.AuthClient
	calls atomic.Int32
}

func (a *versionAuth) CheckSession(ctx context.Context, _ *commonpb.Empty, _ ...grpc.CallOption) (*commonpb.Empty, error) {
	a.calls.Add(1)
	if p.UID(ctx) == "revoked" {
		return nil, p.Unauthorized
	}
	return &commonpb.Empty{}, nil
}

func TestModelVersionNeverSharesAuthorization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var checks, validations atomic.Int32
		source := versionProbe(func(context.Context, bool) (*configcenterpb.ModelConfig, error) {
			checks.Add(1)
			return versionSnapshot(1), nil
		})
		auth := new(versionAuth)
		s := New(nil, Clients{ConfigCenter: source, Auth: auth}, "reader", false, 2)
		defer s.Close()
		var wg sync.WaitGroup
		for user, want := range map[string]error{"revoked": p.Unauthorized, "other": obsolete} {
			wg.Go(func() {
				ctx := p.WithIdentity(t.Context(), p.Identity{UID: user})
				_, err := s.guarded(ctx, versionSnapshot(1), request{}, func(work context.Context) error {
					if p.UID(work) != "other" {
						t.Error("invalid source context")
					}
					validations.Add(1)
					return obsolete
				})
				if err != want {
					t.Errorf("wrong error for %s: %v", user, err)
				}
			})
		}
		wg.Wait()
		if checks.Load() != 1 || auth.calls.Load() != 2 || validations.Load() != 1 {
			t.Fatal("merged per-user checks")
		}
	})
}

func TestModelVersionCancellationAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var checks, stopped atomic.Int32
		source := versionProbe(func(ctx context.Context, _ bool) (*configcenterpb.ModelConfig, error) {
			switch checks.Add(1) {
			case 1:
				select {
				case <-time.After(10 * time.Millisecond):
					return versionSnapshot(1), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
				<-ctx.Done()
				stopped.Add(1)
				return nil, ctx.Err()
			}
		})
		s := New(nil, Clients{ConfigCenter: source}, "reader", false, 2)
		defer s.Close()
		begin := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { _, err := s.settings(ctx, true); done <- err }()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		early := begin(ctx)
		cancel()
		if err := <-early; err != context.Canceled {
			t.Fatal(err)
		}
		time.Sleep(2 * modelVersionWindow)
		if checks.Load() != 0 {
			t.Fatal("sent an abandoned batch")
		}

		ctx, stop := context.WithTimeout(t.Context(), time.Millisecond*3)
		defer stop()
		short := begin(ctx)
		other := begin(t.Context())
		if err := <-short; err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		if err := <-other; err != nil || checks.Load() != 1 {
			t.Fatal("short caller ended a shared read")
		}

		ctx, cancel = context.WithCancel(t.Context())
		last := begin(ctx)
		time.Sleep(2 * modelVersionWindow)
		cancel()
		if err := <-last; err != context.Canceled {
			t.Fatal(err)
		}
		synctest.Wait()
		if stopped.Load() != 1 {
			t.Fatal("left in-flight RPC running with no waiters")
		}

		start := time.Now()
		_, err := s.settings(t.Context(), true)
		if err != p.Unavailable || time.Since(start) != modelConfigTimeout {
			t.Fatalf("lookup exceeded its own budget: %v, %v", time.Since(start), err)
		}
		synctest.Wait()
		if stopped.Load() != 2 {
			t.Fatal("lookup timed out but RPC was left running")
		}
	})
}

func TestModelVersionFailuresFailClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var checks atomic.Int32
		source := versionProbe(func(context.Context, bool) (*configcenterpb.ModelConfig, error) {
			switch checks.Add(1) {
			case 1:
				return nil, nil
			case 2:
				return versionSnapshot(0), nil
			case 3:
				return versionSnapshot(1), p.Forbidden
			case 4:
				panic("private upstream failure")
			case 5:
				c := versionSnapshot(1)
				c.Settings.Enabled = false
				return c, nil
			}
			return versionSnapshot(1), nil
		})
		s := New(nil, Clients{ConfigCenter: source}, "reader", false, 2)
		defer s.Close()
		for i, want := range []error{p.Unavailable, p.Unavailable, p.Unavailable, p.Unavailable, modelconfig.Disabled, nil} {
			c, err := s.settings(t.Context(), true)
			if err != want || (err != nil && c != nil) {
				t.Fatalf("wrong outcome for call %d: %v", i, err)
			}
		}
	})
}
