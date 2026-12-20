package assistant

import (
	"context"
	"sync"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

const (
	modelConfigTimeout = 1500 * time.Millisecond
	modelVersionWindow = 500 * time.Microsecond
)

// Only the service-wide model version can be shared. Full settings, login
// checks and source validation always run separately for each request.
type modelVersionChecks struct {
	mu      sync.Mutex
	pending *modelVersionBatch
}

type modelVersionBatch struct {
	until   time.Time
	waiters int
	cancel  context.CancelFunc
	done    chan struct{}
	version int64
	err     error
}

func (s *Service) checkModelVersion(ctx context.Context) (*configcenterpb.ModelConfig, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v := &s.versions
	v.mu.Lock()
	b := v.pending
	now := time.Now()
	if b == nil || !now.Before(b.until) {
		// No caller's identity, deadline or cancellation owns another's RPC.
		work, cancel := context.WithTimeout(context.Background(), modelConfigTimeout)
		b = &modelVersionBatch{until: now.Add(modelVersionWindow), cancel: cancel, done: make(chan struct{})}
		v.pending = b
		time.AfterFunc(modelVersionWindow, func() { s.readModelVersion(work, b) })
	}
	b.waiters++
	v.mu.Unlock()

	select {
	case <-ctx.Done():
		v.mu.Lock()
		b.waiters--
		if b.waiters == 0 {
			if v.pending == b {
				v.pending = nil
			}
			b.cancel()
		}
		v.mu.Unlock()
		return nil, ctx.Err()
	case <-b.done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b.err != nil {
			return nil, b.err
		}
		return &configcenterpb.ModelConfig{Settings: &configcenterpb.ModelSettings{Version: b.version, Enabled: true}}, nil
	}
}

func (s *Service) readModelVersion(ctx context.Context, b *modelVersionBatch) {
	// Seal before dispatch. A check started while this RPC is outstanding
	// must get a new read even if its predecessor has not yet returned.
	v := &s.versions
	v.mu.Lock()
	if v.pending == b {
		v.pending = nil
	}
	waiters := b.waiters
	v.mu.Unlock()
	defer close(b.done)
	defer b.cancel()
	if waiters == 0 {
		return
	}
	defer func() {
		if recover() != nil {
			b.err = p.Unavailable
		}
	}()
	if waiters > 1 {
		p.Add("model_version_coalesced", waiters-1)
	}
	c, err := s.RPC.ConfigCenter.ReadModelConfig(ctx, &configcenterpb.ModelAccess{Token: s.token, VersionOnly: true})
	switch {
	case p.Code(err) == "AI_DISABLED":
		b.err = modelconfig.Disabled
	case err != nil || ctx.Err() != nil || c.GetSettings().GetVersion() < 1:
		b.err = p.Unavailable
	case !c.Settings.Enabled:
		b.err = modelconfig.Disabled
	default:
		b.version = c.Settings.Version
	}
}
