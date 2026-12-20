package app

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"qingbook/internal/cache"
	"qingbook/internal/events"
	"qingbook/internal/gateway"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	"qingbook/internal/replication"
	"qingbook/internal/rpc"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/assistant/vector"
	"qingbook/internal/services/auth"
	"qingbook/internal/services/calendar"
	configcenter "qingbook/internal/services/config-center"
	"qingbook/internal/services/conversation"
	"qingbook/internal/services/friend"
	"qingbook/internal/services/message"
	messagestore "qingbook/internal/services/message-store"
	"qingbook/internal/services/recommendation"
	"qingbook/internal/services/search"
	"qingbook/internal/services/space"
	"qingbook/internal/writequeue"
)

type Runtime struct {
	Config              Config
	RPC                 rpc.Clients
	DB                  map[string]*p.DB
	Gateway             *gateway.Gateway
	Store               *messagestore.Service
	Auth                *auth.Service
	Friend              *friend.Service
	Conversation        *conversation.Service
	Recommendation      *recommendation.Service
	Search              *search.Service
	Indexer             *search.Indexer
	Space               *space.Service
	Calendar            *calendar.Service
	Assistant           *assistant.Service
	MemoryWorker        *vector.Worker
	ConfigCenter        *configcenter.Service
	Bus                 events.Bus
	PublicURL, AdminURL string
	Failure             chan error

	vectors       *vector.Client
	cache         *redis.Client
	authRedis     *redis.Client
	views         *cache.Store
	producer      *events.Producer
	localIndex    chan []p.Event
	repairIndex   chan struct{}
	writes        *writequeue.Producer
	message       *message.Service
	shards        *messagestore.Shards
	replicas      *replication.Monitor
	objects       media.Objects
	conns         map[string]grpc.ClientConnInterface
	servers       []*grpc.Server
	listeners     []net.Listener
	admin, public *http.Server
	ready         atomic.Bool
	stop          context.CancelFunc
	workers       sync.WaitGroup
}

func Start(ctx context.Context, c Config) (*Runtime, error) {
	workerCtx, cancel := context.WithCancel(context.Background())
	a := &Runtime{Config: c, DB: map[string]*p.DB{}, conns: map[string]grpc.ClientConnInterface{}, Failure: make(chan error, 1), stop: cancel}
	if err := a.start(ctx, workerCtx); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *Runtime) start(ctx, work context.Context) error {
	c := a.Config
	for _, domain := range c.databases() {
		if domain == "message-store" {
			primaries, shards, err := c.openStore(ctx)
			if err != nil {
				return err
			}
			for _, db := range primaries {
				a.DB[db.Domain] = db
			}
			a.shards = shards
			if len(c.MessageReplicas) > 0 {
				a.replicas, err = replication.New(primaries, c.MessageReplicas)
				if err != nil {
					return err
				}
			}
			continue
		}
		db, err := c.openDatabase(ctx, domain)
		if err != nil {
			return err
		}
		a.DB[domain] = db
	}
	if c.objects() {
		if c.S3Endpoint != "" {
			s, err := media.NewS3(c.S3Endpoint, c.S3Access, c.S3Secret, c.S3Bucket, c.S3TLS)
			if err != nil {
				return err
			}
			a.objects = s
		} else {
			a.objects = media.Local(filepath.Join(c.DataDir, "objects"))
		}
	}
	if c.Role == "local" || c.Role == "auth" {
		if c.AuthRedis == "" {
			return errors.New("set QS_AUTH_REDIS_URL or start the local dependencies with make run")
		}
		opts, err := redisOptions(c.AuthRedis, time.Second)
		if err != nil {
			return errors.New("invalid QS_AUTH_REDIS_URL")
		}
		a.authRedis = redis.NewClient(opts)
		if !a.authReady(ctx) {
			return errors.New("authentication Redis unavailable")
		}
	}
	if c.Redis != "" {
		opts, err := redisOptions(c.Redis, 40*time.Millisecond)
		if err != nil {
			return errors.New("invalid QS_REDIS_URL")
		}
		if a.authRedis != nil && a.authRedis.Options().Addr == opts.Addr {
			return errors.New("authentication and disposable caches require separate Redis instances")
		}
		a.cache = redis.NewClient(opts)
		if c.Role != "user" {
			key, err := hex.DecodeString(c.CacheKey)
			if err != nil || len(key) != 32 {
				return errors.New("QS_CACHE_KEY must contain 32 hex-encoded bytes")
			}
			a.views, err = cache.New(a.cache, key)
			if err != nil {
				return err
			}
		}
	}
	if c.AsyncWrites && (c.Role == "local" || c.Role == "message") {
		q, err := writequeue.NewProducer(c.WriteQueue)
		if err != nil {
			return err
		}
		a.writes = q
	}
	if slices.Contains([]string{"local", "gateway", "push", "auth"}, c.Role) {
		if c.NATS == "" {
			a.Bus = events.Memory()
		} else {
			bus, err := events.NewNATS(c.NATS, func() {
				if a.ready.Load() && a.Gateway != nil {
					a.Gateway.Resync()
				}
			})
			if err != nil {
				return err
			}
			a.Bus = bus
		}
	}
	if c.Role == "search" || c.Role == "search-indexer" || c.Role == "local" && c.SearchEnabled {
		s, err := search.New(search.Config{URL: c.ESURL, Username: c.ESUsername, Password: c.ESPassword, Prefix: c.ESPrefix})
		if err != nil {
			return errors.New("invalid Elasticsearch configuration")
		}
		a.Search = s
	}
	if c.Role == "local" || c.Role == "assistant" || c.Role == "memory-worker" {
		idx, err := vector.New(c.Memory)
		if err != nil {
			return err
		}
		a.vectors = idx
		if c.Role != "assistant" {
			a.MemoryWorker = &vector.Worker{DB: a.DB["assistant"], Client: idx}
		}
	}
	// No application listener or RPC clients in the offline indexer.
	if c.Role != "memory-worker" {
		if err := a.startRPC(); err != nil {
			return err
		}
	}
	if c.Role == "local" || c.Role == "gateway" {
		g, err := a.NewGateway()
		if err != nil {
			return err
		}
		a.Gateway = g
		a.public, a.PublicURL, err = a.listen(c.HTTPAddr, g.Handler())
		if err != nil {
			return err
		}
	}
	if !c.ManualWorkers {
		if err := a.runWorkers(work); err != nil {
			return err
		}
	}
	var err error
	a.admin, a.AdminURL, err = a.listen(c.AdminAddr, a.management())
	if err != nil {
		return err
	}
	a.ready.Store(true)
	return nil
}

func (a *Runtime) NewGateway() (*gateway.Gateway, error) {
	g, e := gateway.New(a.conns, a.RPC.Auth, a.Bus, a.Config.Origin)
	if e == nil {
		g.Timeout = a.Config.Timeout
		g.TrustedHops = a.Config.TrustedHops
		g.PauseSharing = a.Config.PauseSharing
	}
	return g, e
}

func (a *Runtime) listen(address string, h http.Handler) (*http.Server, string, error) {
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return nil, "", err
	}
	s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32 << 10}
	go func() {
		if e := s.Serve(lis); e != nil && !errors.Is(e, http.ErrServerClosed) {
			a.fail(e)
		}
	}()
	return s, "http://" + lis.Addr().String(), nil
}

func (a *Runtime) fail(e error) {
	select {
	case a.Failure <- e:
	default:
	}
}

func (a *Runtime) authReady(ctx context.Context) bool {
	if a.authRedis == nil {
		return true
	}
	ready := p.Gauges.WithLabelValues("auth_redis_ready")
	if a.authRedis.Ping(ctx).Err() != nil {
		ready.Set(0)
		return false
	}
	ready.Set(1)
	return true
}

func (a *Runtime) databasesReady(ctx context.Context) bool {
	if !a.authReady(ctx) {
		return false
	}
	if a.shards == nil || len(a.DB) < 2 || a.Config.Role == "local" {
		for _, db := range a.DB {
			if db.PingContext(ctx) != nil {
				return false
			}
		}
		return true
	}
	// Every replica serves the same fixed set of shards. After validating
	// the full layout on startup, withdrawing every RPC endpoint for a
	// shared primary outage would also break unrelated conversations.
	// Individual requests still fail if any of their required shards fails.
	var reachable atomic.Bool
	var probes sync.WaitGroup
	for _, db := range a.DB {
		probes.Go(func() {
			if db.PingContext(ctx) == nil {
				reachable.Store(true)
			}
		})
	}
	probes.Wait()
	return reachable.Load()
}

func (a *Runtime) management() http.Handler {
	mux := http.NewServeMux()
	if a.ConfigCenter != nil {
		a.ConfigCenter.Register(mux)
	}
	if a.Config.Role == "local" || a.Config.Role == "space" {
		a.Space.RegisterModeration(mux, a.Config.ModerationToken)
	}
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !a.ready.Load() {
			w.WriteHeader(503)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if !a.databasesReady(ctx) {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	return mux
}

func (a *Runtime) Close() {
	a.ready.Store(false)
	timeout, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if a.Gateway != nil {
		a.Gateway.Drain(timeout)
	}
	if a.public != nil {
		_ = a.public.Shutdown(timeout)
	}
	a.stop()
	a.workers.Wait()
	for _, s := range a.servers {
		kill := time.AfterFunc(6*time.Second, s.Stop)
		s.GracefulStop()
		kill.Stop()
	}
	for _, lis := range a.listeners {
		_ = lis.Close()
	}
	for _, conn := range a.conns {
		_ = conn.(*grpc.ClientConn).Close()
	}
	if a.Assistant != nil {
		a.Assistant.Close()
	}
	if a.vectors != nil {
		a.vectors.Close()
	}
	if a.Search != nil {
		a.Search.Close()
	}
	if a.producer != nil {
		a.producer.Close()
	}
	if a.writes != nil {
		a.writes.Close()
	}
	if a.replicas != nil {
		a.replicas.Close()
	}
	if a.Bus != nil {
		a.Bus.Close()
	}
	if a.authRedis != nil {
		_ = a.authRedis.Close()
	}
	if a.cache != nil {
		_ = a.cache.Close()
	}
	for _, db := range a.DB {
		_ = db.Close()
	}
	if a.admin != nil {
		_ = a.admin.Close()
	}
	slog.Info("service stopped", "role", a.Config.Role)
}

// go-redis defaults a missing TCP host to localhost. A partial URL must
// never redirect authentication, account administration or cache writes.
func parseRedisURL(raw string) (*redis.Options, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "unix" && u.Hostname() == "") {
		return nil, errors.New("missing or invalid Redis endpoint")
	}
	opts, err := redis.ParseURL(raw)
	if err != nil {
		return nil, errors.New("invalid Redis URL")
	}
	return opts, nil
}

// Retrying an ambiguous session rotation can consume the only refresh token.
// Cache calls and authentication also have independent connection budgets.
func redisOptions(raw string, timeout time.Duration) (*redis.Options, error) {
	opts, err := parseRedisURL(raw)
	if err != nil {
		return nil, err
	}
	opts.MaxRetries = -1
	opts.DialerRetries = 1
	opts.DialTimeout = timeout
	opts.ReadTimeout = timeout
	opts.WriteTimeout = timeout
	opts.PoolTimeout = timeout
	opts.ContextTimeoutEnabled = true
	return opts, nil
}
