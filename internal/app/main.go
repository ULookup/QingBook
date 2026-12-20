package app

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	p "qingbook/internal/platform"
	messagestore "qingbook/internal/services/message-store"
	"qingbook/internal/services/space"
)

func Main(role string) {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if role == "auth" && len(os.Args) == 3 && (os.Args[1] == "disable" || os.Args[1] == "enable") {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		err := setAccountEnabled(ctx, os.Args[2], os.Args[1] == "enable")
		stop()
		if err != nil {
			slog.Error("account status update failed", "code", p.Code(err))
			os.Exit(1)
		}
		slog.Info("account status applied", "action", os.Args[1])
		return
	}
	rebuild := len(os.Args) == 2 && (role == "space" || role == "local") && os.Args[1] == "rebuild-recommendations"
	reshard := len(os.Args) == 2 && role == "message-store" && os.Args[1] == "reshard"
	if len(os.Args) > 2 || len(os.Args) == 2 && os.Args[1] != "health" && os.Args[1] != "migrate" && !reshard && !rebuild {
		slog.Error("expected no arguments, health, migrate, space rebuild-recommendations, message-store reshard or auth (disable|enable) USER_ID")
		os.Exit(2)
	}
	migrateOnly := len(os.Args) == 2 && os.Args[1] == "migrate"
	cfg, e := readConfig(role, migrateOnly || reshard || rebuild)
	if e != nil {
		slog.Error("configuration error", "reason", e.Error())
		os.Exit(1)
	}
	if rebuild {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		db, err := cfg.openDatabase(ctx, "space")
		if err == nil {
			err = (&space.Service{DB: db}).RebuildRecommendations(ctx)
			_ = db.Close()
		}
		stop()
		if err != nil {
			slog.Error("recommendation rebuild failed", "code", p.Code(err))
			os.Exit(1)
		}
		slog.Info("recommendation snapshots queued in Space outbox")
		return
	}
	if reshard {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		report, err := cfg.reshard(ctx)
		stop()
		if err != nil {
			slog.Error("offline message copy failed; keep the source authoritative", "stage", messagestore.ReshardStage(err), "error_type", fmt.Sprintf("%T", err), "code", p.Code(err))
			os.Exit(1)
		}
		slog.Info("offline message copy verified; traffic unchanged", "rows", report)
		return
	}
	if migrateOnly {
		ctx, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		e = cfg.migrate(ctx)
		stop()
		if e != nil {
			slog.Error("database migration failed", "role", role, "error_type", fmt.Sprintf("%T", e), "code", p.Code(e))
			os.Exit(1)
		}
		slog.Info("database migration complete", "role", role)
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "health" {
		_, port, err := net.SplitHostPort(cfg.AdminAddr)
		if err != nil {
			os.Exit(1)
		}
		probe := http.Client{Timeout: 2 * time.Second}
		resp, err := probe.Get("http://127.0.0.1:" + port + "/readyz")
		if err != nil || resp.StatusCode != 200 {
			os.Exit(1)
		}
		resp.Body.Close()
		return
	}
	if e = run(cfg); e != nil {
		slog.Error("service failed", "role", role, "error_type", fmt.Sprintf("%T", e), "code", p.Code(e))
		os.Exit(1)
	}
}

func run(cfg Config) error {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	shutdown, e := p.Tracing(ctx, cfg.Role, cfg.OTLP, cfg.Sample)
	if e != nil {
		return e
	}
	defer func() {
		drain, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = shutdown(drain)
	}()
	init, stop := context.WithTimeout(ctx, 45*time.Second)
	a, e := Start(init, cfg)
	stop()
	if e != nil {
		return e
	}
	defer a.Close()
	slog.Info("service ready", "role", cfg.Role, "domain", cfg.Domain, "http", a.PublicURL, "admin", a.AdminURL)
	select {
	case <-ctx.Done():
		return nil
	case err := <-a.Failure:
		return err
	}
}
