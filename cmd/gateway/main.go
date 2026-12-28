// Command gateway runs RelayLM.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/antongeorge03/relaylm/internal/config"
	"github.com/antongeorge03/relaylm/internal/control"
	"github.com/antongeorge03/relaylm/internal/gateway"
	"github.com/antongeorge03/relaylm/internal/pool"
	"github.com/antongeorge03/relaylm/internal/ratelimit"
	"github.com/antongeorge03/relaylm/internal/telemetry"
	pb "github.com/antongeorge03/relaylm/proto/control/v1"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

func main() {
	path := flag.String("config", "deploy/local.yaml", "config file")
	debug := flag.Bool("debug", false, "log every request")
	flag.Parse()
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	if err := run(*path); err != nil {
		slog.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}

func run(path string) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	policy, err := pool.NewPolicy(cfg.Policy)
	if err != nil {
		return err
	}
	p := pool.New(pool.Options{Policy: policy, BreakerFailures: cfg.Breaker.Failures, BreakerCooldown: cfg.Breaker.Cooldown})
	for _, r := range cfg.Replicas {
		p.Add(r.ID, r.URL, r.Model, r.MaxInflight)
	}
	client := gateway.NewClient()
	p.CheckAll(ctx, client, cfg.HealthEvery)
	go p.Watch(ctx, client, cfg.HealthEvery)

	var limiter ratelimit.Limiter = ratelimit.NewMemory()
	if cfg.RedisAddr != "" {
		// Short timeouts: if Redis is down we fail open, so fail quickly.
		rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, DialTimeout: 100 * time.Millisecond,
			ReadTimeout: 100 * time.Millisecond, WriteTimeout: 100 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
		defer rdb.Close()
		limiter = ratelimit.NewRedis(rdb)
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           gateway.New(cfg, p, limiter, telemetry.New(p), client).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// No WriteTimeout: it would cut long streams. Each write has its own deadline.
	}
	ctlListener, err := net.Listen("tcp", cfg.ControlListen)
	if err != nil {
		return fmt.Errorf("control listener: %w", err)
	}
	ctl := grpc.NewServer()
	pb.RegisterControlServer(ctl, &control.Server{Pool: p})
	defer ctl.Stop()

	errs := make(chan error, 2)
	go func() { errs <- ctl.Serve(ctlListener) }()
	go func() { errs <- srv.ListenAndServe() }()
	slog.Info("gateway up", "http", cfg.Listen, "control", cfg.ControlListen, "policy", cfg.Policy, "replicas", len(cfg.Replicas))

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down: finishing running requests")
	sctx, cancel := context.WithTimeout(context.Background(), cfg.Timeouts.Shutdown)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
