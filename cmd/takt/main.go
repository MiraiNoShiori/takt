package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/api"
	"github.com/MiraiNoShiori/takt/internal/config"
	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/runner"
	"github.com/MiraiNoShiori/takt/internal/scheduler"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/MiraiNoShiori/takt/web"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

// version can be overridden at build time via:
// -ldflags "-s -w -X main.version=0.3.0"
var version = "0.3.0"

type compositeRunnerControl struct {
	local  *runner.Runner
	remote *agent.Hub
}

func (c compositeRunnerControl) Notify() {
	if c.local != nil {
		c.local.Notify()
	}
	if c.remote != nil {
		c.remote.Notify()
	}
}

func (c compositeRunnerControl) CancelRun(runID uuid.UUID) bool {
	canceled := false
	if c.local != nil && c.local.CancelRun(runID) {
		canceled = true
	}
	if c.remote != nil && c.remote.CancelRun(runID) {
		canceled = true
	}
	return canceled
}

func main() {
	cmd := "server"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	switch cmd {
	case "version":
		fmt.Printf("takt %s\n", version)
		return
	case "migrate":
		if err := runMigrate(logger); err != nil {
			logger.Error("migrate failed", "err", err)
			os.Exit(1)
		}
		return
	case "server":
		if err := runServer(logger); err != nil {
			logger.Error("server exited with error", "err", err)
			os.Exit(1)
		}
		return
	case "agent":
		if err := runAgent(logger); err != nil {
			logger.Error("agent exited with error", "err", err)
			os.Exit(1)
		}
		return
	default:
		fmt.Fprintf(os.Stderr, "usage: takt [server|agent|migrate|version]\n")
		os.Exit(2)
	}
}

func runMigrate(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	if err := repository.Migrate(ctx, pool); err != nil {
		return err
	}
	logger.Info("migrations applied successfully")
	return nil
}

func runAgent(logger *slog.Logger) error {
	cfg, err := config.LoadAgent()
	if err != nil {
		return err
	}
	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dispatcher := executor.NewDispatcher(cfg.EnableShell, cfg.HTTPAllowPrivate, cfg.MaxOutputBytes)
	client := agent.NewClient(dispatcher, agent.ClientOptions{
		ServerAddr:       cfg.ServerAddr,
		AgentID:          cfg.AgentID,
		Version:          version,
		Token:            cfg.Token,
		Labels:           cfg.Labels,
		Concurrency:      cfg.Concurrency,
		Heartbeat:        cfg.Heartbeat,
		ReconnectBackoff: cfg.ReconnectBackoff,
		Logger:           logger,
	})

	logger.Info("takt remote agent starting",
		"version", version,
		"agent_id", cfg.AgentID,
		"server", cfg.ServerAddr,
		"labels", cfg.Labels,
		"concurrency", cfg.Concurrency,
		"shell_enabled", cfg.EnableShell,
		"http_allow_private", cfg.HTTPAllowPrivate,
	)
	if err := client.Run(rootCtx); err != nil {
		return err
	}
	logger.Info("takt remote agent stopped cleanly")
	return nil
}

func runServer(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(rootCtx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	if err := repository.Migrate(rootCtx, pool); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}

	metrics := telemetry.NewMetrics()
	cryptoBox, err := security.NewCryptoBox(cfg.SecretKey)
	if err != nil {
		return fmt.Errorf("init crypto box: %w", err)
	}
	auth := security.NewAuthenticator(cfg.AuthToken, cfg.AdminPassword, cfg.SecretKey, cfg.SessionTTL)
	notifier := notify.NewDispatcher(cfg.HTTPAllowPrivate, cfg.AlertRateWindow, cfg.AlertRateMax)

	var broker logbus.Broker
	logBusMode := "memory"
	if cfg.RedisAddr != "" {
		rb := logbus.NewRedisBroker(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB, 128, 256, logger)
		defer rb.Close()
		broker = rb
		logBusMode = "redis"
	} else {
		broker = logbus.NewMemoryBroker(128, 256)
	}

	store := repository.NewPostgresStore(pool)
	dispatcher := executor.NewDispatcher(cfg.EnableShell, cfg.HTTPAllowPrivate, cfg.MaxOutputBytes)

	jobRunner := runner.New(store, dispatcher, broker, runner.Options{
		WorkerID:           cfg.InstanceID,
		Concurrency:        cfg.WorkerConcurrency,
		LeaseDuration:      cfg.LeaseDuration,
		LeaseRenewInterval: cfg.LeaseRenewInterval,
		ShutdownGrace:      cfg.ShutdownGrace,
		Logger:             logger,
		CryptoBox:          cryptoBox,
		Notifier:           notifier,
		Metrics:            metrics,
	})

	var agentHub *agent.Hub
	var grpcServer *grpc.Server
	var grpcLis net.Listener
	if cfg.GRPCAddr != "" {
		agentHub = agent.NewHub(store, broker, agent.HubOptions{
			ServerInstanceID:  cfg.InstanceID,
			AgentToken:        cfg.AgentToken,
			LeaseDuration:     cfg.LeaseDuration,
			HeartbeatInterval: cfg.LeaseRenewInterval,
			Logger:            logger,
			CryptoBox:         cryptoBox,
			Notifier:          notifier,
			Metrics:           metrics,
		})
		grpcLis, err = net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
		}
		grpcServer = agent.NewGRPCServer(agentHub)
	}

	ctrl := compositeRunnerControl{local: jobRunner, remote: agentHub}

	sched := scheduler.New(
		store,
		cfg.SchedulerTick,
		logger,
		ctrl.Notify,
		func(runID uuid.UUID) { ctrl.CancelRun(runID) },
	)
	sched.SetMetrics(metrics)

	svc := service.New(store, dispatcher, broker, ctrl, service.Options{
		CryptoBox:      cryptoBox,
		Notifier:       notifier,
		LogBusMode:     logBusMode,
		Metrics:        metrics,
		GRPCAddr:       cfg.GRPCAddr,
		PprofEnabled:   cfg.EnablePprof,
		MetricsEnabled: cfg.MetricsEnabled,
	})
	webFS, err := web.DistFS()
	if err != nil {
		return fmt.Errorf("load embedded web assets: %w", err)
	}

	httpServer := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewRouter(svc, api.RouterOptions{
			Auth:          auth,
			WebFS:         webFS,
			Metrics:       metrics,
			EnableMetrics: cfg.MetricsEnabled,
			EnablePprof:   cfg.EnablePprof,
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}

	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		sched.Run(rootCtx)
	}()
	go func() {
		defer bgWG.Done()
		jobRunner.Run(rootCtx)
	}()
	if agentHub != nil {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			agentHub.Run(rootCtx)
		}()
	}

	errCh := make(chan error, 2)
	if grpcServer != nil {
		go func() {
			logger.Info("takt gRPC agent server listening", "grpc_addr", grpcLis.Addr().String(), "agent_token_required", cfg.AgentToken != "")
			if err := grpcServer.Serve(grpcLis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				errCh <- fmt.Errorf("grpc serve: %w", err)
			}
		}()
	}

	go func() {
		logger.Info("takt server listening",
			"version", version,
			"addr", cfg.HTTPAddr,
			"grpc_addr", cfg.GRPCAddr,
			"instance_id", cfg.InstanceID,
			"shell_enabled", cfg.EnableShell,
			"http_allow_private", cfg.HTTPAllowPrivate,
			"auth_enabled", auth.Enabled(),
			"secret_key_configured", cryptoBox.Configured(),
			"metrics_enabled", cfg.MetricsEnabled,
			"pprof_enabled", cfg.EnablePprof,
			"logbus", logBusMode,
			"worker_concurrency", cfg.WorkerConcurrency,
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		stop()
		if grpcServer != nil {
			grpcServer.GracefulStop()
		}
		bgWG.Wait()
		return err
	case <-rootCtx.Done():
		logger.Info("shutdown signal received; draining HTTP/gRPC servers and active runs", "grace", cfg.ShutdownGrace)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
		if grpcServer != nil {
			grpcDone := make(chan struct{})
			go func() {
				grpcServer.GracefulStop()
				close(grpcDone)
			}()
			select {
			case <-grpcDone:
			case <-shutdownCtx.Done():
				grpcServer.Stop()
			}
		}
		bgWG.Wait()
		logger.Info("takt server stopped cleanly")
		return nil
	}
}
