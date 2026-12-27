package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/api"
	"github.com/MiraiNoShiori/takt/internal/config"
	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/runner"
	"github.com/MiraiNoShiori/takt/internal/scheduler"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/MiraiNoShiori/takt/internal/transport"
	"github.com/MiraiNoShiori/takt/web"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// version can be overridden at build time via:
// -ldflags "-s -w -X main.version=0.4.0"
var version = "0.4.0"

type compositeRunnerControl struct {
	local  *runner.Runner
	remote *agent.Hub
}

func (c *compositeRunnerControl) Notify() {
	if c.local != nil {
		c.local.Notify()
	}
	if c.remote != nil {
		c.remote.Notify()
	}
}

func (c *compositeRunnerControl) CancelRun(runID uuid.UUID) bool {
	canceled := false
	if c.local != nil && c.local.CancelRun(runID) {
		canceled = true
	}
	if c.remote != nil && c.remote.CancelRun(runID) {
		canceled = true
	}
	return canceled
}

type combinedStore interface {
	service.Store
	scheduler.Store
	runner.Store
	agent.Store
}

func parseCLI(args []string) (cmd string, localMode bool) {
	cmd = "server"
	rest := args
	if len(args) > 0 && args[0] != "" && args[0][0] != '-' {
		cmd = args[0]
		rest = args[1:]
	}
	for _, a := range rest {
		if a == "--local" {
			localMode = true
		}
	}
	return cmd, localMode
}

func main() {
	cmd, localMode := parseCLI(os.Args[1:])
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	switch cmd {
	case "version":
		fmt.Printf("takt %s\n", version)
		return
	case "migrate":
		if err := runMigrate(logger, localMode); err != nil {
			logger.Error("migrate failed", "err", err)
			os.Exit(1)
		}
		return
	case "server":
		if err := runServer(logger, localMode); err != nil {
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
	case "bench":
		if err := runBench(); err != nil {
			logger.Error("bench failed", "err", err)
			os.Exit(1)
		}
		return
	default:
		fmt.Fprintf(os.Stderr, "usage: takt [server [--local]|agent|migrate|bench|version]\n")
		os.Exit(2)
	}
}

func runMigrate(logger *slog.Logger, localMode bool) error {
	if localMode {
		_ = os.Setenv("TAKT_DATABASE_URL", "local://./data/takt.wal")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if config.IsLocalDatabaseURL(cfg.DatabaseURL) {
		logger.Info("local WAL store requires no SQL migrations (no-op)", "database_url", cfg.DatabaseURL)
		return nil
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

func runServer(logger *slog.Logger, localMode bool) error {
	if localMode {
		_ = os.Setenv("TAKT_DATABASE_URL", "local://./data/takt.wal")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var store combinedStore
	var storageMode string
	var pool *pgxpool.Pool

	if config.IsLocalDatabaseURL(cfg.DatabaseURL) {
		walStore, err := repository.NewWALStore(cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("open local wal store: %w", err)
		}
		store = walStore
		storageMode = "wal"
	} else {
		pool, err = pgxpool.New(rootCtx, cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("connect postgres: %w", err)
		}
		defer pool.Close()

		if err := repository.Migrate(rootCtx, pool); err != nil {
			return fmt.Errorf("apply migrations: %w", err)
		}
		store = repository.NewPostgresStore(pool)
		storageMode = "postgres"
	}

	closeStore := func() {
		if c, ok := store.(io.Closer); ok {
			if err := c.Close(); err != nil {
				logger.Warn("close store failed", "err", err)
			}
		}
	}

	metrics := telemetry.NewMetrics()
	cryptoBox, err := security.NewCryptoBox(cfg.SecretKey)
	if err != nil {
		closeStore()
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

	dispatcher := executor.NewDispatcher(cfg.EnableShell, cfg.HTTPAllowPrivate, cfg.MaxOutputBytes)

	ctrl := &compositeRunnerControl{}
	onPending := func() { ctrl.Notify() }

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
		OnPendingEnqueue:   onPending,
	})

	var agentHub *agent.Hub
	var agentLis net.Listener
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
			OnPendingEnqueue:  onPending,
		})
		agentLis, err = net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			closeStore()
			return fmt.Errorf("listen agent transport %s: %w", cfg.GRPCAddr, err)
		}
	}

	ctrl.local = jobRunner
	ctrl.remote = agentHub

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
		if agentLis != nil {
			_ = agentLis.Close()
		}
		closeStore()
		return fmt.Errorf("load embedded web assets: %w", err)
	}

	httpServer := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewRouter(svc, api.RouterOptions{
			Auth:          auth,
			WebFS:         webFS,
			StaticHandler: web.StaticHandler(),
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
	if agentHub != nil && agentLis != nil {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			logger.Info("takt agent transport server listening", "addr", agentLis.Addr().String(), "agent_token_required", cfg.AgentToken != "")
			if err := agentHub.Serve(rootCtx, agentLis); err != nil && !errors.Is(err, net.ErrClosed) {
				errCh <- fmt.Errorf("agent transport serve: %w", err)
			}
		}()
	}

	go func() {
		logger.Info("takt server listening",
			"version", version,
			"addr", cfg.HTTPAddr,
			"agent_addr", cfg.GRPCAddr,
			"storage", storageMode,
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
		if agentLis != nil {
			_ = agentLis.Close()
		}
		bgWG.Wait()
		closeStore()
		return err
	case <-rootCtx.Done():
		logger.Info("shutdown signal received; draining HTTP/agent servers and active runs", "grace", cfg.ShutdownGrace)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
		if agentLis != nil {
			_ = agentLis.Close()
		}
		bgWG.Wait()
		closeStore()
		logger.Info("takt server stopped cleanly")
		return nil
	}
}

type benchResult struct {
	Version   string              `json:"version"`
	Timestamp string              `json:"timestamp"`
	Metrics   map[string]benchRow `json:"benchmarks"`
}

type benchRow struct {
	Iterations int     `json:"iterations"`
	ElapsedMs  float64 `json:"elapsed_ms"`
	NsPerOp    float64 `json:"ns_per_op"`
	OpsPerSec  float64 `json:"ops_per_sec"`
}

func runBench() error {
	results := make(map[string]benchRow, 4)

	// 1. Cron parsing + Next evaluation
	const cronIters = 10000
	baseTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	t0 := time.Now()
	expr, err := scheduler.ParseCron("*/5 * * * *")
	if err != nil {
		return err
	}
	cur := baseTime
	for i := 0; i < cronIters; i++ {
		cur = expr.Next(cur)
	}
	results["cron_next"] = makeBenchRow(cronIters, time.Since(t0))

	// 2. WALStore CreateRun + ClaimPendingRuns + CompleteRun
	const walIters = 500
	tmpDir, err := os.MkdirTemp("", "takt-bench-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	walStore, err := repository.NewWALStore("local://" + filepath.Join(tmpDir, "bench.wal"))
	if err != nil {
		return err
	}
	defer walStore.Close()

	ctx := context.Background()
	job, err := walStore.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "bench-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
	})
	if err != nil {
		return err
	}

	t0 = time.Now()
	for i := 0; i < walIters; i++ {
		run, _, err := walStore.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: baseTime,
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil {
			return err
		}
		claimed, err := walStore.ClaimPendingRuns(ctx, "bench-worker", baseTime.Add(time.Second), 30*time.Second, 1)
		if err != nil || len(claimed) != 1 {
			return fmt.Errorf("wal claim failed: len=%d err=%v", len(claimed), err)
		}
		if err := walStore.CompleteRun(ctx, run.ID, model.RunSucceeded, nil, "", baseTime.Add(2*time.Second)); err != nil {
			return err
		}
	}
	results["wal_claim_complete"] = makeBenchRow(walIters, time.Since(t0))

	// 3. TKT1 Transport loopback roundtrip
	const transportIters = 1000
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer lis.Close()
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		raw, err := lis.Accept()
		if err != nil {
			return
		}
		srv := transport.NewConn(raw)
		defer srv.Close()
		for {
			f, err := srv.ReadFrame()
			if err != nil {
				return
			}
			if err := srv.WriteRaw(transport.FramePong, 0, f.Payload); err != nil {
				return
			}
		}
	}()
	cli, err := transport.Dial(ctx, lis.Addr().String())
	if err != nil {
		return err
	}
	ping := transport.Ping{TimestampUnixMs: baseTime.UnixMilli()}
	t0 = time.Now()
	for i := 0; i < transportIters; i++ {
		if err := cli.SendJSON(transport.FramePing, ping); err != nil {
			return err
		}
		if _, err := cli.ReadFrame(); err != nil {
			return err
		}
	}
	results["transport_roundtrip"] = makeBenchRow(transportIters, time.Since(t0))
	_ = cli.Close()
	<-srvDone

	// 4. DAG Downstream Propagation
	const dagIters = 500
	dagStore, err := repository.NewWALStore("memory://")
	if err != nil {
		return err
	}
	parentJob, err := dagStore.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "dag-parent",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
	})
	if err != nil {
		return err
	}
	_, err = dagStore.CreateJob(ctx, model.Job{
		ID:               uuid.New(),
		Name:             "dag-child",
		Kind:             model.JobKindHTTPProbe,
		Schedule:         "@hourly",
		Timezone:         "UTC",
		OverlapPolicy:    model.OverlapQueue,
		TimeoutSeconds:   10,
		Spec:             json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:          true,
		DependsOn:        []uuid.UUID{parentJob.ID},
		TriggerCondition: model.TriggerConditionOnSuccess,
	})
	if err != nil {
		return err
	}
	parentRun := model.JobRun{
		ID:     uuid.New(),
		JobID:  parentJob.ID,
		Status: model.RunSucceeded,
	}
	t0 = time.Now()
	for i := 0; i < dagIters; i++ {
		parentRun.ID = uuid.New()
		n := runner.TriggerDownstream(ctx, dagStore, parentRun, nil, nil)
		if n != 1 {
			return fmt.Errorf("expected 1 downstream trigger, got %d", n)
		}
	}
	results["dag_propagate"] = makeBenchRow(dagIters, time.Since(t0))

	out := benchResult{
		Version:   version,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Metrics:   results,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func makeBenchRow(iters int, d time.Duration) benchRow {
	ns := float64(d.Nanoseconds()) / float64(iters)
	ops := float64(iters) / d.Seconds()
	return benchRow{
		Iterations: iters,
		ElapsedMs:  float64(d.Microseconds()) / 1000.0,
		NsPerOp:    ns,
		OpsPerSec:  ops,
	}
}
