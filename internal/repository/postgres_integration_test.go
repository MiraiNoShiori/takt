package repository_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/api"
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
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openTestDB(t *testing.T) (*pgxpool.Pool, *repository.PostgresStore) {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("TAKT_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set TAKT_TEST_DATABASE_URL to run PostgreSQL integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect test postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := repository.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test postgres: %v", err)
	}
	// Idempotency check: running Migrate a second time must be a no-op.
	if err := repository.Migrate(ctx, pool); err != nil {
		t.Fatalf("second migrate call failed: %v", err)
	}

	if _, err := pool.Exec(ctx, `TRUNCATE TABLE agents, alert_events, alert_channels, secrets, run_logs, job_runs, jobs RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	return pool, repository.NewPostgresStore(pool)
}

func TestPostgres_ScheduleSlotIdempotency(t *testing.T) {
	_, store := openTestDB(t)
	ctx := context.Background()

	next := time.Now().UTC().Truncate(time.Second)
	job, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "slot-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "*/5 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
		NextRunAt:      &next,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	slot := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	_, created1, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       job.ID,
		TriggerType: model.TriggerSchedule,
		ScheduledAt: slot,
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil || !created1 {
		t.Fatalf("first CreateRun failed: created=%v err=%v", created1, err)
	}

	_, created2, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       job.ID,
		TriggerType: model.TriggerSchedule,
		ScheduledAt: slot,
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		t.Fatalf("duplicate CreateRun unexpected error: %v", err)
	}
	if created2 {
		t.Fatal("expected duplicate (job_id, scheduled_at) schedule run to be ignored by unique slot index")
	}
}

func TestPostgres_ConcurrentSkipLockedClaim(t *testing.T) {
	_, store := openTestDB(t)
	ctx := context.Background()

	now := time.Now().UTC()
	job, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "skip-locked-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "*/5 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
		NextRunAt:      &now,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	const totalRuns = 24
	for i := 0; i < totalRuns; i++ {
		_, created, err := store.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: now.Add(-time.Second),
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil || !created {
			t.Fatalf("seed pending run %d: created=%v err=%v", i, created, err)
		}
	}

	var mu sync.Mutex
	claimedByID := make(map[uuid.UUID]string, totalRuns)
	var wg sync.WaitGroup

	const workers = 8
	for w := 0; w < workers; w++ {
		wg.Add(1)
		workerName := "worker-" + string(rune('A'+w))
		go func(name string) {
			defer wg.Done()
			for {
				runs, err := store.ClaimPendingRuns(ctx, name, time.Now().UTC(), 30*time.Second, 2)
				if err != nil {
					t.Errorf("%s ClaimPendingRuns error: %v", name, err)
					return
				}
				if len(runs) == 0 {
					return
				}
				mu.Lock()
				for _, run := range runs {
					if prev, dup := claimedByID[run.ID]; dup {
						t.Errorf("run %s claimed twice: by %s and %s", run.ID, prev, name)
					}
					claimedByID[run.ID] = name
				}
				mu.Unlock()
			}
		}(workerName)
	}
	wg.Wait()

	if len(claimedByID) != totalRuns {
		t.Fatalf("expected all %d runs to be claimed exactly once, got %d", totalRuns, len(claimedByID))
	}
}

func TestPostgres_LeaseRenewAndZombieReaper(t *testing.T) {
	_, store := openTestDB(t)
	ctx := context.Background()

	now := time.Now().UTC()
	job, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "lease-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapSkip,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
		NextRunAt:      &now,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	_, _, err = store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       job.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: now.Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	claimed, err := store.ClaimPendingRuns(ctx, "worker-1", now, 5*time.Second, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimPendingRuns: len=%d err=%v", len(claimed), err)
	}
	runID := claimed[0].ID

	ok, err := store.RenewLease(ctx, runID, "wrong-worker", now.Add(20*time.Second))
	if err != nil || ok {
		t.Fatalf("expected wrong worker lease renew to fail, got ok=%v err=%v", ok, err)
	}

	ok, err = store.RenewLease(ctx, runID, "worker-1", now.Add(10*time.Second))
	if err != nil || !ok {
		t.Fatalf("expected owner lease renew to succeed, got ok=%v err=%v", ok, err)
	}

	reaped, err := store.ReapExpiredLeases(ctx, now.Add(11*time.Second))
	if err != nil || reaped != 1 {
		t.Fatalf("expected ReapExpiredLeases=1, got %d err=%v", reaped, err)
	}

	got, err := store.GetRun(ctx, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.Status != model.RunFailed || !strings.Contains(got.ErrorMessage, "lease expired") {
		t.Fatalf("expected zombie run to be marked failed with lease expired, got %+v", got)
	}
}

func TestPostgres_EndToEndSchedulerRunnerAndAPI(t *testing.T) {
	_, store := openTestDB(t)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true,"service":"takt-e2e"}`))
	}))
	defer target.Close()

	broker := logbus.NewMemoryBroker(64, 64)
	disp := executor.NewDispatcher(false, true, 64*1024)
	jobRunner := runner.New(store, disp, broker, runner.Options{
		WorkerID:           "e2e-worker",
		Concurrency:        2,
		PollInterval:       50 * time.Millisecond,
		LeaseDuration:      10 * time.Second,
		LeaseRenewInterval: 2 * time.Second,
		ShutdownGrace:      5 * time.Second,
	})
	sched := scheduler.New(store, 200*time.Millisecond, nil, jobRunner.Notify, func(id uuid.UUID) {
		jobRunner.CancelRun(id)
	})
	svc := service.New(store, disp, broker, jobRunner)
	apiServer := httptest.NewServer(api.NewRouter(svc))
	defer apiServer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		sched.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		jobRunner.Run(ctx)
	}()
	defer func() {
		cancel()
		wg.Wait()
	}()

	// 1. Create HTTP probe job via API.
	createBody, _ := json.Marshal(map[string]any{
		"name":            "e2e-http-probe",
		"kind":            "http_probe",
		"schedule":        "@hourly",
		"timeout_seconds": 10,
		"spec": map[string]any{
			"url":             target.URL,
			"expected_status": 200,
			"body_contains":   "takt-e2e",
		},
	})
	resp, err := http.Post(apiServer.URL+"/api/v1/jobs", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatalf("POST /api/v1/jobs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", resp.StatusCode)
	}
	var job model.Job
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		t.Fatalf("decode job: %v", err)
	}

	// 2. Trigger job manually via API.
	trigResp, err := http.Post(apiServer.URL+"/api/v1/jobs/"+job.ID.String()+"/trigger", "application/json", nil)
	if err != nil {
		t.Fatalf("POST trigger: %v", err)
	}
	defer trigResp.Body.Close()
	if trigResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", trigResp.StatusCode)
	}
	var triggered model.JobRun
	if err := json.NewDecoder(trigResp.Body).Decode(&triggered); err != nil {
		t.Fatalf("decode run: %v", err)
	}

	// 3. Wait for Postgres-backed Runner to claim, execute, persist logs, and complete.
	deadline := time.Now().Add(5 * time.Second)
	var finalRun model.JobRun
	for time.Now().Before(deadline) {
		r, err := store.GetRun(context.Background(), triggered.ID)
		if err != nil {
			t.Fatalf("GetRun: %v", err)
		}
		finalRun = r
		if r.Status.IsTerminal() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if finalRun.Status != model.RunSucceeded {
		t.Fatalf("expected e2e run succeeded, got %+v", finalRun)
	}
	if finalRun.ExitCode == nil || *finalRun.ExitCode != 200 {
		t.Fatalf("expected HTTP exit_code=200, got %v", finalRun.ExitCode)
	}

	// 4. Verify persisted logs via API and SSE replay.
	logs, err := store.ListRunLogs(context.Background(), triggered.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListRunLogs: %v", err)
	}
	if len(logs) < 2 {
		t.Fatalf("expected at least 2 persisted log entries, got %d", len(logs))
	}

	sseResp, err := http.Get(apiServer.URL + "/api/v1/runs/" + triggered.ID.String() + "/logs/stream")
	if err != nil {
		t.Fatalf("GET SSE logs: %v", err)
	}
	defer sseResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(sseResp.Body)
	sseText := buf.String()
	if !strings.Contains(sseText, "event: log") || !strings.Contains(sseText, "event: done") {
		t.Fatalf("expected SSE log and done events, got:\n%s", sseText)
	}
}

func TestPostgres_M2SecretsRedactionAndAlerts(t *testing.T) {
	_, store := openTestDB(t)

	var probeStatus atomic.Int32
	probeStatus.Store(http.StatusInternalServerError)
	var seenAuthHeader atomic.Value

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuthHeader.Store(r.Header.Get("Authorization"))
		w.WriteHeader(int(probeStatus.Load()))
		_, _ = w.Write([]byte("status-check"))
	}))
	defer target.Close()

	var alertMu sync.Mutex
	var receivedEvents []notify.Message
	alertSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg notify.Message
		if err := json.NewDecoder(r.Body).Decode(&msg); err == nil {
			alertMu.Lock()
			receivedEvents = append(receivedEvents, msg)
			alertMu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer alertSrv.Close()

	box, err := security.NewCryptoBox("pg-integration-master-key")
	if err != nil {
		t.Fatalf("NewCryptoBox: %v", err)
	}
	notifier := notify.NewDispatcher(true, 5*time.Minute, 1) // Max 1 failure alert per 5m to verify rate limit!
	broker := logbus.NewMemoryBroker(64, 64)
	disp := executor.NewDispatcher(false, true, 64*1024)
	jobRunner := runner.New(store, disp, broker, runner.Options{
		WorkerID:           "m2-e2e-worker",
		Concurrency:        2,
		PollInterval:       40 * time.Millisecond,
		LeaseDuration:      10 * time.Second,
		LeaseRenewInterval: 2 * time.Second,
		ShutdownGrace:      5 * time.Second,
		CryptoBox:          box,
		Notifier:           notifier,
	})
	svc := service.New(store, disp, broker, jobRunner, service.Options{
		CryptoBox: box,
		Notifier:  notifier,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		jobRunner.Run(ctx)
	}()
	defer func() {
		cancel()
		wg.Wait()
	}()

	const secretPlain = "takt_secret_token_987654321"
	if _, err := svc.UpsertSecret(context.Background(), service.UpsertSecretInput{
		Name:        "PROBE_TOKEN",
		Value:       secretPlain,
		Description: "Bearer token for probe",
	}); err != nil {
		t.Fatalf("UpsertSecret: %v", err)
	}

	ch, err := svc.CreateAlertChannel(context.Background(), service.CreateAlertChannelInput{
		Name: "e2e-webhook",
		Kind: model.AlertChannelWebhook,
		Config: model.AlertChannelConfig{
			URL: alertSrv.URL + "/hook",
		},
	})
	if err != nil {
		t.Fatalf("CreateAlertChannel: %v", err)
	}

	specBytes, _ := json.Marshal(model.HTTPProbeSpec{
		URL: target.URL + "/check?token=${{secrets.PROBE_TOKEN}}",
		Headers: map[string]string{
			"Authorization": "Bearer ${{secrets.PROBE_TOKEN}}",
		},
		ExpectedStatus: 200,
	})
	alertOnRec := true
	job, err := svc.CreateJob(context.Background(), service.CreateJobInput{
		Name:            "m2-secret-alert-job",
		Kind:            model.JobKindHTTPProbe,
		Schedule:        "@hourly",
		TimeoutSeconds:  10,
		Spec:            specBytes,
		AlertChannelIDs: []uuid.UUID{ch.ID},
		AlertOnRecovery: &alertOnRec,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	waitRun := func(runID uuid.UUID) model.JobRun {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			r, err := store.GetRun(context.Background(), runID)
			if err == nil && r.Status.IsTerminal() {
				return r
			}
			time.Sleep(40 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for run %s", runID)
		return model.JobRun{}
	}

	// Run 1: fails -> sends failure alert; logs MUST redact secretPlain!
	run1, err := svc.TriggerJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("TriggerJob 1: %v", err)
	}
	res1 := waitRun(run1.ID)
	if res1.Status != model.RunFailed {
		t.Fatalf("expected run1 failed, got %s", res1.Status)
	}
	if gotHeader, _ := seenAuthHeader.Load().(string); gotHeader != "Bearer "+secretPlain {
		t.Fatalf("expected secret injected into header, got %q", gotHeader)
	}
	logs1, err := store.ListRunLogs(context.Background(), run1.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListRunLogs: %v", err)
	}
	foundRedacted := false
	for _, l := range logs1 {
		if strings.Contains(l.Content, secretPlain) {
			t.Fatalf("secret leaked in persisted run_logs: %q", l.Content)
		}
		if strings.Contains(l.Content, security.RedactedPlaceholder) {
			foundRedacted = true
		}
	}
	if !foundRedacted {
		t.Fatalf("expected [REDACTED] placeholder in URL log line, got logs: %+v", logs1)
	}

	// Run 2: fails again immediately -> must be suppressed by rate limiter (max=1).
	run2, err := svc.TriggerJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("TriggerJob 2: %v", err)
	}
	res2 := waitRun(run2.ID)
	if res2.Status != model.RunFailed {
		t.Fatalf("expected run2 failed, got %s", res2.Status)
	}

	// Run 3: target recovers (200) -> recovery alert MUST bypass failure limiter and send!
	probeStatus.Store(http.StatusOK)
	run3, err := svc.TriggerJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("TriggerJob 3: %v", err)
	}
	res3 := waitRun(run3.ID)
	if res3.Status != model.RunSucceeded {
		t.Fatalf("expected run3 succeeded, got %s", res3.Status)
	}

	// Verify alert events in DB (sent failed, suppressed failed, sent recovered) and delivered webhooks (2).
	deadline := time.Now().Add(3 * time.Second)
	var events []model.AlertEvent
	for time.Now().Before(deadline) {
		events, _ = store.ListAlertEvents(context.Background(), 20)
		if len(events) >= 3 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if len(events) != 3 {
		t.Fatalf("expected 3 alert_events (sent, suppressed, recovered), got %d: %+v", len(events), events)
	}

	alertMu.Lock()
	gotCount := len(receivedEvents)
	alertMu.Unlock()
	if gotCount != 2 {
		t.Fatalf("expected 2 webhook deliveries (1 failed + 1 recovered, 1 suppressed), got %d", gotCount)
	}
}

func TestPostgres_M3RemoteGRPCAgentRoutingAndFailover(t *testing.T) {
	_, store := openTestDB(t)
	ctx := context.Background()

	firstHit := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	var hitCount atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/failover" && hitCount.Add(1) == 1 {
			firstHit <- struct{}{}
			select {
			case <-releaseFirst:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("remote-ok"))
	}))
	defer target.Close()
	defer close(releaseFirst)

	broker := logbus.NewMemoryBroker(64, 64)
	metrics := telemetry.NewMetrics()
	hub := agent.NewHub(store, broker, agent.HubOptions{
		ServerInstanceID:  "pg-m3-server",
		AgentToken:        "pg-agent-token",
		PollInterval:      30 * time.Millisecond,
		LeaseDuration:     10 * time.Second,
		HeartbeatInterval: 250 * time.Millisecond,
		Metrics:           metrics,
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc: %v", err)
	}
	grpcSrv := agent.NewGRPCServer(hub)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer func() {
		grpcSrv.Stop()
		_ = lis.Close()
	}()

	hubCtx, cancelHub := context.WithCancel(ctx)
	defer cancelHub()
	go hub.Run(hubCtx)

	// Verify local ClaimPendingRuns ignores remote-labeled jobs.
	specRemote, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/failover", ExpectedStatus: 200})
	remoteJob, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "pg-edge-failover-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		MaxRetries:     1,
		Spec:           specRemote,
		Enabled:        true,
		TargetLabels:   map[string]string{"env": "edge"},
	})
	if err != nil {
		t.Fatalf("CreateJob remote: %v", err)
	}

	run, _, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       remoteJob.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC().Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	localClaimed, err := store.ClaimPendingRuns(ctx, "local-srv", time.Now().UTC(), 10*time.Second, 5)
	if err != nil {
		t.Fatalf("local ClaimPendingRuns: %v", err)
	}
	if len(localClaimed) != 0 {
		t.Fatalf("expected local runner not to claim remote-labeled job, claimed %d", len(localClaimed))
	}

	// Start Agent A; wait until it begins executing the run, then bring up Agent B and kill Agent A.
	ctxA, cancelA := context.WithCancel(ctx)
	agentA := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  lis.Addr().String(),
		AgentID:     "pg-agent-a",
		Version:     "0.3.0-m3",
		Token:       "pg-agent-token",
		Labels:      map[string]string{"env": "edge", "zone": "a"},
		Concurrency: 2,
		Heartbeat:   250 * time.Millisecond,
	})
	go func() { _ = agentA.RunOnce(ctxA) }()

	select {
	case <-firstHit:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pg-agent-a to start run")
	}

	ctxB, cancelB := context.WithCancel(ctx)
	defer cancelB()
	agentB := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  lis.Addr().String(),
		AgentID:     "pg-agent-b",
		Version:     "0.3.0-m3",
		Token:       "pg-agent-token",
		Labels:      map[string]string{"env": "edge", "zone": "b"},
		Concurrency: 2,
		Heartbeat:   250 * time.Millisecond,
	})
	go func() { _ = agentB.RunOnce(ctxB) }()

	waitOnline := time.Now().Add(4 * time.Second)
	for time.Now().Before(waitOnline) && hub.OnlineCount() < 2 {
		time.Sleep(25 * time.Millisecond)
	}
	cancelA()

	deadline := time.Now().Add(6 * time.Second)
	var finalRun model.JobRun
	for time.Now().Before(deadline) {
		r, err := store.GetRun(ctx, run.ID)
		if err == nil && r.Status.IsTerminal() {
			finalRun = r
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	if finalRun.Status != model.RunSucceeded {
		t.Fatalf("expected failover run to succeed on Postgres, got %+v", finalRun)
	}
	if finalRun.WorkerID != "agent:pg-agent-b" {
		t.Fatalf("expected worker_id=agent:pg-agent-b, got %q", finalRun.WorkerID)
	}

	agents, err := store.ListAgents(ctx)
	if err != nil {
		t.Fatalf("ListAgents: %v", err)
	}
	if len(agents) != 2 {
		t.Fatalf("expected 2 persisted agents, got %d", len(agents))
	}
}

func TestPostgres_M3HighConcurrencyClaimLatency(t *testing.T) {
	_, store := openTestDB(t)
	ctx := context.Background()

	now := time.Now().UTC()
	job, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "bench-skip-locked",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
		NextRunAt:      &now,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	const totalRuns = 200
	const workers = 8
	const batchSize = 4

	seedStart := time.Now()
	for i := 0; i < totalRuns; i++ {
		_, created, err := store.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: now.Add(-time.Millisecond),
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil || !created {
			t.Fatalf("seed run %d: created=%v err=%v", i, created, err)
		}
	}
	seedElapsed := time.Since(seedStart)

	var mu sync.Mutex
	seen := make(map[uuid.UUID]string, totalRuns)
	var claimLatencies []time.Duration
	var wg sync.WaitGroup

	claimStart := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		workerName := "bench-worker-" + string(rune('0'+w))
		go func(name string) {
			defer wg.Done()
			for {
				t0 := time.Now()
				claimed, err := store.ClaimPendingRuns(ctx, name, time.Now().UTC(), 30*time.Second, batchSize)
				lat := time.Since(t0)
				if err != nil {
					t.Errorf("%s claim error: %v", name, err)
					return
				}
				if len(claimed) == 0 {
					return
				}
				mu.Lock()
				claimLatencies = append(claimLatencies, lat)
				for _, r := range claimed {
					if prev, dup := seen[r.ID]; dup {
						t.Errorf("duplicate claim for %s: %s and %s", r.ID, prev, name)
					}
					seen[r.ID] = name
				}
				mu.Unlock()
			}
		}(workerName)
	}
	wg.Wait()
	claimElapsed := time.Since(claimStart)

	if len(seen) != totalRuns {
		t.Fatalf("expected %d unique claims, got %d", totalRuns, len(seen))
	}
	sort.Slice(claimLatencies, func(i, j int) bool { return claimLatencies[i] < claimLatencies[j] })
	p50 := claimLatencies[len(claimLatencies)*50/100]
	p95 := claimLatencies[len(claimLatencies)*95/100]
	p99 := claimLatencies[len(claimLatencies)*99/100]
	qps := float64(totalRuns) / claimElapsed.Seconds()
	t.Logf("BENCH_PG_SKIP_LOCKED: total_runs=%d workers=%d batch=%d seed=%s drain=%s throughput=%.1f runs/s claim_queries=%d p50=%s p95=%s p99=%s",
		totalRuns, workers, batchSize, seedElapsed.Round(time.Millisecond), claimElapsed.Round(time.Millisecond), qps, len(claimLatencies), p50, p95, p99)
}
