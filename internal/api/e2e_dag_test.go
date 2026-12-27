package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/runner"
	"github.com/MiraiNoShiori/takt/internal/scheduler"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/MiraiNoShiori/takt/web"
	"github.com/google/uuid"
)

type e2eControl struct {
	local  *runner.Runner
	remote *agent.Hub
}

func (c *e2eControl) Notify() {
	if c.local != nil {
		c.local.Notify()
	}
	if c.remote != nil {
		c.remote.Notify()
	}
}

func (c *e2eControl) CancelRun(runID uuid.UUID) bool {
	canceled := false
	if c.local != nil && c.local.CancelRun(runID) {
		canceled = true
	}
	if c.remote != nil && c.remote.CancelRun(runID) {
		canceled = true
	}
	return canceled
}

func doJSONRequest(t *testing.T, client *http.Client, method, url string, body any) (int, []byte, http.Header) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s %s body: %v", method, url, err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s body: %v", method, url, err)
	}
	return resp.StatusCode, respBytes, resp.Header
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func TestE2E_FullStackDAGRemoteAgentStaticGzipAndWALPersistence(t *testing.T) {
	var probeStatus atomic.Int32
	probeStatus.Store(http.StatusOK)

	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(probeStatus.Load()))
		_, _ = w.Write([]byte("probe-ok"))
	}))
	defer targetSrv.Close()

	walPath := filepath.Join(t.TempDir(), "e2e-takt.wal")
	walStore, err := repository.NewWALStore("local://" + walPath)
	if err != nil {
		t.Fatalf("open WALStore: %v", err)
	}
	t.Cleanup(func() { _ = walStore.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := telemetry.NewMetrics()
	broker := logbus.NewMemoryBroker(64, 64)
	disp := executor.NewDispatcher(true, true, 16*1024)

	ctrl := &e2eControl{}
	onPending := func() { ctrl.Notify() }

	localRunner := runner.New(walStore, disp, broker, runner.Options{
		WorkerID:           "e2e-local-runner",
		Concurrency:        1,
		PollInterval:       40 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: 1 * time.Second,
		ShutdownGrace:      2 * time.Second,
		Logger:             logger,
		Metrics:            metrics,
		OnPendingEnqueue:   onPending,
	})

	hub := agent.NewHub(walStore, broker, agent.HubOptions{
		ServerInstanceID:  "e2e-srv-1",
		AgentToken:        "e2e-agent-secret",
		PollInterval:      40 * time.Millisecond,
		LeaseDuration:     5 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		Logger:            logger,
		Metrics:           metrics,
		OnPendingEnqueue:  onPending,
	})
	ctrl.local = localRunner
	ctrl.remote = hub

	sched := scheduler.New(
		walStore,
		100*time.Millisecond,
		logger,
		ctrl.Notify,
		func(runID uuid.UUID) { ctrl.CancelRun(runID) },
	)

	svc := service.New(walStore, disp, broker, ctrl, service.Options{
		Metrics:        metrics,
		MetricsEnabled: true,
	})

	webFS, err := web.DistFS()
	if err != nil {
		t.Fatalf("web.DistFS: %v", err)
	}
	httpSrv := httptest.NewServer(NewRouter(svc, RouterOptions{
		WebFS:         webFS,
		StaticHandler: web.StaticHandler(),
		Metrics:       metrics,
		EnableMetrics: true,
	}))
	defer httpSrv.Close()

	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent transport: %v", err)
	}
	defer agentLis.Close()

	stackCtx, cancelStack := context.WithCancel(context.Background())
	defer cancelStack()

	errCh := make(chan error, 3)
	go func() { sched.Run(stackCtx) }()
	go func() { localRunner.Run(stackCtx) }()
	go func() { hub.Run(stackCtx) }()
	go func() {
		if err := hub.Serve(stackCtx, agentLis); err != nil && !errors.Is(err, net.ErrClosed) {
			errCh <- err
		}
	}()

	remoteClient := agent.NewClient(disp, agent.ClientOptions{
		ServerAddr:       agentLis.Addr().String(),
		AgentID:          "e2e-agent-1",
		Version:          "0.4.0-e2e",
		Token:            "e2e-agent-secret",
		Labels:           map[string]string{"pool": "e2e"},
		Concurrency:      2,
		Heartbeat:        100 * time.Millisecond,
		ReconnectBackoff: 50 * time.Millisecond,
		Logger:           logger,
	})
	go func() {
		_ = remoteClient.Run(stackCtx)
	}()

	httpClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DisableCompression: true,
		},
	}

	// 1. Verify StaticHandler gzip + Vary + ETag + 304 Not Modified, and 404 JSON on unknown /api/*.
	reqRoot, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/", nil)
	reqRoot.Header.Set("Accept-Encoding", "gzip")
	respRoot, err := httpClient.Do(reqRoot)
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	rawGzipBody, _ := io.ReadAll(respRoot.Body)
	_ = respRoot.Body.Close()

	if respRoot.StatusCode != http.StatusOK {
		t.Fatalf("GET / status=%d, want 200", respRoot.StatusCode)
	}
	if respRoot.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip, got %q", respRoot.Header.Get("Content-Encoding"))
	}
	if !strings.Contains(respRoot.Header.Get("Vary"), "Accept-Encoding") {
		t.Fatalf("expected Vary: Accept-Encoding, got %q", respRoot.Header.Get("Vary"))
	}
	etag := respRoot.Header.Get("ETag")
	if etag == "" {
		t.Fatalf("expected non-empty ETag on GET /")
	}
	gzReader, err := gzip.NewReader(bytes.NewReader(rawGzipBody))
	if err != nil {
		t.Fatalf("gzip decode GET /: %v", err)
	}
	plainHTML, _ := io.ReadAll(gzReader)
	_ = gzReader.Close()
	if !strings.Contains(string(plainHTML), `<div id="root"`) {
		t.Fatalf("unexpected SPA HTML content:\n%s", string(plainHTML))
	}

	req304, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/", nil)
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", etag)
	resp304, err := httpClient.Do(req304)
	if err != nil {
		t.Fatalf("GET / If-None-Match failed: %v", err)
	}
	_ = resp304.Body.Close()
	if resp304.StatusCode != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", resp304.StatusCode)
	}

	code404, body404, hdr404 := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/nonexistent", nil)
	if code404 != http.StatusNotFound || !strings.Contains(hdr404.Get("Content-Type"), "application/json") || strings.Contains(string(body404), "<html") {
		t.Fatalf("expected 404 JSON on /api/nonexistent, got status=%d ct=%q body=%s", code404, hdr404.Get("Content-Type"), string(body404))
	}

	// 2. Wait for remote agent registration via API.
	waitUntil(t, 5*time.Second, "e2e-agent-1 registration", func() bool {
		code, body, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/agents", nil)
		if code != http.StatusOK {
			return false
		}
		var out struct {
			Items []model.Agent `json:"items"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return false
		}
		for _, ag := range out.Items {
			if ag.ID == "e2e-agent-1" && ag.Status == model.AgentOnline {
				return true
			}
		}
		return false
	})

	// 3. Create upstream + downstream_ok (on_success) + downstream_fail (on_failure) + check validation.
	code, upBytes, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs", map[string]any{
		"name":            "e2e-upstream-probe",
		"kind":            "http_probe",
		"schedule":        "0 0 1 1 *",
		"timezone":        "UTC",
		"overlap_policy":  "queue",
		"timeout_seconds": 10,
		"max_retries":     0,
		"target_labels":   map[string]string{"pool": "e2e"},
		"spec": map[string]any{
			"url":             targetSrv.URL + "/health",
			"method":          "GET",
			"expected_status": 200,
		},
	})
	if code != http.StatusCreated {
		t.Fatalf("create upstream job failed: %d %s", code, string(upBytes))
	}
	var upstreamJob model.Job
	_ = json.Unmarshal(upBytes, &upstreamJob)

	codeBadDep, badDepBody, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs", map[string]any{
		"name":       "e2e-invalid-dep",
		"kind":       "http_probe",
		"schedule":   "@hourly",
		"depends_on": []string{uuid.New().String()},
		"spec":       map[string]any{"url": targetSrv.URL + "/ok", "expected_status": 200},
	})
	if codeBadDep != http.StatusBadRequest {
		t.Fatalf("expected 400 on unknown depends_on UUID, got %d: %s", codeBadDep, string(badDepBody))
	}

	code, okBytes, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs", map[string]any{
		"name":              "e2e-downstream-ok",
		"kind":              "http_probe",
		"schedule":          "0 0 1 1 *",
		"timezone":          "UTC",
		"overlap_policy":    "queue",
		"timeout_seconds":   10,
		"max_retries":       0,
		"target_labels":     map[string]string{"pool": "e2e"},
		"depends_on":        []string{upstreamJob.ID.String()},
		"trigger_condition": "on_success",
		"spec":              map[string]any{"url": targetSrv.URL + "/ok", "expected_status": 200},
	})
	if code != http.StatusCreated {
		t.Fatalf("create downstream_ok failed: %d %s", code, string(okBytes))
	}
	var downOK model.Job
	_ = json.Unmarshal(okBytes, &downOK)

	code, failBytes, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs", map[string]any{
		"name":              "e2e-downstream-fail",
		"kind":              "http_probe",
		"schedule":          "0 0 1 1 *",
		"timezone":          "UTC",
		"overlap_policy":    "queue",
		"timeout_seconds":   10,
		"max_retries":       0,
		"target_labels":     map[string]string{"pool": "e2e"},
		"depends_on":        []string{upstreamJob.ID.String()},
		"trigger_condition": "on_failure",
		"spec":              map[string]any{"url": targetSrv.URL + "/recover", "expected_status": 500},
	})
	if code != http.StatusCreated {
		t.Fatalf("create downstream_fail failed: %d %s", code, string(failBytes))
	}
	var downFail model.Job
	_ = json.Unmarshal(failBytes, &downFail)

	// Cycle detection A -> B -> A must return 400.
	codeCycle, cycleBody, _ := doJSONRequest(t, httpClient, http.MethodPut, httpSrv.URL+"/api/v1/jobs/"+upstreamJob.ID.String(), map[string]any{
		"name":          upstreamJob.Name,
		"kind":          upstreamJob.Kind,
		"schedule":      upstreamJob.Schedule,
		"timezone":      upstreamJob.Timezone,
		"target_labels": upstreamJob.TargetLabels,
		"depends_on":    []string{downOK.ID.String()},
		"spec":          upstreamJob.Spec,
	})
	if codeCycle != http.StatusBadRequest {
		t.Fatalf("expected 400 on cycle A->B->A, got %d: %s", codeCycle, string(cycleBody))
	}

	// Verify GET /api/v1/jobs/{id}/dag
	codeDAG, dagBytes, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/jobs/"+upstreamJob.ID.String()+"/dag", nil)
	if codeDAG != http.StatusOK {
		t.Fatalf("GET /dag failed: %d %s", codeDAG, string(dagBytes))
	}
	var dagResp service.JobDAG
	if err := json.Unmarshal(dagBytes, &dagResp); err != nil {
		t.Fatalf("decode DAG: %v", err)
	}
	if len(dagResp.Upstream) != 0 || len(dagResp.Downstream) != 2 {
		t.Fatalf("expected 0 upstream and 2 downstream, got up=%d down=%d", len(dagResp.Upstream), len(dagResp.Downstream))
	}

	// 4. Trigger upstream -> runs on e2e-agent-1 -> fires downstream_ok with trigger_type="dag" and parent_run_id.
	codeTrig, trigBytes, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs/"+upstreamJob.ID.String()+"/trigger", nil)
	if codeTrig != http.StatusAccepted {
		t.Fatalf("trigger upstream failed: %d %s", codeTrig, string(trigBytes))
	}
	var parentRun1 model.JobRun
	_ = json.Unmarshal(trigBytes, &parentRun1)

	waitUntil(t, 6*time.Second, "upstream run1 succeeded on remote agent", func() bool {
		c, b, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/runs/"+parentRun1.ID.String(), nil)
		if c != http.StatusOK {
			return false
		}
		var r model.JobRun
		_ = json.Unmarshal(b, &r)
		return r.Status == model.RunSucceeded && r.WorkerID == "agent:e2e-agent-1"
	})

	var okDagRun model.JobRun
	waitUntil(t, 6*time.Second, "downstream_ok triggered by DAG and succeeded", func() bool {
		c, b, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/jobs/"+downOK.ID.String()+"/runs", nil)
		if c != http.StatusOK {
			return false
		}
		var out struct {
			Items []model.JobRun `json:"items"`
		}
		_ = json.Unmarshal(b, &out)
		if len(out.Items) == 0 {
			return false
		}
		okDagRun = out.Items[0]
		return okDagRun.Status == model.RunSucceeded
	})
	if okDagRun.TriggerType != model.TriggerDAG {
		t.Fatalf("expected trigger_type=dag, got %q", okDagRun.TriggerType)
	}
	if okDagRun.ParentRunID == nil || *okDagRun.ParentRunID != parentRun1.ID {
		t.Fatalf("expected parent_run_id=%s, got %v", parentRun1.ID, okDagRun.ParentRunID)
	}
	if okDagRun.WorkerID != "agent:e2e-agent-1" {
		t.Fatalf("expected downstream_ok executed on agent:e2e-agent-1, got %q", okDagRun.WorkerID)
	}

	// Confirm downstream_fail did NOT fire on success.
	_, failRunsBytes, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/jobs/"+downFail.ID.String()+"/runs", nil)
	var failRunsBefore struct {
		Items []model.JobRun `json:"items"`
	}
	_ = json.Unmarshal(failRunsBytes, &failRunsBefore)
	if len(failRunsBefore.Items) != 0 {
		t.Fatalf("expected 0 runs for on_failure job when upstream succeeded, got %d", len(failRunsBefore.Items))
	}

	// 5. Flip targetSrv to 500 -> upstream fails -> downstream_fail fires; update downstream_ok keeping DAG links.
	probeStatus.Store(http.StatusInternalServerError)
	codeTrig2, trig2Bytes, _ := doJSONRequest(t, httpClient, http.MethodPost, httpSrv.URL+"/api/v1/jobs/"+upstreamJob.ID.String()+"/trigger", nil)
	if codeTrig2 != http.StatusAccepted {
		t.Fatalf("trigger upstream #2 failed: %d %s", codeTrig2, string(trig2Bytes))
	}
	var parentRun2 model.JobRun
	_ = json.Unmarshal(trig2Bytes, &parentRun2)

	var failDagRun model.JobRun
	waitUntil(t, 6*time.Second, "downstream_fail triggered after upstream failure", func() bool {
		c, b, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/jobs/"+downFail.ID.String()+"/runs", nil)
		if c != http.StatusOK {
			return false
		}
		var out struct {
			Items []model.JobRun `json:"items"`
		}
		_ = json.Unmarshal(b, &out)
		if len(out.Items) == 0 {
			return false
		}
		failDagRun = out.Items[0]
		return failDagRun.Status.IsTerminal()
	})
	if failDagRun.TriggerType != model.TriggerDAG || failDagRun.ParentRunID == nil || *failDagRun.ParentRunID != parentRun2.ID {
		t.Fatalf("unexpected downstream_fail run: %+v (want parent=%s)", failDagRun, parentRun2.ID)
	}

	// Toggle downOK enabled=false via PUT while preserving DAG fields, then verify filter API.
	disabled := false
	codePut, putBytes, _ := doJSONRequest(t, httpClient, http.MethodPut, httpSrv.URL+"/api/v1/jobs/"+downOK.ID.String(), map[string]any{
		"name":              downOK.Name,
		"kind":              downOK.Kind,
		"schedule":          downOK.Schedule,
		"timezone":          downOK.Timezone,
		"overlap_policy":    downOK.OverlapPolicy,
		"timeout_seconds":   downOK.TimeoutSeconds,
		"max_retries":       downOK.MaxRetries,
		"enabled":           disabled,
		"target_labels":     downOK.TargetLabels,
		"depends_on":        []string{upstreamJob.ID.String()},
		"trigger_condition": downOK.TriggerCondition,
		"spec":              downOK.Spec,
	})
	if codePut != http.StatusOK {
		t.Fatalf("PUT toggle downstream_ok failed: %d %s", codePut, string(putBytes))
	}

	codeList, listBytes, _ := doJSONRequest(t, httpClient, http.MethodGet, httpSrv.URL+"/api/v1/jobs?q=downstream-ok&kind=http_probe&enabled=false", nil)
	if codeList != http.StatusOK {
		t.Fatalf("filtered GET /jobs failed: %d", codeList)
	}
	var filtered struct {
		Items []model.Job `json:"items"`
	}
	_ = json.Unmarshal(listBytes, &filtered)
	if len(filtered.Items) != 1 || filtered.Items[0].ID != downOK.ID || len(filtered.Items[0].DependsOn) != 1 {
		t.Fatalf("unexpected filtered jobs after toggle: %+v", filtered.Items)
	}

	// 6. Stop stack, Compact & Close WALStore, reopen from same WAL path and verify persistence.
	cancelStack()
	_ = agentLis.Close()
	httpSrv.Close()

	if err := walStore.Compact(); err != nil {
		t.Fatalf("WALStore.Compact on Windows failed: %v", err)
	}
	if err := walStore.Close(); err != nil {
		t.Fatalf("WALStore.Close failed: %v", err)
	}

	reopened, err := repository.NewWALStore("local://" + walPath)
	if err != nil {
		t.Fatalf("reopen WALStore failed: %v", err)
	}
	defer reopened.Close()

	ctx := context.Background()
	reloadedJobs, err := reopened.ListJobs(ctx)
	if err != nil || len(reloadedJobs) != 3 {
		t.Fatalf("expected 3 persisted jobs after WAL reopen, got len=%d err=%v", len(reloadedJobs), err)
	}
	reloadedDownOK, err := reopened.GetJob(ctx, downOK.ID)
	if err != nil || reloadedDownOK.Enabled || len(reloadedDownOK.DependsOn) != 1 || reloadedDownOK.DependsOn[0] != upstreamJob.ID {
		t.Fatalf("persisted downstream_ok mismatch: job=%+v err=%v", reloadedDownOK, err)
	}
	reloadedRuns, err := reopened.ListJobRuns(ctx, downOK.ID, 10)
	if err != nil || len(reloadedRuns) != 1 || reloadedRuns[0].ParentRunID == nil || *reloadedRuns[0].ParentRunID != parentRun1.ID {
		t.Fatalf("persisted DAG run mismatch: runs=%+v err=%v", reloadedRuns, err)
	}

	select {
	case serveErr := <-errCh:
		t.Fatalf("unexpected transport serve error: %v", serveErr)
	default:
	}
}
