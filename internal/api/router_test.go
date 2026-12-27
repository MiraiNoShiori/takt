package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type memServiceStore struct {
	mu       sync.Mutex
	jobs     map[uuid.UUID]model.Job
	runs     map[uuid.UUID]model.JobRun
	logs     map[uuid.UUID][]model.RunLog
	secrets  map[uuid.UUID]model.Secret
	channels map[uuid.UUID]model.AlertChannel
	events   []model.AlertEvent
}

func newMemServiceStore() *memServiceStore {
	return &memServiceStore{
		jobs:     make(map[uuid.UUID]model.Job),
		runs:     make(map[uuid.UUID]model.JobRun),
		logs:     make(map[uuid.UUID][]model.RunLog),
		secrets:  make(map[uuid.UUID]model.Secret),
		channels: make(map[uuid.UUID]model.AlertChannel),
	}
}

func (m *memServiceStore) Ping(_ context.Context) error { return nil }

func (m *memServiceStore) CreateJob(_ context.Context, job model.Job) (model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	job.CreatedAt = now
	job.UpdatedAt = now
	m.jobs[job.ID] = job
	return job, nil
}

func (m *memServiceStore) UpdateJob(_ context.Context, job model.Job) (model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev, ok := m.jobs[job.ID]
	if !ok {
		return model.Job{}, repository.ErrNotFound
	}
	job.CreatedAt = prev.CreatedAt
	job.UpdatedAt = time.Now().UTC()
	m.jobs[job.ID] = job
	return job, nil
}

func (m *memServiceStore) GetJob(_ context.Context, id uuid.UUID) (model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return model.Job{}, repository.ErrNotFound
	}
	return job, nil
}

func (m *memServiceStore) ListJobs(_ context.Context) ([]model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		out = append(out, j)
	}
	return out, nil
}

func (m *memServiceStore) DeleteJob(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.jobs[id]; !ok {
		return repository.ErrNotFound
	}
	delete(m.jobs, id)
	return nil
}

func (m *memServiceStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run.CreatedAt = time.Now().UTC()
	m.runs[run.ID] = run
	return run, true, nil
}

func (m *memServiceStore) GetRun(_ context.Context, runID uuid.UUID) (model.JobRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return model.JobRun{}, repository.ErrNotFound
	}
	return run, nil
}

func (m *memServiceStore) ListJobRuns(_ context.Context, jobID uuid.UUID, _ int) ([]model.JobRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.JobRun
	for _, r := range m.runs {
		if r.JobID == jobID {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memServiceStore) ListRecentRuns(_ context.Context, _ int) ([]model.JobRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.JobRun, 0, len(m.runs))
	for _, r := range m.runs {
		out = append(out, r)
	}
	return out, nil
}

func (m *memServiceStore) CancelActiveRuns(_ context.Context, _ uuid.UUID, _ string) ([]uuid.UUID, error) {
	return nil, nil
}

func (m *memServiceStore) ListRunLogs(_ context.Context, runID uuid.UUID, afterSeq int64, _ int) ([]model.RunLog, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.RunLog
	for _, l := range m.logs[runID] {
		if l.Seq > afterSeq {
			out = append(out, l)
		}
	}
	return out, nil
}

func (m *memServiceStore) UpsertSecret(_ context.Context, sec model.Secret) (model.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	for id, existing := range m.secrets {
		if existing.Name == sec.Name {
			sec.ID = id
			sec.CreatedAt = existing.CreatedAt
			sec.UpdatedAt = now
			m.secrets[id] = sec
			return sec, nil
		}
	}
	sec.CreatedAt = now
	sec.UpdatedAt = now
	m.secrets[sec.ID] = sec
	return sec, nil
}

func (m *memServiceStore) ListSecrets(_ context.Context) ([]model.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Secret, 0, len(m.secrets))
	for _, s := range m.secrets {
		s.Ciphertext = ""
		out = append(out, s)
	}
	return out, nil
}

func (m *memServiceStore) DeleteSecret(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.secrets[id]; !ok {
		return repository.ErrNotFound
	}
	delete(m.secrets, id)
	return nil
}

func (m *memServiceStore) CreateAlertChannel(_ context.Context, ch model.AlertChannel) (model.AlertChannel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	ch.CreatedAt = now
	ch.UpdatedAt = now
	m.channels[ch.ID] = ch
	return ch, nil
}

func (m *memServiceStore) GetAlertChannel(_ context.Context, id uuid.UUID) (model.AlertChannel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ch, ok := m.channels[id]
	if !ok {
		return model.AlertChannel{}, repository.ErrNotFound
	}
	return ch, nil
}

func (m *memServiceStore) ListAlertChannels(_ context.Context) ([]model.AlertChannel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.AlertChannel, 0, len(m.channels))
	for _, ch := range m.channels {
		out = append(out, ch)
	}
	return out, nil
}

func (m *memServiceStore) DeleteAlertChannel(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.channels[id]; !ok {
		return repository.ErrNotFound
	}
	delete(m.channels, id)
	return nil
}

func (m *memServiceStore) CreateAlertEvent(_ context.Context, ev model.AlertEvent) (model.AlertEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ev.CreatedAt = time.Now().UTC()
	m.events = append([]model.AlertEvent{ev}, m.events...)
	return ev, nil
}

func (m *memServiceStore) ListAlertEvents(_ context.Context, _ int) ([]model.AlertEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]model.AlertEvent(nil), m.events...), nil
}

func (m *memServiceStore) ListDownstreamJobs(_ context.Context, upstreamJobID uuid.UUID) ([]model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.Job
	for _, j := range m.jobs {
		for _, dep := range j.DependsOn {
			if dep == upstreamJobID {
				out = append(out, j)
				break
			}
		}
	}
	return out, nil
}

func TestAPI_SecurityDefaultsAndSSEStream(t *testing.T) {
	store := newMemServiceStore()
	broker := logbus.NewMemoryBroker(16, 16)
	disp := executor.NewDispatcher(false, false, 4096)
	svc := service.New(store, disp, broker, nil)
	handler := NewRouter(svc)

	// 1. Shell job rejected when TAKT_ENABLE_SHELL=false.
	shellReq := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"blocked-shell",
		"kind":"shell",
		"schedule":"*/5 * * * *",
		"spec":{"command":"echo nope"}
	}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, shellReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disabled shell job, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. SSRF http_probe rejected by default.
	ssrfReq := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"ssrf-probe",
		"kind":"http_probe",
		"schedule":"*/5 * * * *",
		"spec":{"url":"http://169.254.169.254/latest/meta-data/"}
	}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, ssrfReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for SSRF target, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Valid public http_probe succeeds.
	okReq := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"public-probe",
		"kind":"http_probe",
		"schedule":"*/5 * * * *",
		"spec":{"url":"https://example.com/health","expected_status":200}
	}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, okReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 for valid http_probe job, got %d: %s", rec.Code, rec.Body.String())
	}
	var created model.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created job: %v", err)
	}

	// 4. SSE log streaming delivers live entries and closes cleanly.
	runID := uuid.New()
	store.runs[runID] = model.JobRun{
		ID:          runID,
		JobID:       created.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunRunning,
		Attempt:     1,
	}

	go func() {
		time.Sleep(40 * time.Millisecond)
		broker.Publish(model.RunLog{RunID: runID, Seq: 1, Stream: model.LogStdout, Content: "hello-sse", CreatedAt: time.Now().UTC()})
		broker.CloseRun(runID)
	}()

	sseReq := httptest.NewRequest(http.MethodGet, "/api/v1/runs/"+runID.String()+"/logs/stream", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, sseReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from SSE stream, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "hello-sse") || !strings.Contains(body, "event: done") {
		t.Fatalf("unexpected SSE output:\n%s", body)
	}
}

func TestAPI_M2AuthSecretsAlertsAndCronPreview(t *testing.T) {
	hookHit := false
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hookHit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	store := newMemServiceStore()
	broker := logbus.NewMemoryBroker(16, 16)
	disp := executor.NewDispatcher(false, true, 4096)
	box, _ := security.NewCryptoBox("unit-test-master-key")
	notifier := notify.NewDispatcher(true, time.Minute, 3)
	auth := security.NewAuthenticator("api-key-999", "admin-pass-999", "unit-test-master-key", time.Hour)

	svc := service.New(store, disp, broker, nil, service.Options{
		CryptoBox: box,
		Notifier:  notifier,
	})
	handler := NewRouter(svc, RouterOptions{Auth: auth})

	// Unauthenticated API request must be rejected.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got %d", rec.Code)
	}

	// Login with admin password and receive session cookie.
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewBufferString(`{"credential":"admin-pass-999"}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, loginReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 login, got %d: %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatalf("expected session cookie on login")
	}

	// Cron preview works with session cookie.
	previewReq := httptest.NewRequest(http.MethodPost, "/api/v1/cron/preview", bytes.NewBufferString(`{"schedule":"*/15 * * * *","timezone":"UTC","count":5}`))
	previewReq.AddCookie(cookies[0])
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, previewReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 cron preview, got %d: %s", rec.Code, rec.Body.String())
	}
	var preview service.CronPreviewResult
	if err := json.Unmarshal(rec.Body.Bytes(), &preview); err != nil || len(preview.NextTimes) != 5 {
		t.Fatalf("unexpected cron preview: err=%v res=%+v", err, preview)
	}

	// Secret upsert never returns plaintext or ciphertext.
	secReq := httptest.NewRequest(http.MethodPost, "/api/v1/secrets", bytes.NewBufferString(`{"name":"WEBHOOK_API_KEY","value":"super-secret-value-xyz","description":"test"}`))
	secReq.Header.Set("Authorization", "Bearer api-key-999")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, secReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 secret upsert, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "super-secret-value-xyz") || strings.Contains(rec.Body.String(), "v1:") {
		t.Fatalf("secret response leaked value or ciphertext: %s", rec.Body.String())
	}

	// Alert channel creation + test delivery.
	chBody, _ := json.Marshal(map[string]any{
		"name": "ops-hook",
		"kind": "webhook",
		"config": map[string]any{
			"url":    hookSrv.URL + "/notify",
			"secret": "signing-key",
		},
	})
	chReq := httptest.NewRequest(http.MethodPost, "/api/v1/alert-channels", bytes.NewReader(chBody))
	chReq.Header.Set("Authorization", "Bearer api-key-999")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, chReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 create alert channel, got %d: %s", rec.Code, rec.Body.String())
	}
	var ch model.AlertChannel
	_ = json.Unmarshal(rec.Body.Bytes(), &ch)

	testReq := httptest.NewRequest(http.MethodPost, "/api/v1/alert-channels/"+ch.ID.String()+"/test", nil)
	testReq.Header.Set("Authorization", "Bearer api-key-999")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, testReq)
	if rec.Code != http.StatusOK || !hookHit {
		t.Fatalf("expected 200 test alert delivery (hookHit=%v), got %d: %s", hookHit, rec.Code, rec.Body.String())
	}
}

func TestAPI_M3MetricsPprofAndAgents(t *testing.T) {
	store := newMemServiceStore()
	broker := logbus.NewMemoryBroker(16, 16)
	disp := executor.NewDispatcher(false, true, 4096)
	metrics := telemetry.NewMetrics()
	auth := security.NewAuthenticator("ops-token", "", "master-key", time.Hour)
	svc := service.New(store, disp, broker, nil, service.Options{
		Metrics:        metrics,
		GRPCAddr:       ":9090",
		MetricsEnabled: true,
		PprofEnabled:   true,
	})

	// 1. Verify pprof is disabled by default.
	defaultHandler := NewRouter(svc, RouterOptions{Auth: auth, Metrics: metrics, EnableMetrics: true, EnablePprof: false})
	rec := httptest.NewRecorder()
	defaultHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when pprof disabled, got %d", rec.Code)
	}

	// 2. When enabled, pprof must be gated by auth middleware.
	handler := NewRouter(svc, RouterOptions{Auth: auth, Metrics: metrics, EnableMetrics: true, EnablePprof: true})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated pprof, got %d", rec.Code)
	}
	pprofReq := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	pprofReq.Header.Set("Authorization", "Bearer ops-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, pprofReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for authenticated pprof, got %d", rec.Code)
	}

	// 3. /api/v1/agents, /api/v1/metrics/summary, and /metrics all respond with traceparent.
	agReq := httptest.NewRequest(http.MethodGet, "/api/v1/agents", nil)
	agReq.Header.Set("Authorization", "Bearer ops-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, agReq)
	if rec.Code != http.StatusOK || rec.Header().Get("traceparent") == "" {
		t.Fatalf("expected 200 and traceparent on /api/v1/agents, got code=%d tp=%q", rec.Code, rec.Header().Get("traceparent"))
	}

	sumReq := httptest.NewRequest(http.MethodGet, "/api/v1/metrics/summary", nil)
	sumReq.Header.Set("Authorization", "Bearer ops-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, sumReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/metrics/summary, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "takt_http_requests_total") {
		t.Fatalf("expected Prometheus metrics payload, got %d:\n%s", rec.Code, rec.Body.String())
	}
}

func TestAPI_DAGValidationFilteringAndStaticFallbackGuards(t *testing.T) {
	store := newMemServiceStore()
	broker := logbus.NewMemoryBroker(16, 16)
	disp := executor.NewDispatcher(true, true, 4096)
	svc := service.New(store, disp, broker, nil)

	staticSentinel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("SPA_INDEX"))
	})
	handler := NewRouter(svc, RouterOptions{
		StaticHandler: staticSentinel,
		EnablePprof:   false,
	})

	// 1. Create upstream job A.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"alpha-probe",
		"kind":"http_probe",
		"schedule":"*/5 * * * *",
		"spec":{"url":"https://example.com"}
	}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create alpha failed: %d %s", rec.Code, rec.Body.String())
	}
	var jobA model.Job
	_ = json.Unmarshal(rec.Body.Bytes(), &jobA)

	// 2. Reject missing depends_on UUID with 400.
	missingID := uuid.New()
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"bad-dep",
		"kind":"http_probe",
		"schedule":"@hourly",
		"depends_on":["`+missingID.String()+`"],
		"spec":{"url":"https://example.com"}
	}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-existent depends_on, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Create downstream job B depending on A.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewBufferString(`{
		"name":"beta-shell",
		"kind":"shell",
		"schedule":"@hourly",
		"enabled":false,
		"depends_on":["`+jobA.ID.String()+`"],
		"trigger_condition":"on_success",
		"spec":{"command":"echo done"}
	}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create beta failed: %d %s", rec.Code, rec.Body.String())
	}
	var jobB model.Job
	_ = json.Unmarshal(rec.Body.Bytes(), &jobB)

	// 4. Reject self-dependency and cycle A -> B -> A with 400.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/v1/jobs/"+jobA.ID.String(), bytes.NewBufferString(`{
		"name":"alpha-probe",
		"kind":"http_probe",
		"schedule":"*/5 * * * *",
		"depends_on":["`+jobA.ID.String()+`"],
		"spec":{"url":"https://example.com"}
	}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for self-dependency, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/v1/jobs/"+jobA.ID.String(), bytes.NewBufferString(`{
		"name":"alpha-probe",
		"kind":"http_probe",
		"schedule":"*/5 * * * *",
		"depends_on":["`+jobB.ID.String()+`"],
		"spec":{"url":"https://example.com"}
	}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for cycle A->B->A, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. GET /api/v1/jobs/{id}/dag returns upstream & downstream.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobA.ID.String()+"/dag", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /dag failed: %d %s", rec.Code, rec.Body.String())
	}
	var dag service.JobDAG
	if err := json.Unmarshal(rec.Body.Bytes(), &dag); err != nil {
		t.Fatalf("decode dag: %v", err)
	}
	if len(dag.Upstream) != 0 || len(dag.Downstream) != 1 || dag.Downstream[0].ID != jobB.ID {
		t.Fatalf("unexpected DAG response for jobA: %+v", dag)
	}

	// 6. Query filters on GET /api/v1/jobs.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/jobs?q=beta&kind=shell&enabled=false", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET filtered jobs failed: %d", rec.Code)
	}
	var listResp struct {
		Items []model.Job `json:"items"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
	if len(listResp.Items) != 1 || listResp.Items[0].ID != jobB.ID {
		t.Fatalf("expected only jobB from filtered list, got %+v", listResp.Items)
	}

	// 7. Unmatched /api/* and disabled /debug/pprof/* MUST return 404 JSON, never StaticHandler SPA.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/unknown-route", nil))
	if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "SPA_INDEX") {
		t.Fatalf("expected 404 JSON for unmatched /api/*, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "SPA_INDEX") {
		t.Fatalf("expected 404 JSON for disabled /debug/pprof/, got %d: %s", rec.Code, rec.Body.String())
	}

	// 8. Non-API path delegates to StaticHandler.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "SPA_INDEX" {
		t.Fatalf("expected StaticHandler for /jobs, got %d: %s", rec.Code, rec.Body.String())
	}
}
