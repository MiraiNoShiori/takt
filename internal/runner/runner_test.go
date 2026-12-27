package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/google/uuid"
)

type fakeRunnerStore struct {
	mu        sync.Mutex
	jobs      map[uuid.UUID]model.Job
	pending   []model.JobRun
	created   []model.JobRun
	completed map[uuid.UUID]model.RunStatus
	history   []model.JobRun
	logs      []model.RunLog
	secrets   map[string]model.Secret
	channels  map[uuid.UUID]model.AlertChannel
	events    []model.AlertEvent
}

func (f *fakeRunnerStore) ClaimPendingRuns(_ context.Context, workerID string, now time.Time, lease time.Duration, limit int) ([]model.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pending) == 0 || limit <= 0 {
		return nil, nil
	}
	var claimed []model.JobRun
	var remaining []model.JobRun
	until := now.Add(lease)
	for _, r := range f.pending {
		if len(claimed) < limit && !r.ScheduledAt.After(now) {
			r.Status = model.RunRunning
			r.WorkerID = workerID
			r.LeaseUntil = &until
			claimed = append(claimed, r)
			continue
		}
		remaining = append(remaining, r)
	}
	f.pending = remaining
	return claimed, nil
}

func (f *fakeRunnerStore) GetJob(_ context.Context, id uuid.UUID) (model.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.jobs[id], nil
}

func (f *fakeRunnerStore) RenewLease(_ context.Context, _ uuid.UUID, _ string, _ time.Time) (bool, error) {
	return true, nil
}

func (f *fakeRunnerStore) CompleteRun(_ context.Context, runID uuid.UUID, status model.RunStatus, _ *int, errMsg string, finishedAt time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completed[runID] = status
	for i := range f.history {
		if f.history[i].ID == runID {
			f.history[i].Status = status
			f.history[i].ErrorMessage = errMsg
			f.history[i].FinishedAt = &finishedAt
		}
	}
	return nil
}

func (f *fakeRunnerStore) GetSecretsByNames(_ context.Context, names []string) ([]model.Secret, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []model.Secret
	for _, n := range names {
		if sec, ok := f.secrets[n]; ok {
			out = append(out, sec)
		}
	}
	return out, nil
}

func (f *fakeRunnerStore) GetPreviousTerminalRun(_ context.Context, jobID, excludeRunID uuid.UUID) (model.JobRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.history) - 1; i >= 0; i-- {
		r := f.history[i]
		if r.JobID == jobID && r.ID != excludeRunID && r.Status.IsTerminal() {
			return r, nil
		}
	}
	return model.JobRun{}, repository.ErrNotFound
}

func (f *fakeRunnerStore) GetAlertChannelsByIDs(_ context.Context, ids []uuid.UUID) ([]model.AlertChannel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []model.AlertChannel
	for _, id := range ids {
		if ch, ok := f.channels[id]; ok {
			out = append(out, ch)
		}
	}
	return out, nil
}

func (f *fakeRunnerStore) CreateAlertEvent(_ context.Context, ev model.AlertEvent) (model.AlertEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, ev)
	return ev, nil
}

func (f *fakeRunnerStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending = append(f.pending, run)
	f.created = append(f.created, run)
	return run, true, nil
}

func (f *fakeRunnerStore) AppendRunLog(_ context.Context, entry model.RunLog) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logs = append(f.logs, entry)
	return nil
}

func (f *fakeRunnerStore) ListDownstreamJobs(_ context.Context, upstreamJobID uuid.UUID) ([]model.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []model.Job
	for _, j := range f.jobs {
		for _, dep := range j.DependsOn {
			if dep == upstreamJobID {
				out = append(out, j)
				break
			}
		}
	}
	return out, nil
}

func TestRunner_BoundedConcurrencyAndGracefulDrain(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(120 * time.Millisecond)
		inFlight.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	specBytes, _ := json.Marshal(model.HTTPProbeSpec{URL: srv.URL})
	jobID := uuid.New()
	store := &fakeRunnerStore{
		jobs: map[uuid.UUID]model.Job{
			jobID: {
				ID:             jobID,
				Name:           "probe",
				Kind:           model.JobKindHTTPProbe,
				TimeoutSeconds: 5,
				Spec:           specBytes,
			},
		},
		completed: make(map[uuid.UUID]model.RunStatus),
	}

	const totalRuns = 6
	const maxWorkers = 2
	for i := 0; i < totalRuns; i++ {
		store.pending = append(store.pending, model.JobRun{
			ID:          uuid.New(),
			JobID:       jobID,
			TriggerType: model.TriggerManual,
			ScheduledAt: time.Now().UTC(),
			Status:      model.RunPending,
			Attempt:     1,
		})
	}

	broker := logbus.NewMemoryBroker(32, 32)
	disp := executor.NewDispatcher(false, true, 4096)
	r := New(store, disp, broker, Options{
		WorkerID:           "test-worker",
		Concurrency:        maxWorkers,
		PollInterval:       20 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: time.Second,
		ShutdownGrace:      2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		n := len(store.completed)
		store.mu.Unlock()
		if n == totalRuns {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop cleanly")
	}

	if gotMax := maxInFlight.Load(); gotMax > maxWorkers {
		t.Fatalf("bounded worker pool violated: maxInFlight=%d > concurrency=%d", gotMax, maxWorkers)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.completed) != totalRuns {
		t.Fatalf("expected %d completed runs, got %d", totalRuns, len(store.completed))
	}
	for id, st := range store.completed {
		if st != model.RunSucceeded {
			t.Errorf("run %s finished with status %s, want succeeded", id, st)
		}
	}
}

func TestRunner_SecretRedactionAndAlertRecovery(t *testing.T) {
	var returnOK atomic.Bool
	var gotAuth atomic.Value
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("X-Api-Key"))
		if returnOK.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer target.Close()

	var hookHits atomic.Int32
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	box, err := security.NewCryptoBox("runner-test-secret-key")
	if err != nil {
		t.Fatalf("NewCryptoBox: %v", err)
	}
	const secretVal = "sk_live_secret_42424242"
	encSecret, _ := box.Encrypt(secretVal)
	cfgJSON, _ := json.Marshal(model.AlertChannelConfig{URL: hookSrv.URL + "/hook"})
	encChCfg, _ := box.Encrypt(string(cfgJSON))

	jobID := uuid.New()
	chID := uuid.New()
	specBytes, _ := json.Marshal(model.HTTPProbeSpec{
		URL: target.URL + "/ping?k=${{secrets.SERVICE_KEY}}",
		Headers: map[string]string{
			"X-Api-Key": "${{secrets.SERVICE_KEY}}",
		},
		ExpectedStatus: 200,
	})

	store := &fakeRunnerStore{
		jobs: map[uuid.UUID]model.Job{
			jobID: {
				ID:              jobID,
				Name:            "guarded-probe",
				Kind:            model.JobKindHTTPProbe,
				TimeoutSeconds:  5,
				Spec:            specBytes,
				AlertChannelIDs: []uuid.UUID{chID},
				AlertOnRecovery: true,
			},
		},
		completed: make(map[uuid.UUID]model.RunStatus),
		secrets: map[string]model.Secret{
			"SERVICE_KEY": {ID: uuid.New(), Name: "SERVICE_KEY", Ciphertext: encSecret},
		},
		channels: map[uuid.UUID]model.AlertChannel{
			chID: {ID: chID, Name: "ops", Kind: model.AlertChannelWebhook, ConfigCiphertext: encChCfg, Enabled: true},
		},
	}

	broker := logbus.NewMemoryBroker(32, 32)
	disp := executor.NewDispatcher(false, true, 4096)
	notifier := notify.NewDispatcher(true, time.Minute, 1)
	r := New(store, disp, broker, Options{
		WorkerID:           "sec-worker",
		Concurrency:        1,
		PollInterval:       20 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: time.Second,
		ShutdownGrace:      2 * time.Second,
		CryptoBox:          box,
		Notifier:           notifier,
	})

	enqueueAndWait := func() uuid.UUID {
		run := model.JobRun{
			ID:          uuid.New(),
			JobID:       jobID,
			TriggerType: model.TriggerManual,
			ScheduledAt: time.Now().UTC(),
			Status:      model.RunPending,
			Attempt:     1,
		}
		store.mu.Lock()
		store.pending = append(store.pending, run)
		store.history = append(store.history, run)
		store.mu.Unlock()
		r.Notify()

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			store.mu.Lock()
			_, done := store.completed[run.ID]
			store.mu.Unlock()
			if done {
				return run.ID
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for run %s", run.ID)
		return run.ID
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()

	enqueueAndWait() // fail 1 -> alert sent
	enqueueAndWait() // fail 2 -> suppressed
	returnOK.Store(true)
	enqueueAndWait() // ok -> recovery alert sent

	cancel()
	<-done

	if auth, _ := gotAuth.Load().(string); auth != secretVal {
		t.Fatalf("expected injected header %q, got %q", secretVal, auth)
	}
	if hookHits.Load() != 2 {
		t.Fatalf("expected 2 webhook deliveries (1 failed + 1 recovered), got %d", hookHits.Load())
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	redactedSeen := false
	for _, l := range store.logs {
		if strings.Contains(l.Content, secretVal) {
			t.Fatalf("secret leaked in runner logs: %q", l.Content)
		}
		if strings.Contains(l.Content, security.RedactedPlaceholder) {
			redactedSeen = true
		}
	}
	if !redactedSeen {
		t.Fatalf("expected redacted placeholder in runner logs")
	}
	if len(store.events) != 3 || store.events[1].Status != model.AlertStatusSuppressed || store.events[2].EventType != model.AlertEventRecovered {
		t.Fatalf("unexpected alert events sequence: %+v", store.events)
	}
}

func TestRunner_DAGDownstreamAndNoTriggerOnRetry(t *testing.T) {
	var failParent atomic.Bool
	failParent.Store(true)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/parent" && failParent.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	parentID := uuid.New()
	childSuccID := uuid.New()
	childFailID := uuid.New()
	childAlwaysID := uuid.New()

	parentSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/parent", ExpectedStatus: 200})
	childSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/child", ExpectedStatus: 200})

	store := &fakeRunnerStore{
		jobs: map[uuid.UUID]model.Job{
			parentID: {
				ID:             parentID,
				Name:           "parent",
				Kind:           model.JobKindHTTPProbe,
				TimeoutSeconds: 5,
				MaxRetries:     1,
				Spec:           parentSpec,
				Enabled:        true,
			},
			childSuccID: {
				ID:               childSuccID,
				Name:             "child-success",
				Kind:             model.JobKindHTTPProbe,
				TimeoutSeconds:   5,
				Spec:             childSpec,
				Enabled:          true,
				DependsOn:        []uuid.UUID{parentID},
				TriggerCondition: model.TriggerConditionOnSuccess,
			},
			childFailID: {
				ID:               childFailID,
				Name:             "child-failure",
				Kind:             model.JobKindHTTPProbe,
				TimeoutSeconds:   5,
				Spec:             childSpec,
				Enabled:          true,
				DependsOn:        []uuid.UUID{parentID},
				TriggerCondition: model.TriggerConditionOnFailure,
			},
			childAlwaysID: {
				ID:               childAlwaysID,
				Name:             "child-always",
				Kind:             model.JobKindHTTPProbe,
				TimeoutSeconds:   5,
				Spec:             childSpec,
				Enabled:          true,
				DependsOn:        []uuid.UUID{parentID},
				TriggerCondition: model.TriggerConditionAlways,
			},
		},
		completed: make(map[uuid.UUID]model.RunStatus),
	}

	var onPendingCalls atomic.Int32
	broker := logbus.NewMemoryBroker(32, 32)
	disp := executor.NewDispatcher(false, true, 4096)
	r := New(store, disp, broker, Options{
		WorkerID:           "dag-worker",
		Concurrency:        2,
		PollInterval:       20 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: time.Second,
		ShutdownGrace:      2 * time.Second,
		OnPendingEnqueue: func() {
			onPendingCalls.Add(1)
		},
	})

	run1 := model.JobRun{
		ID:          uuid.New(),
		JobID:       parentID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunPending,
		Attempt:     1,
	}
	store.pending = append(store.pending, run1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()

	// Wait for attempt 1 to complete (failed -> schedules retry attempt 2; must NOT trigger downstream yet!).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		_, done1 := store.completed[run1.ID]
		pendingLen := len(store.pending)
		store.mu.Unlock()
		if done1 && pendingLen == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	store.mu.Lock()
	if len(store.pending) != 1 || store.pending[0].JobID != parentID || store.pending[0].Attempt != 2 {
		store.mu.Unlock()
		t.Fatalf("expected only retry attempt 2 pending after attempt 1 failure, got %+v", store.pending)
	}
	// Execute attempt 2 immediately and let it fail so retries are exhausted.
	run2ID := store.pending[0].ID
	store.pending[0].ScheduledAt = time.Now().UTC().Add(-time.Millisecond)
	store.mu.Unlock()
	r.Notify()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		_, done2 := store.completed[run2ID]
		createdLen := len(store.created)
		store.mu.Unlock()
		if done2 && createdLen >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	store.mu.Lock()
	defer store.mu.Unlock()
	if onPendingCalls.Load() < 1 {
		t.Fatalf("expected OnPendingEnqueue callback to fire on DAG trigger")
	}
	triggered := make(map[uuid.UUID]model.JobRun)
	for _, p := range store.created {
		if p.JobID != parentID {
			triggered[p.JobID] = p
		}
	}
	if _, ok := triggered[childSuccID]; ok {
		t.Fatalf("on_success child must not trigger on parent failure")
	}
	for _, expectedID := range []uuid.UUID{childFailID, childAlwaysID} {
		cr, ok := triggered[expectedID]
		if !ok {
			t.Fatalf("expected downstream job %s to be enqueued", expectedID)
		}
		if cr.TriggerType != model.TriggerDAG || cr.ParentRunID == nil || *cr.ParentRunID != run2ID {
			t.Fatalf("unexpected DAG child metadata: %+v (want parent_run_id=%s)", cr, run2ID)
		}
	}
}
