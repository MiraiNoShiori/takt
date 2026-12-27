package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

func TestChallenger_RetriesSucceedOnAttempt2TriggersOnSuccessNotOnFailure(t *testing.T) {
	var attempts atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/parent" {
			n := attempts.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	parentID := uuid.New()
	childSuccID := uuid.New()
	childFailID := uuid.New()

	parentSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/parent", ExpectedStatus: 200})
	childSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/child", ExpectedStatus: 200})

	store := &fakeRunnerStore{
		jobs: map[uuid.UUID]model.Job{
			parentID: {
				ID:             parentID,
				Name:           "flaky-parent",
				Kind:           model.JobKindHTTPProbe,
				TimeoutSeconds: 5,
				MaxRetries:     1,
				Spec:           parentSpec,
				Enabled:        true,
			},
			childSuccID: {
				ID:               childSuccID,
				Name:             "child-on-success",
				Kind:             model.JobKindHTTPProbe,
				TimeoutSeconds:   5,
				Spec:             childSpec,
				Enabled:          true,
				DependsOn:        []uuid.UUID{parentID},
				TriggerCondition: model.TriggerConditionOnSuccess,
			},
			childFailID: {
				ID:               childFailID,
				Name:             "child-on-failure",
				Kind:             model.JobKindHTTPProbe,
				TimeoutSeconds:   5,
				Spec:             childSpec,
				Enabled:          true,
				DependsOn:        []uuid.UUID{parentID},
				TriggerCondition: model.TriggerConditionOnFailure,
			},
		},
		completed: make(map[uuid.UUID]model.RunStatus),
	}

	broker := logbus.NewMemoryBroker(32, 32)
	disp := executor.NewDispatcher(false, true, 4096)
	r := New(store, disp, broker, Options{
		WorkerID:           "retry-worker",
		Concurrency:        2,
		PollInterval:       20 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: time.Second,
		ShutdownGrace:      2 * time.Second,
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

	// Wait for attempt 1 failure -> schedules retry attempt 2.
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
		t.Fatalf("expected retry attempt 2 pending, got %+v", store.pending)
	}
	for _, c := range store.created {
		if c.JobID == childFailID || c.JobID == childSuccID {
			store.mu.Unlock()
			t.Fatalf("intermediate retry failure must not trigger downstream job %s", c.JobID)
		}
	}
	run2ID := store.pending[0].ID
	store.pending[0].ScheduledAt = time.Now().UTC().Add(-time.Millisecond)
	store.mu.Unlock()
	r.Notify()

	// Wait for attempt 2 to succeed and trigger childSuccID.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		st2, done2 := store.completed[run2ID]
		createdLen := len(store.created)
		store.mu.Unlock()
		if done2 && st2 == model.RunSucceeded && createdLen >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	store.mu.Lock()
	defer store.mu.Unlock()
	var succCount, failCount int
	for _, c := range store.created {
		if c.JobID == childSuccID {
			succCount++
			if c.ParentRunID == nil || *c.ParentRunID != run2ID {
				t.Fatalf("expected childSucc parent_run_id=%s, got %v", run2ID, c.ParentRunID)
			}
		}
		if c.JobID == childFailID {
			failCount++
		}
	}
	if succCount != 1 || failCount != 0 {
		t.Fatalf("unexpected downstream counts after retry recovery: on_success=%d on_failure=%d", succCount, failCount)
	}
}

func TestChallenger_DiamondDAGExecutionAndMultiParentBehavior(t *testing.T) {
	var mu sync.Mutex
	visited := make(map[string]int)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		visited[r.URL.Path]++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	jobA := uuid.New()
	jobB := uuid.New()
	jobC := uuid.New()
	jobD := uuid.New()

	mkSpec := func(p string) json.RawMessage {
		b, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + p, ExpectedStatus: 200})
		return b
	}

	store := &fakeRunnerStore{
		jobs: map[uuid.UUID]model.Job{
			jobA: {ID: jobA, Name: "A", Kind: model.JobKindHTTPProbe, TimeoutSeconds: 5, Spec: mkSpec("/a"), Enabled: true},
			jobB: {ID: jobB, Name: "B", Kind: model.JobKindHTTPProbe, TimeoutSeconds: 5, Spec: mkSpec("/b"), Enabled: true, DependsOn: []uuid.UUID{jobA}, TriggerCondition: model.TriggerConditionOnSuccess},
			jobC: {ID: jobC, Name: "C", Kind: model.JobKindHTTPProbe, TimeoutSeconds: 5, Spec: mkSpec("/c"), Enabled: true, DependsOn: []uuid.UUID{jobA}, TriggerCondition: model.TriggerConditionOnSuccess},
			jobD: {ID: jobD, Name: "D", Kind: model.JobKindHTTPProbe, TimeoutSeconds: 5, Spec: mkSpec("/d"), Enabled: true, DependsOn: []uuid.UUID{jobB, jobC}, TriggerCondition: model.TriggerConditionOnSuccess},
		},
		completed: make(map[uuid.UUID]model.RunStatus),
	}

	broker := logbus.NewMemoryBroker(32, 32)
	disp := executor.NewDispatcher(false, true, 4096)
	r := New(store, disp, broker, Options{
		WorkerID:           "diamond-worker",
		Concurrency:        4,
		PollInterval:       20 * time.Millisecond,
		LeaseDuration:      5 * time.Second,
		LeaseRenewInterval: time.Second,
		ShutdownGrace:      2 * time.Second,
	})

	store.pending = append(store.pending, model.JobRun{
		ID:          uuid.New(),
		JobID:       jobA,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunPending,
		Attempt:     1,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()

	// Wait until B and C have completed and D's triggers are completed.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		nCreated := len(store.created)
		nCompleted := len(store.completed)
		store.mu.Unlock()
		if nCreated >= 4 && nCompleted >= 1+nCreated {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if visited["/a"] != 1 || visited["/b"] != 1 || visited["/c"] != 1 {
		t.Fatalf("expected A=1, B=1, C=1, got %+v", visited)
	}
	// Document observed multi-parent trigger semantics: per-parent edge trigger invokes D once per matching parent completion (2 times).
	if visited["/d"] != 2 {
		t.Fatalf("expected per-parent edge trigger D=2 in diamond DAG, got %+v", visited)
	}
}
