package agent_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/agent"
	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type memAgentStore struct {
	mu      sync.Mutex
	jobs    map[uuid.UUID]model.Job
	runs    map[uuid.UUID]model.JobRun
	logs    map[uuid.UUID][]model.RunLog
	secrets map[string]model.Secret
	agents  map[string]model.Agent
}

func newMemAgentStore() *memAgentStore {
	return &memAgentStore{
		jobs:    make(map[uuid.UUID]model.Job),
		runs:    make(map[uuid.UUID]model.JobRun),
		logs:    make(map[uuid.UUID][]model.RunLog),
		secrets: make(map[string]model.Secret),
		agents:  make(map[string]model.Agent),
	}
}

func (m *memAgentStore) ClaimPendingRunsForAgent(_ context.Context, workerID string, agentLabels map[string]string, shellEnabled bool, now time.Time, leaseDuration time.Duration, limit int) ([]model.JobRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var claimed []model.JobRun
	for id, run := range m.runs {
		if len(claimed) >= limit {
			break
		}
		if run.Status != model.RunPending || run.ScheduledAt.After(now) {
			continue
		}
		job, ok := m.jobs[run.JobID]
		if !ok || len(job.TargetLabels) == 0 {
			continue
		}
		if !shellEnabled && job.Kind == model.JobKindShell {
			continue
		}
		if !model.LabelsMatch(agentLabels, job.TargetLabels) {
			continue
		}
		lease := now.Add(leaseDuration)
		run.Status = model.RunRunning
		run.WorkerID = workerID
		run.LeaseUntil = &lease
		run.StartedAt = &now
		m.runs[id] = run
		claimed = append(claimed, run)
	}
	return claimed, nil
}

func (m *memAgentStore) GetJob(_ context.Context, id uuid.UUID) (model.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobs[id], nil
}

func (m *memAgentStore) RenewLease(_ context.Context, runID uuid.UUID, workerID string, leaseUntil time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok || run.Status != model.RunRunning || run.WorkerID != workerID {
		return false, nil
	}
	run.LeaseUntil = &leaseUntil
	m.runs[runID] = run
	return true, nil
}

func (m *memAgentStore) CompleteRun(_ context.Context, runID uuid.UUID, status model.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok || run.Status != model.RunRunning {
		return nil
	}
	run.Status = status
	run.ExitCode = exitCode
	run.ErrorMessage = errMsg
	run.FinishedAt = &finishedAt
	run.LeaseUntil = nil
	m.runs[runID] = run
	return nil
}

func (m *memAgentStore) RequeueRun(_ context.Context, runID uuid.UUID, expectedWorkerID, reason string, nextScheduledAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok || run.Status != model.RunRunning || run.WorkerID != expectedWorkerID {
		return false, nil
	}
	run.Status = model.RunPending
	run.WorkerID = ""
	run.LeaseUntil = nil
	run.Attempt++
	run.ScheduledAt = nextScheduledAt
	run.ErrorMessage = reason
	m.runs[runID] = run
	return true, nil
}

func (m *memAgentStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs[run.ID] = run
	return run, true, nil
}

func (m *memAgentStore) AppendRunLog(_ context.Context, entry model.RunLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs[entry.RunID] = append(m.logs[entry.RunID], entry)
	return nil
}

func (m *memAgentStore) GetSecretsByNames(_ context.Context, names []string) ([]model.Secret, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.Secret
	for _, n := range names {
		if sec, ok := m.secrets[n]; ok {
			out = append(out, sec)
		}
	}
	return out, nil
}

func (m *memAgentStore) UpsertAgentOnline(_ context.Context, ag model.Agent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.agents[ag.ID] = ag
	return nil
}

func (m *memAgentStore) UpdateAgentHeartbeat(_ context.Context, agentID string, activeRuns int, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ag := m.agents[agentID]
	ag.ActiveRuns = activeRuns
	ag.LastHeartbeatAt = at
	ag.Status = model.AgentOnline
	m.agents[agentID] = ag
	return nil
}

func (m *memAgentStore) MarkAgentOffline(_ context.Context, agentID string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ag := m.agents[agentID]
	ag.Status = model.AgentOffline
	ag.ActiveRuns = 0
	ag.DisconnectedAt = &at
	m.agents[agentID] = ag
	return nil
}

func (m *memAgentStore) ListAgents(_ context.Context) ([]model.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Agent, 0, len(m.agents))
	for _, ag := range m.agents {
		out = append(out, ag)
	}
	return out, nil
}

func (m *memAgentStore) ListDownstreamJobs(_ context.Context, upstreamJobID uuid.UUID) ([]model.Job, error) {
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

func startTestTransport(t *testing.T, hub *agent.Hub) (string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = hub.Serve(ctx, lis)
	}()
	return lis.Addr().String(), func() {
		cancel()
		_ = lis.Close()
		<-done
	}
}

func TestRemoteAgentExecutionRedactionAndAuth(t *testing.T) {
	const secretVal = "edge-super-secret-token-9988"
	var seenHeader string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeader = r.Header.Get("X-Edge-Key")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("echoed " + seenHeader))
	}))
	defer target.Close()

	box, err := security.NewCryptoBox("test-master-key")
	if err != nil {
		t.Fatalf("NewCryptoBox: %v", err)
	}
	cipher, err := box.Encrypt(secretVal)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	store := newMemAgentStore()
	store.secrets["EDGE_KEY"] = model.Secret{ID: uuid.New(), Name: "EDGE_KEY", Ciphertext: cipher}

	jobID := uuid.New()
	specBytes, _ := json.Marshal(model.HTTPProbeSpec{
		URL:            target.URL,
		Method:         http.MethodGet,
		Headers:        map[string]string{"X-Edge-Key": "${{secrets.EDGE_KEY}}"},
		ExpectedStatus: 200,
	})
	store.jobs[jobID] = model.Job{
		ID:             jobID,
		Name:           "edge-http-check",
		Kind:           model.JobKindHTTPProbe,
		TimeoutSeconds: 10,
		Spec:           specBytes,
		TargetLabels:   map[string]string{"env": "edge"},
	}

	runID := uuid.New()
	store.runs[runID] = model.JobRun{
		ID:          runID,
		JobID:       jobID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC().Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	}

	broker := logbus.NewMemoryBroker(64, 64)
	metrics := telemetry.NewMetrics()
	hub := agent.NewHub(store, broker, agent.HubOptions{
		ServerInstanceID:  "srv-1",
		AgentToken:        "shared-agent-secret",
		PollInterval:      30 * time.Millisecond,
		LeaseDuration:     10 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		CryptoBox:         box,
		Metrics:           metrics,
	})
	addr, stopTransport := startTestTransport(t, hub)
	defer stopTransport()

	hubCtx, cancelHub := context.WithCancel(context.Background())
	defer cancelHub()
	go hub.Run(hubCtx)

	// 1. Wrong token must be rejected.
	badClient := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr: addr,
		AgentID:    "bad-agent",
		Token:      "wrong-token",
	})
	badCtx, cancelBad := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelBad()
	if err := badClient.RunOnce(badCtx); err == nil {
		t.Fatal("expected unauthenticated agent to be rejected")
	}

	// 2. Valid agent with matching label executes job and streams redacted logs.
	clientCtx, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()
	goodClient := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  addr,
		AgentID:     "edge-node-1",
		Version:     "0.3.0-m3",
		Token:       "shared-agent-secret",
		Labels:      map[string]string{"env": "edge", "region": "sg"},
		Concurrency: 2,
		Heartbeat:   200 * time.Millisecond,
	})
	go func() { _ = goodClient.RunOnce(clientCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		r := store.runs[runID]
		store.mu.Unlock()
		if r.Status.IsTerminal() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	store.mu.Lock()
	finalRun := store.runs[runID]
	logs := append([]model.RunLog(nil), store.logs[runID]...)
	store.mu.Unlock()

	if finalRun.Status != model.RunSucceeded {
		t.Fatalf("final status = %q (err=%q), want succeeded", finalRun.Status, finalRun.ErrorMessage)
	}
	if finalRun.WorkerID != "agent:edge-node-1" {
		t.Fatalf("worker_id = %q, want agent:edge-node-1", finalRun.WorkerID)
	}
	if seenHeader != secretVal {
		t.Fatalf("target server saw header %q, want decrypted secret", seenHeader)
	}
	for _, entry := range logs {
		if strings.Contains(entry.Content, secretVal) {
			t.Fatalf("plaintext secret leaked in remote log: %q", entry.Content)
		}
	}
	if snap := metrics.Snapshot(); snap.RunsCompletedTotal < 1 {
		t.Fatalf("expected completed run metric >= 1, got %+v", snap)
	}
}

func TestRemoteAgentFailoverOnDisconnect(t *testing.T) {
	firstHit := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	var hits sync.Mutex
	hitCount := 0

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Lock()
		hitCount++
		n := hitCount
		hits.Unlock()
		if n == 1 {
			firstHit <- struct{}{}
			select {
			case <-releaseFirst:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("recovered on failover agent"))
	}))
	defer target.Close()
	defer close(releaseFirst)

	store := newMemAgentStore()
	jobID := uuid.New()
	specBytes, _ := json.Marshal(model.HTTPProbeSpec{
		URL:            target.URL,
		Method:         http.MethodGet,
		ExpectedStatus: 200,
	})
	store.jobs[jobID] = model.Job{
		ID:             jobID,
		Name:           "failover-probe",
		Kind:           model.JobKindHTTPProbe,
		TimeoutSeconds: 10,
		MaxRetries:     1,
		Spec:           specBytes,
		TargetLabels:   map[string]string{"pool": "ha"},
	}
	runID := uuid.New()
	store.runs[runID] = model.JobRun{
		ID:          runID,
		JobID:       jobID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC().Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	}

	broker := logbus.NewMemoryBroker(64, 64)
	metrics := telemetry.NewMetrics()
	hub := agent.NewHub(store, broker, agent.HubOptions{
		PollInterval:      25 * time.Millisecond,
		LeaseDuration:     10 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		Metrics:           metrics,
	})
	addr, stopTransport := startTestTransport(t, hub)
	defer stopTransport()

	hubCtx, cancelHub := context.WithCancel(context.Background())
	defer cancelHub()
	go hub.Run(hubCtx)

	// Start Agent A first so it claims the run.
	ctxA, cancelA := context.WithCancel(context.Background())
	agentA := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  addr,
		AgentID:     "agent-a",
		Labels:      map[string]string{"pool": "ha"},
		Concurrency: 1,
		Heartbeat:   200 * time.Millisecond,
	})
	go func() { _ = agentA.RunOnce(ctxA) }()

	select {
	case <-firstHit:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for agent-a to start HTTP probe")
	}

	// Bring up backup Agent B, then kill Agent A abruptly mid-execution.
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	agentB := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  addr,
		AgentID:     "agent-b",
		Labels:      map[string]string{"pool": "ha"},
		Concurrency: 1,
		Heartbeat:   200 * time.Millisecond,
	})
	go func() { _ = agentB.RunOnce(ctxB) }()

	// Wait until agent-b is registered before dropping agent-a.
	waitOnline := time.Now().Add(3 * time.Second)
	for time.Now().Before(waitOnline) && hub.OnlineCount() < 2 {
		time.Sleep(20 * time.Millisecond)
	}
	cancelA()

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		r := store.runs[runID]
		store.mu.Unlock()
		if r.Status.IsTerminal() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	store.mu.Lock()
	finalRun := store.runs[runID]
	store.mu.Unlock()

	if finalRun.Status != model.RunSucceeded {
		t.Fatalf("expected failover run to succeed, got status=%q err=%q", finalRun.Status, finalRun.ErrorMessage)
	}
	if finalRun.WorkerID != "agent:agent-b" {
		t.Fatalf("expected failover to agent:agent-b, got worker_id=%q", finalRun.WorkerID)
	}
	if finalRun.Attempt < 2 {
		t.Fatalf("expected attempt >= 2 after failover, got %d", finalRun.Attempt)
	}
	if snap := metrics.Snapshot(); snap.AgentFailovers < 1 {
		t.Fatalf("expected agent_failovers >= 1, got %+v", snap)
	}
}

func TestRemoteAgentCancelPropagation(t *testing.T) {
	started := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-r.Context().Done()
	}))
	defer target.Close()

	store := newMemAgentStore()
	jobID := uuid.New()
	specBytes, _ := json.Marshal(model.HTTPProbeSpec{
		URL:            target.URL,
		Method:         http.MethodGet,
		ExpectedStatus: 200,
	})
	store.jobs[jobID] = model.Job{
		ID:             jobID,
		Name:           "cancelable-probe",
		Kind:           model.JobKindHTTPProbe,
		TimeoutSeconds: 30,
		Spec:           specBytes,
		TargetLabels:   map[string]string{"env": "cancel"},
	}
	runID := uuid.New()
	store.runs[runID] = model.JobRun{
		ID:          runID,
		JobID:       jobID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC().Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	}

	broker := logbus.NewMemoryBroker(64, 64)
	hub := agent.NewHub(store, broker, agent.HubOptions{
		PollInterval:      25 * time.Millisecond,
		LeaseDuration:     10 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
	})
	addr, stopTransport := startTestTransport(t, hub)
	defer stopTransport()

	hubCtx, cancelHub := context.WithCancel(context.Background())
	defer cancelHub()
	go hub.Run(hubCtx)

	clientCtx, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()
	client := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  addr,
		AgentID:     "cancel-agent",
		Labels:      map[string]string{"env": "cancel"},
		Concurrency: 1,
		Heartbeat:   200 * time.Millisecond,
	})
	go func() { _ = client.RunOnce(clientCtx) }()

	select {
	case <-started:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for remote probe to start")
	}

	if !hub.CancelRun(runID) {
		t.Fatal("expected hub.CancelRun to return true for active remote run")
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		r := store.runs[runID]
		store.mu.Unlock()
		if r.Status.IsTerminal() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	store.mu.Lock()
	finalRun := store.runs[runID]
	store.mu.Unlock()
	if finalRun.Status != model.RunCanceled {
		t.Fatalf("expected canceled status after CancelRun propagation, got %q (err=%q)", finalRun.Status, finalRun.ErrorMessage)
	}
}

func TestRemoteAgentHandshakeTimeoutAndDAGPropagation(t *testing.T) {
	store := newMemAgentStore()
	broker := logbus.NewMemoryBroker(64, 64)
	var wakeCount int
	var wakeMu sync.Mutex

	hub := agent.NewHub(store, broker, agent.HubOptions{
		PollInterval:      25 * time.Millisecond,
		LeaseDuration:     10 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		HandshakeTimeout:  150 * time.Millisecond,
		OnPendingEnqueue: func() {
			wakeMu.Lock()
			wakeCount++
			wakeMu.Unlock()
		},
	})
	addr, stopTransport := startTestTransport(t, hub)
	defer stopTransport()

	// 1. Stalled TCP peer that sends no Register frame must be closed after HandshakeTimeout.
	rawConn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial stalled peer: %v", err)
	}
	defer rawConn.Close()
	_ = rawConn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := rawConn.Read(buf); err == nil {
		t.Fatal("expected stalled handshake peer to be disconnected by hub")
	}

	// 2. Remote parent job with MaxRetries=1 triggers downstream DAG job ONLY after final failure.
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/parent" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	parentID := uuid.New()
	childID := uuid.New()
	parentSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/parent", ExpectedStatus: 200})
	childSpec, _ := json.Marshal(model.HTTPProbeSpec{URL: target.URL + "/child", ExpectedStatus: 200})

	store.jobs[parentID] = model.Job{
		ID:             parentID,
		Name:           "remote-parent",
		Kind:           model.JobKindHTTPProbe,
		TimeoutSeconds: 5,
		MaxRetries:     1,
		Spec:           parentSpec,
		Enabled:        true,
		TargetLabels:   map[string]string{"env": "dag"},
	}
	store.jobs[childID] = model.Job{
		ID:               childID,
		Name:             "remote-child-on-failure",
		Kind:             model.JobKindHTTPProbe,
		TimeoutSeconds:   5,
		Spec:             childSpec,
		Enabled:          true,
		TargetLabels:     map[string]string{"env": "dag"},
		DependsOn:        []uuid.UUID{parentID},
		TriggerCondition: model.TriggerConditionOnFailure,
	}

	run1ID := uuid.New()
	store.runs[run1ID] = model.JobRun{
		ID:          run1ID,
		JobID:       parentID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC().Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	}

	hubCtx, cancelHub := context.WithCancel(context.Background())
	defer cancelHub()
	go hub.Run(hubCtx)

	clientCtx, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()
	client := agent.NewClient(executor.NewDispatcher(false, true, 64*1024), agent.ClientOptions{
		ServerAddr:  addr,
		AgentID:     "dag-agent",
		Labels:      map[string]string{"env": "dag"},
		Concurrency: 2,
		Heartbeat:   200 * time.Millisecond,
	})
	go func() { _ = client.RunOnce(clientCtx) }()

	// Wait for attempt 1 to fail -> retry attempt 2 scheduled (ScheduledAt = +5s), so no child run yet!
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		r1 := store.runs[run1ID]
		runCount := len(store.runs)
		store.mu.Unlock()
		if r1.Status == model.RunFailed && runCount >= 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	store.mu.Lock()
	var childRunsAfterAttempt1 int
	var retryRunID uuid.UUID
	for _, r := range store.runs {
		if r.JobID == childID {
			childRunsAfterAttempt1++
		}
		if r.JobID == parentID && r.Attempt == 2 {
			retryRunID = r.ID
			// Fast-forward retry scheduled_at so the test doesn't wait 5 seconds.
			r.ScheduledAt = time.Now().UTC().Add(-time.Millisecond)
			store.runs[r.ID] = r
		}
	}
	store.mu.Unlock()
	if childRunsAfterAttempt1 != 0 {
		t.Fatalf("expected 0 downstream child runs after intermediate retry attempt 1, got %d", childRunsAfterAttempt1)
	}
	if retryRunID == uuid.Nil {
		t.Fatal("expected retry attempt 2 run to be scheduled")
	}
	hub.Notify()

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		var childDone bool
		for _, r := range store.runs {
			if r.JobID == childID && r.Status == model.RunSucceeded {
				childDone = true
				if r.TriggerType != model.TriggerDAG || r.ParentRunID == nil || *r.ParentRunID != retryRunID {
					t.Fatalf("unexpected child DAG lineage: %+v (want parent_run_id=%s)", r, retryRunID)
				}
			}
		}
		store.mu.Unlock()
		if childDone {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for downstream DAG child run to complete after final parent failure")
}
