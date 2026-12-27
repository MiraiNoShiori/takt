package agent

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/runner"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/MiraiNoShiori/takt/internal/transport"
	"github.com/google/uuid"
)

// Store defines the persistence operations required by the remote Agent Hub.
type Store interface {
	ClaimPendingRunsForAgent(ctx context.Context, workerID string, agentLabels map[string]string, shellEnabled bool, now time.Time, leaseDuration time.Duration, limit int) ([]model.JobRun, error)
	GetJob(ctx context.Context, id uuid.UUID) (model.Job, error)
	RenewLease(ctx context.Context, runID uuid.UUID, workerID string, leaseUntil time.Time) (bool, error)
	CompleteRun(ctx context.Context, runID uuid.UUID, status model.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error
	RequeueRun(ctx context.Context, runID uuid.UUID, expectedWorkerID, reason string, nextScheduledAt time.Time) (bool, error)
	CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error)
	AppendRunLog(ctx context.Context, entry model.RunLog) error

	UpsertAgentOnline(ctx context.Context, ag model.Agent) error
	UpdateAgentHeartbeat(ctx context.Context, agentID string, activeRuns int, at time.Time) error
	MarkAgentOffline(ctx context.Context, agentID string, at time.Time) error
	ListAgents(ctx context.Context) ([]model.Agent, error)
}

type SecretStore interface {
	GetSecretsByNames(ctx context.Context, names []string) ([]model.Secret, error)
}

type AlertStore interface {
	GetPreviousTerminalRun(ctx context.Context, jobID, excludeRunID uuid.UUID) (model.JobRun, error)
	GetAlertChannelsByIDs(ctx context.Context, ids []uuid.UUID) ([]model.AlertChannel, error)
	CreateAlertEvent(ctx context.Context, ev model.AlertEvent) (model.AlertEvent, error)
}

type HubOptions struct {
	ServerInstanceID  string
	AgentToken        string
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	HandshakeTimeout  time.Duration
	Logger            *slog.Logger
	CryptoBox         *security.CryptoBox
	Notifier          *notify.Dispatcher
	Metrics           *telemetry.Metrics
	OnPendingEnqueue  func()
}

type activeRemoteRun struct {
	run       model.JobRun
	job       model.Job
	startedAt time.Time
	redactor  *security.Redactor
	seq       atomic.Int64
}

type agentSession struct {
	id           string
	workerID     string
	hostname     string
	version      string
	labels       map[string]string
	concurrency  int
	shellEnabled bool
	connectedAt  time.Time

	conn   *transport.Conn
	cancel context.CancelFunc

	mu            sync.Mutex
	lastHeartbeat time.Time
	inFlight      map[uuid.UUID]*activeRemoteRun
	closed        bool
}

func (s *agentSession) send(frameType transport.FrameType, payload any) error {
	return s.conn.SendJSON(frameType, payload)
}

func (s *agentSession) freeSlots() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0
	}
	free := s.concurrency - len(s.inFlight)
	if free < 0 {
		return 0
	}
	return free
}

func (s *agentSession) activeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.inFlight)
}

// Hub manages remote worker agent streams over the zero-dependency TKT1 framed TCP transport,
// dispatches label-matched runs, streams redacted logs into logbus, and triggers automatic failover on disconnect.
type Hub struct {
	store             Store
	broker            logbus.Broker
	crypto            *security.CryptoBox
	notifier          *notify.Dispatcher
	metrics           *telemetry.Metrics
	onPendingEnqueue  func()
	serverInstanceID  string
	agentToken        string
	pollInterval      time.Duration
	leaseDuration     time.Duration
	heartbeatInterval time.Duration
	handshakeTimeout  time.Duration
	logger            *slog.Logger

	wakeCh chan struct{}

	mu       sync.RWMutex
	sessions map[string]*agentSession
	runOwner map[uuid.UUID]string
}

func NewHub(store Store, broker logbus.Broker, opts HubOptions) *Hub {
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 30 * time.Second
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 10 * time.Second
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = transport.DefaultHandshakeTimeout
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Hub{
		store:             store,
		broker:            broker,
		crypto:            opts.CryptoBox,
		notifier:          opts.Notifier,
		metrics:           opts.Metrics,
		onPendingEnqueue:  opts.OnPendingEnqueue,
		serverInstanceID:  opts.ServerInstanceID,
		agentToken:        strings.TrimSpace(opts.AgentToken),
		pollInterval:      opts.PollInterval,
		leaseDuration:     opts.LeaseDuration,
		heartbeatInterval: opts.HeartbeatInterval,
		handshakeTimeout:  opts.HandshakeTimeout,
		logger:            opts.Logger,
		wakeCh:            make(chan struct{}, 1),
		sessions:          make(map[string]*agentSession),
		runOwner:          make(map[uuid.UUID]string),
	}
}

// Notify wakes the remote dispatch loop immediately when a job is enqueued or an agent connects.
func (h *Hub) Notify() {
	select {
	case h.wakeCh <- struct{}{}:
	default:
	}
}

func (h *Hub) pendingWakeFn() func() {
	if h.onPendingEnqueue != nil {
		return h.onPendingEnqueue
	}
	return h.Notify
}

// OnlineCount returns the number of currently connected remote agents.
func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.sessions)
}

// CancelRun sends a real-time cancel command to the remote agent currently executing runID.
func (h *Hub) CancelRun(runID uuid.UUID) bool {
	h.mu.RLock()
	agentID, ok := h.runOwner[runID]
	var sess *agentSession
	if ok {
		sess = h.sessions[agentID]
	}
	h.mu.RUnlock()
	if !ok || sess == nil {
		return false
	}
	err := sess.send(transport.FrameCancelRun, transport.CancelRun{
		RunID:  runID.String(),
		Reason: "canceled by control plane",
	})
	if err != nil {
		h.logger.Warn("send cancel to remote agent failed", "agent_id", agentID, "run_id", runID, "err", err)
		return false
	}
	return true
}

// Serve accepts TKT1 TCP connections on lis until ctx is canceled or lis is closed.
func (h *Hub) Serve(ctx context.Context, lis net.Listener) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	go func() {
		<-ctx.Done()
		_ = lis.Close()
	}()

	for {
		raw, err := lis.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		if tcp, ok := raw.(*net.TCPConn); ok {
			_ = tcp.SetNoDelay(true)
			_ = tcp.SetKeepAlive(true)
			_ = tcp.SetKeepAlivePeriod(15 * time.Second)
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			if err := h.HandleConn(ctx, c); err != nil && ctx.Err() == nil {
				h.logger.Debug("agent connection closed", "remote", c.RemoteAddr().String(), "err", err)
			}
		}(raw)
	}
}

// Run polls and dispatches label-matched pending runs to online agents until ctx is canceled.
func (h *Hub) Run(ctx context.Context) {
	ticker := time.NewTicker(h.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			h.disconnectAll()
			return
		case <-h.wakeCh:
			h.dispatchAll(ctx)
		case <-ticker.C:
			h.dispatchAll(ctx)
		}
	}
}

func (h *Hub) disconnectAll() {
	h.mu.RLock()
	list := make([]*agentSession, 0, len(h.sessions))
	for _, s := range h.sessions {
		list = append(list, s)
	}
	h.mu.RUnlock()
	for _, s := range list {
		s.cancel()
		_ = s.conn.Close()
	}
}

// HandleConn handles a single framed TCP bidirectional agent stream.
func (h *Hub) HandleConn(ctx context.Context, raw net.Conn) error {
	conn := transport.NewConn(raw)
	defer conn.Close()

	// Enforce explicit handshake read deadline before Register completes.
	if err := conn.SetReadDeadline(time.Now().Add(h.handshakeTimeout)); err != nil {
		return err
	}

	firstFrame, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("read register handshake: %w", err)
	}
	if firstFrame.Type != transport.FrameRegister {
		_ = conn.SendJSON(transport.FrameRegisterAck, transport.RegisterAck{
			Accepted: false,
			Message:  "first frame must be Register",
		})
		return fmt.Errorf("unexpected initial frame %s", firstFrame.Type)
	}

	var reg transport.RegisterRequest
	if err := firstFrame.Decode(&reg); err != nil {
		_ = conn.SendJSON(transport.FrameRegisterAck, transport.RegisterAck{
			Accepted: false,
			Message:  "invalid register payload",
		})
		return err
	}

	if err := h.authenticateToken(reg.Token); err != nil {
		_ = conn.SendJSON(transport.FrameRegisterAck, transport.RegisterAck{
			Accepted: false,
			Message:  "invalid agent token",
		})
		return err
	}

	agentID := strings.TrimSpace(reg.AgentID)
	if agentID == "" {
		_ = conn.SendJSON(transport.FrameRegisterAck, transport.RegisterAck{
			Accepted: false,
			Message:  "agent_id must not be empty",
		})
		return errors.New("agent_id must not be empty")
	}

	// Handshake complete; clear handshake deadline for long-lived bidirectional stream.
	_ = conn.SetReadDeadline(time.Time{})

	concurrency := int(reg.Concurrency)
	if concurrency <= 0 {
		concurrency = 2
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		<-streamCtx.Done()
		_ = conn.Close()
	}()

	now := time.Now().UTC()
	labels := make(map[string]string, len(reg.Labels))
	for k, v := range reg.Labels {
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			labels[k] = v
		}
	}

	sess := &agentSession{
		id:            agentID,
		workerID:      "agent:" + agentID,
		hostname:      strings.TrimSpace(reg.Hostname),
		version:       strings.TrimSpace(reg.Version),
		labels:        labels,
		concurrency:   concurrency,
		shellEnabled:  reg.ShellEnabled,
		connectedAt:   now,
		conn:          conn,
		cancel:        cancel,
		lastHeartbeat: now,
		inFlight:      make(map[uuid.UUID]*activeRemoteRun),
	}

	h.mu.Lock()
	if prev, exists := h.sessions[agentID]; exists {
		prev.cancel()
		_ = prev.conn.Close()
	}
	h.sessions[agentID] = sess
	online := int64(len(h.sessions))
	h.mu.Unlock()
	h.metrics.SetOnlineAgents(online)

	if err := h.store.UpsertAgentOnline(context.Background(), model.Agent{
		ID:              sess.id,
		Hostname:        sess.hostname,
		Version:         sess.version,
		Labels:          sess.labels,
		Concurrency:     sess.concurrency,
		ActiveRuns:      0,
		ShellEnabled:    sess.shellEnabled,
		Status:          model.AgentOnline,
		LastHeartbeatAt: now,
		ConnectedAt:     now,
	}); err != nil {
		h.logger.Warn("persist agent online state failed", "agent_id", agentID, "err", err)
	}

	if err := sess.send(transport.FrameRegisterAck, transport.RegisterAck{
		Accepted:                 true,
		Message:                  "registered",
		HeartbeatIntervalSeconds: int32(h.heartbeatInterval.Seconds()),
		ServerInstanceID:         h.serverInstanceID,
	}); err != nil {
		h.cleanupSession(sess)
		return err
	}

	h.logger.Info("remote agent connected",
		"agent_id", sess.id,
		"hostname", sess.hostname,
		"labels", sess.labels,
		"concurrency", sess.concurrency,
		"shell_enabled", sess.shellEnabled,
	)
	h.Notify()

	defer h.cleanupSession(sess)

	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || streamCtx.Err() != nil {
				return nil
			}
			return err
		}

		switch frame.Type {
		case transport.FrameHeartbeat:
			var hb transport.Heartbeat
			if err := frame.Decode(&hb); err == nil {
				h.handleHeartbeat(sess, &hb)
			}
		case transport.FramePing:
			var p transport.Ping
			_ = frame.Decode(&p)
			_ = sess.send(transport.FramePong, p)
		case transport.FrameLogChunk:
			var chunk transport.LogChunk
			if err := frame.Decode(&chunk); err == nil {
				h.handleLogChunk(sess, &chunk)
			}
		case transport.FrameRunResult:
			var res transport.RunResult
			if err := frame.Decode(&res); err == nil {
				h.handleRunResult(sess, &res)
			}
		}
	}
}

func (h *Hub) authenticateToken(token string) error {
	if h.agentToken == "" {
		return nil
	}
	trimmed := strings.TrimSpace(token)
	if len(trimmed) != len(h.agentToken) {
		return errors.New("invalid agent token")
	}
	if subtle.ConstantTimeCompare([]byte(trimmed), []byte(h.agentToken)) != 1 {
		return errors.New("invalid agent token")
	}
	return nil
}

func (h *Hub) dispatchAll(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	h.mu.RLock()
	candidates := make([]*agentSession, 0, len(h.sessions))
	for _, sess := range h.sessions {
		if sess.freeSlots() > 0 {
			candidates = append(candidates, sess)
		}
	}
	h.mu.RUnlock()
	if len(candidates) == 0 {
		return
	}

	sort.Slice(candidates, func(i, j int) bool {
		li := float64(candidates[i].activeCount()) / float64(candidates[i].concurrency)
		lj := float64(candidates[j].activeCount()) / float64(candidates[j].concurrency)
		if li == lj {
			return candidates[i].id < candidates[j].id
		}
		return li < lj
	})

	for _, sess := range candidates {
		free := sess.freeSlots()
		if free <= 0 {
			continue
		}
		now := time.Now().UTC()
		claimStart := time.Now()
		runs, err := h.store.ClaimPendingRunsForAgent(ctx, sess.workerID, sess.labels, sess.shellEnabled, now, h.leaseDuration, free)
		h.metrics.ObserveDBClaim(time.Since(claimStart))
		if err != nil {
			if ctx.Err() == nil {
				h.logger.Error("claim pending runs for agent failed", "agent_id", sess.id, "err", err)
			}
			continue
		}
		for _, run := range runs {
			h.assignRunToSession(ctx, sess, run)
		}
	}
}

func (h *Hub) assignRunToSession(ctx context.Context, sess *agentSession, run model.JobRun) {
	now := time.Now().UTC()
	h.metrics.ObserveSchedulerLag(now.Sub(run.ScheduledAt))

	job, err := h.store.GetJob(ctx, run.JobID)
	if err != nil {
		_ = h.store.CompleteRun(context.Background(), run.ID, model.RunFailed, nil, fmt.Sprintf("load job: %v", err), time.Now().UTC())
		h.broker.CloseRun(run.ID)
		return
	}

	resolvedJob, secretVals, secretErr := h.resolveSecrets(ctx, job)
	redactor := security.NewRedactor(secretVals)

	active := &activeRemoteRun{
		run:       run,
		job:       job,
		startedAt: now,
		redactor:  redactor,
	}

	if secretErr != nil {
		h.emitRunLog(active, model.LogStderr, fmt.Sprintf("secret resolution failed: %v", secretErr))
		_ = h.store.CompleteRun(context.Background(), run.ID, model.RunFailed, nil, redactor.Redact(secretErr.Error()), time.Now().UTC())
		h.broker.CloseRun(run.ID)
		h.metrics.RecordRunCompleted("remote", string(model.RunFailed), time.Since(now))
		return
	}

	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		h.failoverRun(sess, active, "agent disconnected before dispatch")
		return
	}
	sess.inFlight[run.ID] = active
	activeCount := len(sess.inFlight)
	sess.mu.Unlock()

	h.mu.Lock()
	h.runOwner[run.ID] = sess.id
	h.mu.Unlock()
	h.metrics.AddActiveRemoteRuns(1)

	_, tc := telemetry.StartSpan(ctx)
	h.emitRunLog(active, model.LogSystem, fmt.Sprintf("dispatched job %q to remote agent %q (attempt=%d, trace_id=%s)", job.Name, sess.id, run.Attempt, tc.TraceID))

	timeoutSec := job.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 30
	}
	err = sess.send(transport.FrameAssignRun, transport.AssignRun{
		RunID:          run.ID.String(),
		JobID:          job.ID.String(),
		JobName:        job.Name,
		Kind:           string(job.Kind),
		SpecJSON:       resolvedJob.Spec,
		TimeoutSeconds: int32(timeoutSec),
		Attempt:        int32(run.Attempt),
		TraceParent:    tc.TraceParent(),
	})
	if err != nil {
		h.logger.Warn("push assign_run to agent failed; triggering failover", "agent_id", sess.id, "run_id", run.ID, "err", err)
		sess.mu.Lock()
		delete(sess.inFlight, run.ID)
		sess.mu.Unlock()
		h.mu.Lock()
		delete(h.runOwner, run.ID)
		h.mu.Unlock()
		h.metrics.AddActiveRemoteRuns(-1)
		h.failoverRun(sess, active, fmt.Sprintf("send assign_run failed: %v", err))
		return
	}
	_ = h.store.UpdateAgentHeartbeat(context.Background(), sess.id, activeCount, time.Now().UTC())
}

func (h *Hub) handleHeartbeat(sess *agentSession, hb *transport.Heartbeat) {
	now := time.Now().UTC()
	sess.mu.Lock()
	sess.lastHeartbeat = now
	runIDs := make([]uuid.UUID, 0, len(sess.inFlight))
	for id := range sess.inFlight {
		runIDs = append(runIDs, id)
	}
	sess.mu.Unlock()

	_ = h.store.UpdateAgentHeartbeat(context.Background(), sess.id, int(hb.ActiveRuns), now)
	leaseUntil := now.Add(h.leaseDuration)
	for _, runID := range runIDs {
		ok, err := h.store.RenewLease(context.Background(), runID, sess.workerID, leaseUntil)
		if err != nil {
			h.logger.Warn("renew remote run lease failed", "agent_id", sess.id, "run_id", runID, "err", err)
		} else if !ok {
			_ = h.CancelRun(runID)
		}
	}
}

func (h *Hub) handleLogChunk(sess *agentSession, chunk *transport.LogChunk) {
	runID, err := uuid.Parse(chunk.RunID)
	if err != nil {
		return
	}
	sess.mu.Lock()
	active := sess.inFlight[runID]
	sess.mu.Unlock()
	if active == nil {
		return
	}
	stream := model.LogStream(chunk.Stream)
	if stream != model.LogStdout && stream != model.LogStderr && stream != model.LogSystem {
		stream = model.LogStdout
	}
	h.emitRunLog(active, stream, chunk.Content)
}

func (h *Hub) handleRunResult(sess *agentSession, res *transport.RunResult) {
	runID, err := uuid.Parse(res.RunID)
	if err != nil {
		return
	}
	sess.mu.Lock()
	active, ok := sess.inFlight[runID]
	if ok {
		delete(sess.inFlight, runID)
	}
	activeCount := len(sess.inFlight)
	sess.mu.Unlock()
	if !ok {
		return
	}

	h.mu.Lock()
	delete(h.runOwner, runID)
	h.mu.Unlock()
	h.metrics.AddActiveRemoteRuns(-1)
	_ = h.store.UpdateAgentHeartbeat(context.Background(), sess.id, activeCount, time.Now().UTC())

	defer h.broker.CloseRun(runID)

	statusVal := model.RunStatus(res.Status)
	if !statusVal.IsTerminal() {
		statusVal = model.RunFailed
	}
	var exitCode *int
	if res.HasExitCode {
		ec := int(res.ExitCode)
		exitCode = &ec
	}
	errMsg := active.redactor.Redact(res.ErrorMessage)
	finishedAt := time.Now().UTC()
	if res.FinishedAtUnixMs > 0 {
		finishedAt = time.UnixMilli(res.FinishedAtUnixMs).UTC()
	}

	if err := h.store.CompleteRun(context.Background(), runID, statusVal, exitCode, errMsg, finishedAt); err != nil {
		h.logger.Error("complete remote run failed", "agent_id", sess.id, "run_id", runID, "err", err)
	}
	h.metrics.RecordRunCompleted("remote", string(statusVal), time.Since(active.startedAt))

	willRetry := (statusVal == model.RunFailed || statusVal == model.RunTimedOut) && active.run.Attempt <= active.job.MaxRetries
	if willRetry {
		backoff := retryBackoff(active.run.Attempt)
		h.emitRunLog(active, model.LogSystem, fmt.Sprintf("scheduling retry attempt %d in %s", active.run.Attempt+1, backoff))
		_, _, err := h.store.CreateRun(context.Background(), model.JobRun{
			ID:          uuid.New(),
			JobID:       active.job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: finishedAt.Add(backoff),
			Status:      model.RunPending,
			Attempt:     active.run.Attempt + 1,
		})
		if err != nil {
			h.logger.Error("schedule remote retry failed", "run_id", runID, "err", err)
		}
		h.Notify()
		return
	}

	h.maybeDispatchAlerts(active, statusVal, errMsg, finishedAt)

	terminalRun := active.run
	terminalRun.Status = statusVal
	terminalRun.FinishedAt = &finishedAt
	if n := runner.TriggerDownstream(context.Background(), h.store, terminalRun, h.logger, h.pendingWakeFn()); n > 0 {
		h.emitRunLog(active, model.LogSystem, fmt.Sprintf("triggered %d downstream DAG run(s)", n))
	}
	h.Notify()
}

func (h *Hub) cleanupSession(sess *agentSession) {
	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return
	}
	sess.closed = true
	remaining := make([]*activeRemoteRun, 0, len(sess.inFlight))
	for id, active := range sess.inFlight {
		remaining = append(remaining, active)
		delete(sess.inFlight, id)
	}
	sess.mu.Unlock()

	h.mu.Lock()
	if cur, ok := h.sessions[sess.id]; ok && cur == sess {
		delete(h.sessions, sess.id)
	}
	for _, active := range remaining {
		delete(h.runOwner, active.run.ID)
	}
	online := int64(len(h.sessions))
	h.mu.Unlock()

	h.metrics.SetOnlineAgents(online)
	if len(remaining) > 0 {
		h.metrics.AddActiveRemoteRuns(-int64(len(remaining)))
	}

	now := time.Now().UTC()
	if err := h.store.MarkAgentOffline(context.Background(), sess.id, now); err != nil {
		h.logger.Warn("mark agent offline failed", "agent_id", sess.id, "err", err)
	}
	h.logger.Warn("remote agent disconnected", "agent_id", sess.id, "in_flight_runs", len(remaining))

	for _, active := range remaining {
		h.failoverRun(sess, active, fmt.Sprintf("remote agent %q disconnected", sess.id))
	}
	if len(remaining) > 0 {
		h.Notify()
	}
}

func (h *Hub) failoverRun(sess *agentSession, active *activeRemoteRun, reason string) {
	maxFailoverAttempt := active.job.MaxRetries
	if maxFailoverAttempt < 1 {
		maxFailoverAttempt = 1
	}

	if active.run.Attempt <= maxFailoverAttempt {
		requeued, err := h.store.RequeueRun(context.Background(), active.run.ID, sess.workerID, reason, time.Now().UTC())
		if err == nil && requeued {
			h.metrics.IncAgentFailover()
			h.emitRunLog(active, model.LogSystem, fmt.Sprintf("%s; requeuing run for automatic failover (attempt=%d)", reason, active.run.Attempt+1))
			return
		}
		if err != nil {
			h.logger.Error("requeue failed during agent failover", "run_id", active.run.ID, "err", err)
		}
	}

	finishedAt := time.Now().UTC()
	h.emitRunLog(active, model.LogStderr, fmt.Sprintf("%s; failover retries exhausted", reason))
	_ = h.store.CompleteRun(context.Background(), active.run.ID, model.RunFailed, nil, reason, finishedAt)
	h.metrics.RecordRunCompleted("remote", string(model.RunFailed), time.Since(active.startedAt))
	h.maybeDispatchAlerts(active, model.RunFailed, reason, finishedAt)

	terminalRun := active.run
	terminalRun.Status = model.RunFailed
	terminalRun.FinishedAt = &finishedAt
	if n := runner.TriggerDownstream(context.Background(), h.store, terminalRun, h.logger, h.pendingWakeFn()); n > 0 {
		h.emitRunLog(active, model.LogSystem, fmt.Sprintf("triggered %d downstream DAG run(s)", n))
	}
	h.broker.CloseRun(active.run.ID)
}

func (h *Hub) emitRunLog(active *activeRemoteRun, stream model.LogStream, content string) {
	safeContent := active.redactor.Redact(content)
	entry := model.RunLog{
		RunID:     active.run.ID,
		Seq:       active.seq.Add(1),
		Stream:    stream,
		Content:   safeContent,
		CreatedAt: time.Now().UTC(),
	}
	if err := h.store.AppendRunLog(context.Background(), entry); err != nil {
		h.logger.Warn("persist remote run log failed", "run_id", active.run.ID, "err", err)
	}
	h.broker.Publish(entry)
}

func (h *Hub) resolveSecrets(ctx context.Context, job model.Job) (model.Job, []string, error) {
	lookup := func(names []string) (map[string]string, error) {
		secStore, ok := h.store.(SecretStore)
		if !ok {
			return nil, fmt.Errorf("secret store unavailable")
		}
		if h.crypto == nil || !h.crypto.Configured() {
			return nil, security.ErrSecretKeyNotConfigured
		}
		records, err := secStore.GetSecretsByNames(ctx, names)
		if err != nil {
			return nil, fmt.Errorf("load secrets: %w", err)
		}
		values := make(map[string]string, len(records))
		for _, rec := range records {
			plain, err := h.crypto.Decrypt(rec.Ciphertext)
			if err != nil {
				return nil, fmt.Errorf("decrypt secret %q: %w", rec.Name, err)
			}
			values[rec.Name] = plain
		}
		return values, nil
	}
	return executor.ResolveJobSecrets(job, lookup)
}

func (h *Hub) maybeDispatchAlerts(active *activeRemoteRun, statusVal model.RunStatus, errMsg string, finishedAt time.Time) {
	job := active.job
	run := active.run
	if h.notifier == nil || h.crypto == nil || !h.crypto.Configured() || len(job.AlertChannelIDs) == 0 {
		return
	}
	alertStore, ok := h.store.(AlertStore)
	if !ok {
		return
	}

	var eventType model.AlertEventType
	summary := errMsg
	switch statusVal {
	case model.RunFailed:
		eventType = model.AlertEventFailed
		if summary == "" {
			summary = "remote job run failed"
		}
	case model.RunTimedOut:
		eventType = model.AlertEventTimedOut
		if summary == "" {
			summary = "remote job run timed out"
		}
	case model.RunSucceeded:
		if !job.AlertOnRecovery {
			return
		}
		prev, err := alertStore.GetPreviousTerminalRun(context.Background(), job.ID, run.ID)
		if err != nil || (prev.Status != model.RunFailed && prev.Status != model.RunTimedOut) {
			return
		}
		eventType = model.AlertEventRecovered
		summary = fmt.Sprintf("recovered after previous %s run", prev.Status)
	default:
		return
	}

	channels, err := alertStore.GetAlertChannelsByIDs(context.Background(), job.AlertChannelIDs)
	if err != nil {
		return
	}
	jobID := job.ID
	runID := run.ID
	for _, ch := range channels {
		if !ch.Enabled {
			continue
		}
		chID := ch.ID
		ev := model.AlertEvent{
			ID:          uuid.New(),
			JobID:       &jobID,
			JobName:     job.Name,
			RunID:       &runID,
			ChannelID:   &chID,
			ChannelName: ch.Name,
			EventType:   eventType,
			Message:     summary,
		}
		if !h.notifier.Allow(job.ID.String(), ch.ID.String(), eventType, finishedAt) {
			ev.Status = model.AlertStatusSuppressed
			ev.ErrorMessage = "suppressed by sliding-window rate limiter"
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			h.metrics.RecordAlert(string(model.AlertStatusSuppressed))
			h.emitRunLog(active, model.LogSystem, fmt.Sprintf("alert suppressed by rate limiter (channel=%q)", ch.Name))
			continue
		}
		rawCfg, err := h.crypto.Decrypt(ch.ConfigCiphertext)
		if err != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = err.Error()
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			h.metrics.RecordAlert(string(model.AlertStatusFailed))
			continue
		}
		var cfg model.AlertChannelConfig
		if err := json.Unmarshal([]byte(rawCfg), &cfg); err != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = err.Error()
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			h.metrics.RecordAlert(string(model.AlertStatusFailed))
			continue
		}
		alertCtx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		sendErr := h.notifier.Send(alertCtx, ch.Kind, cfg, notify.Message{
			EventType: eventType,
			JobID:     job.ID.String(),
			JobName:   job.Name,
			RunID:     run.ID.String(),
			Status:    string(statusVal),
			Summary:   summary,
			Timestamp: finishedAt,
		})
		cancel()
		if sendErr != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = sendErr.Error()
			h.metrics.RecordAlert(string(model.AlertStatusFailed))
		} else {
			ev.Status = model.AlertStatusSent
			h.metrics.RecordAlert(string(model.AlertStatusSent))
		}
		_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
	}
}

func retryBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 6 {
		shift = 6
	}
	return time.Duration(1<<shift) * 5 * time.Second
}
