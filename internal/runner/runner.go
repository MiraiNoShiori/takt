package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type Store interface {
	ClaimPendingRuns(ctx context.Context, workerID string, now time.Time, leaseDuration time.Duration, limit int) ([]model.JobRun, error)
	GetJob(ctx context.Context, id uuid.UUID) (model.Job, error)
	RenewLease(ctx context.Context, runID uuid.UUID, workerID string, leaseUntil time.Time) (bool, error)
	CompleteRun(ctx context.Context, runID uuid.UUID, status model.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error
	CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error)
	AppendRunLog(ctx context.Context, entry model.RunLog) error
}

// SecretStore is optionally implemented by Store to inject encrypted secrets into runs.
type SecretStore interface {
	GetSecretsByNames(ctx context.Context, names []string) ([]model.Secret, error)
}

// AlertStore is optionally implemented by Store to dispatch failure and recovery notifications.
type AlertStore interface {
	GetPreviousTerminalRun(ctx context.Context, jobID, excludeRunID uuid.UUID) (model.JobRun, error)
	GetAlertChannelsByIDs(ctx context.Context, ids []uuid.UUID) ([]model.AlertChannel, error)
	CreateAlertEvent(ctx context.Context, ev model.AlertEvent) (model.AlertEvent, error)
}

type Runner struct {
	store              Store
	dispatcher         *executor.Dispatcher
	broker             logbus.Broker
	crypto             *security.CryptoBox
	notifier           *notify.Dispatcher
	metrics            *telemetry.Metrics
	onPendingEnqueue   func()
	workerID           string
	concurrency        int
	pollInterval       time.Duration
	leaseDuration      time.Duration
	leaseRenewInterval time.Duration
	shutdownGrace      time.Duration
	logger             *slog.Logger

	sem    chan struct{}
	wakeCh chan struct{}
	wg     sync.WaitGroup

	mu       sync.Mutex
	active   map[uuid.UUID]context.CancelFunc
	stopping bool
}

type Options struct {
	WorkerID           string
	Concurrency        int
	PollInterval       time.Duration
	LeaseDuration      time.Duration
	LeaseRenewInterval time.Duration
	ShutdownGrace      time.Duration
	Logger             *slog.Logger
	CryptoBox          *security.CryptoBox
	Notifier           *notify.Dispatcher
	Metrics            *telemetry.Metrics
	OnPendingEnqueue   func()
}

func New(store Store, dispatcher *executor.Dispatcher, broker logbus.Broker, opts Options) *Runner {
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 30 * time.Second
	}
	if opts.LeaseRenewInterval <= 0 {
		opts.LeaseRenewInterval = 10 * time.Second
	}
	if opts.ShutdownGrace <= 0 {
		opts.ShutdownGrace = 15 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.WorkerID == "" {
		opts.WorkerID = "local-worker"
	}

	return &Runner{
		store:              store,
		dispatcher:         dispatcher,
		broker:             broker,
		crypto:             opts.CryptoBox,
		notifier:           opts.Notifier,
		metrics:            opts.Metrics,
		onPendingEnqueue:   opts.OnPendingEnqueue,
		workerID:           opts.WorkerID,
		concurrency:        opts.Concurrency,
		pollInterval:       opts.PollInterval,
		leaseDuration:      opts.LeaseDuration,
		leaseRenewInterval: opts.LeaseRenewInterval,
		shutdownGrace:      opts.ShutdownGrace,
		logger:             opts.Logger,
		sem:                make(chan struct{}, opts.Concurrency),
		wakeCh:             make(chan struct{}, 1),
		active:             make(map[uuid.UUID]context.CancelFunc),
	}
}

// Notify wakes the claim loop immediately when a new run is enqueued.
func (r *Runner) Notify() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

// CancelRun cancels a locally executing run immediately if present.
func (r *Runner) CancelRun(runID uuid.UUID) bool {
	r.mu.Lock()
	cancel, ok := r.active[runID]
	r.mu.Unlock()
	if ok {
		cancel()
	}
	return ok
}

// Run claims and executes runs until ctx is canceled, then drains in-flight runs up to ShutdownGrace.
func (r *Runner) Run(ctx context.Context) {
	baseCtx, cancelAll := context.WithCancel(context.Background())
	defer cancelAll()

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	r.claimAvailable(ctx, baseCtx)

	for {
		select {
		case <-ctx.Done():
			r.drain(cancelAll)
			return
		case <-r.wakeCh:
			r.claimAvailable(ctx, baseCtx)
		case <-ticker.C:
			r.claimAvailable(ctx, baseCtx)
		}
	}
}

func (r *Runner) claimAvailable(pollCtx, baseCtx context.Context) {
	if pollCtx.Err() != nil {
		return
	}

	freeSlots := r.concurrency - len(r.sem)
	if freeSlots <= 0 {
		return
	}

	claimStart := time.Now()
	runs, err := r.store.ClaimPendingRuns(pollCtx, r.workerID, time.Now().UTC(), r.leaseDuration, freeSlots)
	r.metrics.ObserveDBClaim(time.Since(claimStart))
	if err != nil {
		if pollCtx.Err() == nil {
			r.logger.Error("claim pending runs failed", "err", err)
		}
		return
	}

	for _, run := range runs {
		r.sem <- struct{}{}
		r.wg.Add(1)
		go func(run model.JobRun) {
			defer func() {
				<-r.sem
				r.wg.Done()
			}()
			r.executeRun(baseCtx, run)
		}(run)
	}
}

func (r *Runner) executeRun(baseCtx context.Context, run model.JobRun) {
	defer r.broker.CloseRun(run.ID)

	startTime := time.Now().UTC()
	r.metrics.ObserveSchedulerLag(startTime.Sub(run.ScheduledAt))
	r.metrics.AddActiveLocalRuns(1)
	defer r.metrics.AddActiveLocalRuns(-1)

	job, err := r.store.GetJob(baseCtx, run.JobID)
	if err != nil {
		_ = r.store.CompleteRun(context.Background(), run.ID, model.RunFailed, nil, fmt.Sprintf("load job: %v", err), time.Now().UTC())
		r.metrics.RecordRunCompleted("local", string(model.RunFailed), time.Since(startTime))
		return
	}

	timeout := time.Duration(job.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	runCtx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()
	runCtx, tc := telemetry.StartSpan(runCtx)

	r.mu.Lock()
	r.active[run.ID] = cancel
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.active, run.ID)
		r.mu.Unlock()
	}()

	heartbeatDone := make(chan struct{})
	go r.renewLeaseLoop(runCtx, run.ID, heartbeatDone)

	// Resolve encrypted secret placeholders in memory and build a log redactor before execution.
	resolvedJob, secretVals, secretErr := r.resolveSecrets(runCtx, job)
	redactor := security.NewRedactor(secretVals)

	var seq atomic.Int64
	emit := func(stream model.LogStream, content string) {
		safeContent := redactor.Redact(content)
		entry := model.RunLog{
			RunID:     run.ID,
			Seq:       seq.Add(1),
			Stream:    stream,
			Content:   safeContent,
			CreatedAt: time.Now().UTC(),
		}
		if err := r.store.AppendRunLog(context.Background(), entry); err != nil {
			r.logger.Warn("persist run log failed", "run_id", run.ID, "err", err)
		}
		r.broker.Publish(entry)
	}

	emit(model.LogSystem, fmt.Sprintf("started job %q (kind=%s, attempt=%d, trace_id=%s)", job.Name, job.Kind, run.Attempt, tc.TraceID))

	var result executor.Result
	if secretErr != nil {
		emit(model.LogStderr, fmt.Sprintf("secret resolution failed: %v", secretErr))
		result = executor.Result{Status: model.RunFailed, ErrorMessage: secretErr.Error()}
	} else {
		result = r.dispatcher.Execute(runCtx, resolvedJob, emit)
	}
	close(heartbeatDone)

	result.ErrorMessage = redactor.Redact(result.ErrorMessage)
	finishedAt := time.Now().UTC()
	if err := r.store.CompleteRun(context.Background(), run.ID, result.Status, result.ExitCode, result.ErrorMessage, finishedAt); err != nil {
		r.logger.Error("complete run failed", "run_id", run.ID, "err", err)
	}
	r.metrics.RecordRunCompleted("local", string(result.Status), time.Since(startTime))

	willRetry := (result.Status == model.RunFailed || result.Status == model.RunTimedOut) && run.Attempt <= job.MaxRetries
	if willRetry {
		backoff := retryBackoff(run.Attempt)
		emit(model.LogSystem, fmt.Sprintf("scheduling retry attempt %d in %s", run.Attempt+1, backoff))
		_, _, err := r.store.CreateRun(context.Background(), model.JobRun{
			ID:          uuid.New(),
			JobID:       job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: finishedAt.Add(backoff),
			Status:      model.RunPending,
			Attempt:     run.Attempt + 1,
		})
		if err != nil {
			r.logger.Error("schedule retry failed", "run_id", run.ID, "err", err)
		}
		return
	}

	r.maybeDispatchAlerts(job, run, result, finishedAt, emit)

	terminalRun := run
	terminalRun.Status = result.Status
	terminalRun.FinishedAt = &finishedAt
	wakeFn := r.onPendingEnqueue
	if wakeFn == nil {
		wakeFn = r.Notify
	}
	if n := TriggerDownstream(context.Background(), r.store, terminalRun, r.logger, wakeFn); n > 0 {
		emit(model.LogSystem, fmt.Sprintf("triggered %d downstream DAG run(s)", n))
	}
}

func (r *Runner) resolveSecrets(ctx context.Context, job model.Job) (model.Job, []string, error) {
	lookup := func(names []string) (map[string]string, error) {
		secStore, ok := r.store.(SecretStore)
		if !ok {
			return nil, fmt.Errorf("secret store unavailable")
		}
		if r.crypto == nil || !r.crypto.Configured() {
			return nil, security.ErrSecretKeyNotConfigured
		}
		records, err := secStore.GetSecretsByNames(ctx, names)
		if err != nil {
			return nil, fmt.Errorf("load secrets: %w", err)
		}
		values := make(map[string]string, len(records))
		for _, rec := range records {
			plain, err := r.crypto.Decrypt(rec.Ciphertext)
			if err != nil {
				return nil, fmt.Errorf("decrypt secret %q: %w", rec.Name, err)
			}
			values[rec.Name] = plain
		}
		return values, nil
	}
	return executor.ResolveJobSecrets(job, lookup)
}

func (r *Runner) maybeDispatchAlerts(job model.Job, run model.JobRun, result executor.Result, finishedAt time.Time, emit executor.LogFunc) {
	if r.notifier == nil || r.crypto == nil || !r.crypto.Configured() || len(job.AlertChannelIDs) == 0 {
		return
	}
	alertStore, ok := r.store.(AlertStore)
	if !ok {
		return
	}

	var eventType model.AlertEventType
	summary := result.ErrorMessage
	switch result.Status {
	case model.RunFailed:
		eventType = model.AlertEventFailed
		if summary == "" {
			summary = "job run failed"
		}
	case model.RunTimedOut:
		eventType = model.AlertEventTimedOut
		if summary == "" {
			summary = "job run timed out"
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
		r.logger.Warn("load alert channels failed", "job_id", job.ID, "err", err)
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

		if !r.notifier.Allow(job.ID.String(), ch.ID.String(), eventType, finishedAt) {
			ev.Status = model.AlertStatusSuppressed
			ev.ErrorMessage = "suppressed by sliding-window rate limiter"
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			r.metrics.RecordAlert(string(model.AlertStatusSuppressed))
			emit(model.LogSystem, fmt.Sprintf("alert suppressed by rate limiter (channel=%q, event=%s)", ch.Name, eventType))
			continue
		}

		rawCfg, err := r.crypto.Decrypt(ch.ConfigCiphertext)
		if err != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = fmt.Sprintf("decrypt channel config: %v", err)
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			continue
		}
		var cfg model.AlertChannelConfig
		if err := json.Unmarshal([]byte(rawCfg), &cfg); err != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = fmt.Sprintf("decode channel config: %v", err)
			_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
			continue
		}

		alertCtx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		sendErr := r.notifier.Send(alertCtx, ch.Kind, cfg, notify.Message{
			EventType: eventType,
			JobID:     job.ID.String(),
			JobName:   job.Name,
			RunID:     run.ID.String(),
			Status:    string(result.Status),
			Summary:   summary,
			Timestamp: finishedAt,
		})
		cancel()

		if sendErr != nil {
			ev.Status = model.AlertStatusFailed
			ev.ErrorMessage = sendErr.Error()
			r.metrics.RecordAlert(string(model.AlertStatusFailed))
			emit(model.LogSystem, fmt.Sprintf("alert delivery failed (channel=%q): %v", ch.Name, sendErr))
		} else {
			ev.Status = model.AlertStatusSent
			r.metrics.RecordAlert(string(model.AlertStatusSent))
			emit(model.LogSystem, fmt.Sprintf("alert sent (channel=%q, event=%s)", ch.Name, eventType))
		}
		_, _ = alertStore.CreateAlertEvent(context.Background(), ev)
	}
}

func (r *Runner) renewLeaseLoop(ctx context.Context, runID uuid.UUID, done <-chan struct{}) {
	ticker := time.NewTicker(r.leaseRenewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			ok, err := r.store.RenewLease(context.Background(), runID, r.workerID, time.Now().UTC().Add(r.leaseDuration))
			if err != nil {
				r.logger.Warn("renew lease error", "run_id", runID, "err", err)
			} else if !ok {
				r.logger.Warn("lease lost or run canceled externally; stopping execution", "run_id", runID)
				r.CancelRun(runID)
				return
			}
		}
	}
}

func (r *Runner) drain(cancelAll context.CancelFunc) {
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(r.shutdownGrace)
	defer timer.Stop()

	select {
	case <-done:
		return
	case <-timer.C:
		r.logger.Warn("shutdown grace period exceeded; terminating remaining runs", "grace", r.shutdownGrace)
		cancelAll()
		<-done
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
