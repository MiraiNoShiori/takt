package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/notify"
	"github.com/MiraiNoShiori/takt/internal/scheduler"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type Store interface {
	Ping(ctx context.Context) error
	CreateJob(ctx context.Context, job model.Job) (model.Job, error)
	UpdateJob(ctx context.Context, job model.Job) (model.Job, error)
	GetJob(ctx context.Context, id uuid.UUID) (model.Job, error)
	ListJobs(ctx context.Context) ([]model.Job, error)
	DeleteJob(ctx context.Context, id uuid.UUID) error
	CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error)
	GetRun(ctx context.Context, runID uuid.UUID) (model.JobRun, error)
	ListJobRuns(ctx context.Context, jobID uuid.UUID, limit int) ([]model.JobRun, error)
	ListRecentRuns(ctx context.Context, limit int) ([]model.JobRun, error)
	CancelActiveRuns(ctx context.Context, jobID uuid.UUID, reason string) ([]uuid.UUID, error)
	ListRunLogs(ctx context.Context, runID uuid.UUID, afterSeq int64, limit int) ([]model.RunLog, error)

	UpsertSecret(ctx context.Context, sec model.Secret) (model.Secret, error)
	ListSecrets(ctx context.Context) ([]model.Secret, error)
	DeleteSecret(ctx context.Context, id uuid.UUID) error

	CreateAlertChannel(ctx context.Context, ch model.AlertChannel) (model.AlertChannel, error)
	GetAlertChannel(ctx context.Context, id uuid.UUID) (model.AlertChannel, error)
	ListAlertChannels(ctx context.Context) ([]model.AlertChannel, error)
	DeleteAlertChannel(ctx context.Context, id uuid.UUID) error
	CreateAlertEvent(ctx context.Context, ev model.AlertEvent) (model.AlertEvent, error)
	ListAlertEvents(ctx context.Context, limit int) ([]model.AlertEvent, error)
}

type RunnerControl interface {
	Notify()
	CancelRun(runID uuid.UUID) bool
}

// AgentStore is optionally implemented by Store to list connected/known remote agents.
type AgentStore interface {
	ListAgents(ctx context.Context) ([]model.Agent, error)
}

// DAGStore is optionally implemented by Store to query downstream dependent jobs directly.
type DAGStore interface {
	ListDownstreamJobs(ctx context.Context, upstreamJobID uuid.UUID) ([]model.Job, error)
}

type JobDAG struct {
	Job        model.Job   `json:"job"`
	Upstream   []model.Job `json:"upstream"`
	Downstream []model.Job `json:"downstream"`
}

type JobFilter struct {
	Query   string
	Kind    string
	Enabled *bool
}

type CreateJobInput struct {
	Name             string                 `json:"name"`
	Kind             model.JobKind          `json:"kind"`
	Schedule         string                 `json:"schedule"`
	Timezone         string                 `json:"timezone"`
	OverlapPolicy    model.OverlapPolicy    `json:"overlap_policy"`
	TimeoutSeconds   int                    `json:"timeout_seconds"`
	MaxRetries       int                    `json:"max_retries"`
	Spec             json.RawMessage        `json:"spec"`
	Enabled          *bool                  `json:"enabled"`
	AlertChannelIDs  []uuid.UUID            `json:"alert_channel_ids"`
	AlertOnRecovery  *bool                  `json:"alert_on_recovery"`
	TargetLabels     map[string]string      `json:"target_labels"`
	DependsOn        []uuid.UUID            `json:"depends_on"`
	TriggerCondition model.TriggerCondition `json:"trigger_condition"`
}

type UpsertSecretInput struct {
	Name        string `json:"name"`
	Value       string `json:"value"`
	Description string `json:"description"`
}

type CreateAlertChannelInput struct {
	Name    string                   `json:"name"`
	Kind    model.AlertChannelKind   `json:"kind"`
	Config  model.AlertChannelConfig `json:"config"`
	Enabled *bool                    `json:"enabled"`
}

type CronPreviewInput struct {
	Schedule string `json:"schedule"`
	Timezone string `json:"timezone"`
	Count    int    `json:"count"`
}

type CronPreviewResult struct {
	Schedule  string      `json:"schedule"`
	Timezone  string      `json:"timezone"`
	NextTimes []time.Time `json:"next_times"`
}

type Options struct {
	CryptoBox      *security.CryptoBox
	Notifier       *notify.Dispatcher
	LogBusMode     string
	Metrics        *telemetry.Metrics
	GRPCAddr       string
	PprofEnabled   bool
	MetricsEnabled bool
}

type Service struct {
	store          Store
	dispatcher     *executor.Dispatcher
	broker         logbus.Broker
	runner         RunnerControl
	crypto         *security.CryptoBox
	notifier       *notify.Dispatcher
	metrics        *telemetry.Metrics
	logBusMode     string
	grpcAddr       string
	pprofEnabled   bool
	metricsEnabled bool
}

func New(store Store, dispatcher *executor.Dispatcher, broker logbus.Broker, runner RunnerControl, opts ...Options) *Service {
	svc := &Service{
		store:      store,
		dispatcher: dispatcher,
		broker:     broker,
		runner:     runner,
		logBusMode: "memory",
	}
	if len(opts) > 0 {
		svc.crypto = opts[0].CryptoBox
		svc.notifier = opts[0].Notifier
		svc.metrics = opts[0].Metrics
		svc.grpcAddr = opts[0].GRPCAddr
		svc.pprofEnabled = opts[0].PprofEnabled
		svc.metricsEnabled = opts[0].MetricsEnabled
		if opts[0].LogBusMode != "" {
			svc.logBusMode = opts[0].LogBusMode
		}
	}
	return svc
}

func (s *Service) Health(ctx context.Context) error {
	return s.store.Ping(ctx)
}

func (s *Service) ShellEnabled() bool {
	return s.dispatcher.ShellEnabled()
}

func (s *Service) SecretKeyConfigured() bool {
	return s.crypto != nil && s.crypto.Configured()
}

func (s *Service) LogBusMode() string {
	return s.logBusMode
}

func (s *Service) GRPCAddr() string {
	return s.grpcAddr
}

func (s *Service) PprofEnabled() bool {
	return s.pprofEnabled
}

func (s *Service) MetricsEnabled() bool {
	return s.metricsEnabled
}

func (s *Service) MetricsSnapshot() telemetry.SummarySnapshot {
	if s.metrics == nil {
		return telemetry.SummarySnapshot{}
	}
	return s.metrics.Snapshot()
}

func (s *Service) ListAgents(ctx context.Context) ([]model.Agent, error) {
	agStore, ok := s.store.(AgentStore)
	if !ok {
		return []model.Agent{}, nil
	}
	return agStore.ListAgents(ctx)
}

func (s *Service) PreviewCron(in CronPreviewInput) (CronPreviewResult, error) {
	expr, err := scheduler.ParseCron(in.Schedule)
	if err != nil {
		return CronPreviewResult{}, fmt.Errorf("invalid schedule: %w", err)
	}
	tz := strings.TrimSpace(in.Timezone)
	if tz == "" {
		tz = "UTC"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return CronPreviewResult{}, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}
	count := in.Count
	if count <= 0 || count > 20 {
		count = 5
	}
	cursor := time.Now().In(loc)
	times := make([]time.Time, 0, count)
	for i := 0; i < count; i++ {
		next := expr.Next(cursor)
		times = append(times, next)
		cursor = next
	}
	return CronPreviewResult{
		Schedule:  strings.TrimSpace(in.Schedule),
		Timezone:  tz,
		NextTimes: times,
	}, nil
}

func (s *Service) validateAndBuildJob(id uuid.UUID, in CreateJobInput) (model.Job, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.Job{}, fmt.Errorf("name must not be empty")
	}
	if !in.Kind.Valid() {
		return model.Job{}, fmt.Errorf("invalid kind %q (must be http_probe or shell)", in.Kind)
	}

	expr, err := scheduler.ParseCron(in.Schedule)
	if err != nil {
		return model.Job{}, fmt.Errorf("invalid schedule: %w", err)
	}

	tz := strings.TrimSpace(in.Timezone)
	if tz == "" {
		tz = "UTC"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return model.Job{}, fmt.Errorf("invalid timezone %q: %w", tz, err)
	}

	overlap := in.OverlapPolicy
	if overlap == "" {
		overlap = model.OverlapSkip
	}
	if !overlap.Valid() {
		return model.Job{}, fmt.Errorf("invalid overlap_policy %q", overlap)
	}

	timeout := in.TimeoutSeconds
	if timeout == 0 {
		timeout = 30
	}
	if timeout < 1 || timeout > 3600 {
		return model.Job{}, fmt.Errorf("timeout_seconds must be between 1 and 3600")
	}
	if in.MaxRetries < 0 || in.MaxRetries > 10 {
		return model.Job{}, fmt.Errorf("max_retries must be between 0 and 10")
	}

	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	alertOnRecovery := true
	if in.AlertOnRecovery != nil {
		alertOnRecovery = *in.AlertOnRecovery
	}
	alertIDs := in.AlertChannelIDs
	if alertIDs == nil {
		alertIDs = []uuid.UUID{}
	}
	targetLabels := make(map[string]string, len(in.TargetLabels))
	for k, v := range in.TargetLabels {
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" && v == "" {
			continue
		}
		if k == "" || v == "" {
			return model.Job{}, fmt.Errorf("target_labels entries must have both key and value")
		}
		if len(k) > 64 || len(v) > 128 {
			return model.Job{}, fmt.Errorf("target_labels key/value length exceeded")
		}
		targetLabels[k] = v
	}

	trigCond := in.TriggerCondition
	if trigCond == "" {
		trigCond = model.TriggerConditionOnSuccess
	}
	if !trigCond.Valid() {
		return model.Job{}, fmt.Errorf("invalid trigger_condition %q (must be on_success, on_failure, or always)", trigCond)
	}

	seenDeps := make(map[uuid.UUID]struct{}, len(in.DependsOn))
	dependsOn := make([]uuid.UUID, 0, len(in.DependsOn))
	for _, dep := range in.DependsOn {
		if dep == uuid.Nil {
			return model.Job{}, fmt.Errorf("depends_on must not contain nil uuid")
		}
		if _, dup := seenDeps[dep]; dup {
			continue
		}
		seenDeps[dep] = struct{}{}
		dependsOn = append(dependsOn, dep)
	}

	job := model.Job{
		ID:               id,
		Name:             name,
		Kind:             in.Kind,
		Schedule:         strings.TrimSpace(in.Schedule),
		Timezone:         tz,
		OverlapPolicy:    overlap,
		TimeoutSeconds:   timeout,
		MaxRetries:       in.MaxRetries,
		Spec:             in.Spec,
		Enabled:          enabled,
		AlertChannelIDs:  alertIDs,
		AlertOnRecovery:  alertOnRecovery,
		TargetLabels:     targetLabels,
		DependsOn:        dependsOn,
		TriggerCondition: trigCond,
	}
	if err := s.validateJobSpec(job); err != nil {
		return model.Job{}, err
	}

	if enabled {
		next := expr.Next(time.Now().In(loc)).UTC()
		job.NextRunAt = &next
	}
	return job, nil
}

// ValidateDAG verifies that all dependsOn IDs exist, there is no self-dependency, and adding edges introduces no cycles.
func (s *Service) ValidateDAG(ctx context.Context, jobID uuid.UUID, dependsOn []uuid.UUID) error {
	if len(dependsOn) == 0 {
		return nil
	}
	for _, dep := range dependsOn {
		if dep == uuid.Nil {
			return fmt.Errorf("depends_on must not contain nil uuid")
		}
		if dep == jobID {
			return fmt.Errorf("job %s cannot depend on itself", jobID)
		}
	}

	all, err := s.store.ListJobs(ctx)
	if err != nil {
		return fmt.Errorf("load jobs for dag validation: %w", err)
	}
	adj := make(map[uuid.UUID][]uuid.UUID, len(all)+1)
	for _, j := range all {
		adj[j.ID] = j.DependsOn
	}
	for _, dep := range dependsOn {
		if _, ok := adj[dep]; !ok {
			return fmt.Errorf("depends_on references non-existent job %s", dep)
		}
	}
	adj[jobID] = dependsOn

	// DFS cycle detection starting from jobID along depends_on edges.
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[uuid.UUID]int, len(adj))
	var hasCycle func(node uuid.UUID) bool
	hasCycle = func(node uuid.UUID) bool {
		switch state[node] {
		case visiting:
			return true
		case visited:
			return false
		}
		state[node] = visiting
		for _, next := range adj[node] {
			if hasCycle(next) {
				return true
			}
		}
		state[node] = visited
		return false
	}

	if hasCycle(jobID) {
		return fmt.Errorf("dependency cycle detected for job %s", jobID)
	}
	return nil
}

func (s *Service) CreateJob(ctx context.Context, in CreateJobInput) (model.Job, error) {
	job, err := s.validateAndBuildJob(uuid.New(), in)
	if err != nil {
		return model.Job{}, err
	}
	if err := s.ValidateDAG(ctx, job.ID, job.DependsOn); err != nil {
		return model.Job{}, err
	}
	return s.store.CreateJob(ctx, job)
}

func (s *Service) UpdateJob(ctx context.Context, id uuid.UUID, in CreateJobInput) (model.Job, error) {
	if _, err := s.store.GetJob(ctx, id); err != nil {
		return model.Job{}, err
	}
	job, err := s.validateAndBuildJob(id, in)
	if err != nil {
		return model.Job{}, err
	}
	if err := s.ValidateDAG(ctx, job.ID, job.DependsOn); err != nil {
		return model.Job{}, err
	}
	return s.store.UpdateJob(ctx, job)
}

func (s *Service) GetJob(ctx context.Context, id uuid.UUID) (model.Job, error) {
	return s.store.GetJob(ctx, id)
}

func (s *Service) GetJobDAG(ctx context.Context, id uuid.UUID) (JobDAG, error) {
	job, err := s.store.GetJob(ctx, id)
	if err != nil {
		return JobDAG{}, err
	}
	all, err := s.store.ListJobs(ctx)
	if err != nil {
		return JobDAG{}, err
	}
	byID := make(map[uuid.UUID]model.Job, len(all))
	for _, j := range all {
		byID[j.ID] = j
	}
	upstream := make([]model.Job, 0, len(job.DependsOn))
	for _, depID := range job.DependsOn {
		if u, ok := byID[depID]; ok {
			upstream = append(upstream, u)
		}
	}

	var downstream []model.Job
	if dagStore, ok := s.store.(DAGStore); ok {
		downstream, err = dagStore.ListDownstreamJobs(ctx, id)
		if err != nil {
			return JobDAG{}, err
		}
	} else {
		for _, j := range all {
			for _, depID := range j.DependsOn {
				if depID == id {
					downstream = append(downstream, j)
					break
				}
			}
		}
	}
	if downstream == nil {
		downstream = []model.Job{}
	}
	return JobDAG{
		Job:        job,
		Upstream:   upstream,
		Downstream: downstream,
	}, nil
}

func (s *Service) ListJobsFiltered(ctx context.Context, f JobFilter) ([]model.Job, error) {
	jobs, err := s.store.ListJobs(ctx)
	if err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimSpace(f.Query))
	kind := strings.TrimSpace(f.Kind)
	if q == "" && kind == "" && f.Enabled == nil {
		return jobs, nil
	}
	out := make([]model.Job, 0, len(jobs))
	for _, j := range jobs {
		if kind != "" && string(j.Kind) != kind {
			continue
		}
		if f.Enabled != nil && j.Enabled != *f.Enabled {
			continue
		}
		if q != "" {
			if !strings.Contains(strings.ToLower(j.Name), q) &&
				!strings.Contains(strings.ToLower(j.Schedule), q) &&
				!strings.Contains(strings.ToLower(string(j.Kind)), q) {
				continue
			}
		}
		out = append(out, j)
	}
	return out, nil
}

func (s *Service) ListJobs(ctx context.Context) ([]model.Job, error) {
	return s.store.ListJobs(ctx)
}

func (s *Service) DeleteJob(ctx context.Context, id uuid.UUID) error {
	ids, err := s.store.CancelActiveRuns(ctx, id, "job deleted")
	if err == nil && s.runner != nil {
		for _, runID := range ids {
			s.runner.CancelRun(runID)
		}
	}
	return s.store.DeleteJob(ctx, id)
}

func (s *Service) TriggerJob(ctx context.Context, jobID uuid.UUID) (model.JobRun, error) {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return model.JobRun{}, err
	}
	if err := s.validateJobSpec(job); err != nil {
		return model.JobRun{}, err
	}

	run, _, err := s.store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       job.ID,
		JobName:     job.Name,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		return model.JobRun{}, err
	}
	if s.runner != nil {
		s.runner.Notify()
	}
	return run, nil
}

func (s *Service) GetRun(ctx context.Context, runID uuid.UUID) (model.JobRun, error) {
	return s.store.GetRun(ctx, runID)
}

func (s *Service) ListJobRuns(ctx context.Context, jobID uuid.UUID, limit int) ([]model.JobRun, error) {
	return s.store.ListJobRuns(ctx, jobID, limit)
}

func (s *Service) ListRecentRuns(ctx context.Context, limit int) ([]model.JobRun, error) {
	return s.store.ListRecentRuns(ctx, limit)
}

func (s *Service) CancelRun(ctx context.Context, runID uuid.UUID) error {
	run, err := s.store.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if run.Status.IsTerminal() {
		return nil
	}
	if s.runner != nil {
		s.runner.CancelRun(run.ID)
	}
	_, err = s.store.CancelActiveRuns(ctx, run.JobID, "canceled by user")
	return err
}

func (s *Service) ListRunLogs(ctx context.Context, runID uuid.UUID, afterSeq int64, limit int) ([]model.RunLog, error) {
	return s.store.ListRunLogs(ctx, runID, afterSeq, limit)
}

func (s *Service) SubscribeRunLogs(runID uuid.UUID, afterSeq int64) ([]model.RunLog, <-chan model.RunLog, func()) {
	return s.broker.Subscribe(runID, afterSeq)
}

// --- M2 Secrets ---

func (s *Service) UpsertSecret(ctx context.Context, in UpsertSecretInput) (model.Secret, error) {
	if s.crypto == nil || !s.crypto.Configured() {
		return model.Secret{}, security.ErrSecretKeyNotConfigured
	}
	name := strings.TrimSpace(in.Name)
	if err := security.ValidateSecretName(name); err != nil {
		return model.Secret{}, err
	}
	if in.Value == "" {
		return model.Secret{}, fmt.Errorf("secret value must not be empty")
	}
	ciphertext, err := s.crypto.Encrypt(in.Value)
	if err != nil {
		return model.Secret{}, err
	}
	sec, err := s.store.UpsertSecret(ctx, model.Secret{
		ID:          uuid.New(),
		Name:        name,
		Description: strings.TrimSpace(in.Description),
		Ciphertext:  ciphertext,
	})
	if err != nil {
		return model.Secret{}, err
	}
	sec.Ciphertext = ""
	return sec, nil
}

func (s *Service) ListSecrets(ctx context.Context) ([]model.Secret, error) {
	return s.store.ListSecrets(ctx)
}

func (s *Service) DeleteSecret(ctx context.Context, id uuid.UUID) error {
	return s.store.DeleteSecret(ctx, id)
}

// --- M2 Alert Channels & Events ---

func (s *Service) CreateAlertChannel(ctx context.Context, in CreateAlertChannelInput) (model.AlertChannel, error) {
	if s.crypto == nil || !s.crypto.Configured() {
		return model.AlertChannel{}, security.ErrSecretKeyNotConfigured
	}
	if s.notifier == nil {
		return model.AlertChannel{}, fmt.Errorf("alert notifier is not configured")
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return model.AlertChannel{}, fmt.Errorf("alert channel name must not be empty")
	}
	if err := s.notifier.ValidateConfig(in.Kind, in.Config); err != nil {
		return model.AlertChannel{}, err
	}
	rawCfg, err := json.Marshal(in.Config)
	if err != nil {
		return model.AlertChannel{}, err
	}
	ciphertext, err := s.crypto.Encrypt(string(rawCfg))
	if err != nil {
		return model.AlertChannel{}, err
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	ch, err := s.store.CreateAlertChannel(ctx, model.AlertChannel{
		ID:               uuid.New(),
		Name:             name,
		Kind:             in.Kind,
		ConfigCiphertext: ciphertext,
		Enabled:          enabled,
	})
	if err != nil {
		return model.AlertChannel{}, err
	}
	ch.TargetHint = notify.TargetHint(ch.Kind, in.Config)
	ch.ConfigCiphertext = ""
	return ch, nil
}

func (s *Service) ListAlertChannels(ctx context.Context) ([]model.AlertChannel, error) {
	channels, err := s.store.ListAlertChannels(ctx)
	if err != nil {
		return nil, err
	}
	for i := range channels {
		if s.crypto != nil && s.crypto.Configured() && channels[i].ConfigCiphertext != "" {
			if raw, err := s.crypto.Decrypt(channels[i].ConfigCiphertext); err == nil {
				var cfg model.AlertChannelConfig
				if json.Unmarshal([]byte(raw), &cfg) == nil {
					channels[i].TargetHint = notify.TargetHint(channels[i].Kind, cfg)
				}
			}
		}
		channels[i].ConfigCiphertext = ""
	}
	return channels, nil
}

func (s *Service) DeleteAlertChannel(ctx context.Context, id uuid.UUID) error {
	return s.store.DeleteAlertChannel(ctx, id)
}

func (s *Service) TestAlertChannel(ctx context.Context, id uuid.UUID) (model.AlertEvent, error) {
	if s.crypto == nil || !s.crypto.Configured() {
		return model.AlertEvent{}, security.ErrSecretKeyNotConfigured
	}
	if s.notifier == nil {
		return model.AlertEvent{}, fmt.Errorf("alert notifier is not configured")
	}
	ch, err := s.store.GetAlertChannel(ctx, id)
	if err != nil {
		return model.AlertEvent{}, err
	}
	rawCfg, err := s.crypto.Decrypt(ch.ConfigCiphertext)
	if err != nil {
		return model.AlertEvent{}, fmt.Errorf("decrypt channel config: %w", err)
	}
	var cfg model.AlertChannelConfig
	if err := json.Unmarshal([]byte(rawCfg), &cfg); err != nil {
		return model.AlertEvent{}, fmt.Errorf("decode channel config: %w", err)
	}

	now := time.Now().UTC()
	sendErr := s.notifier.Send(ctx, ch.Kind, cfg, notify.Message{
		EventType: model.AlertEventTest,
		JobName:   "takt-channel-test",
		Status:    "test",
		Summary:   fmt.Sprintf("Test notification from Takt channel %q", ch.Name),
		Timestamp: now,
	})
	chID := ch.ID
	ev := model.AlertEvent{
		ID:          uuid.New(),
		JobName:     "takt-channel-test",
		ChannelID:   &chID,
		ChannelName: ch.Name,
		EventType:   model.AlertEventTest,
		Status:      model.AlertStatusSent,
		Message:     "Test notification dispatched",
	}
	if sendErr != nil {
		ev.Status = model.AlertStatusFailed
		ev.ErrorMessage = sendErr.Error()
	}
	saved, saveErr := s.store.CreateAlertEvent(ctx, ev)
	if saveErr == nil {
		ev = saved
	}
	if sendErr != nil {
		return ev, sendErr
	}
	return ev, nil
}

func (s *Service) ListAlertEvents(ctx context.Context, limit int) ([]model.AlertEvent, error) {
	return s.store.ListAlertEvents(ctx, limit)
}

func (s *Service) validateJobSpec(job model.Job) error {
	// Remote-routed shell jobs are validated for syntax here while the target agent enforces its own TAKT_ENABLE_SHELL gate.
	if job.Kind == model.JobKindShell && len(job.TargetLabels) > 0 {
		spec, err := job.DecodeShellSpec()
		if err != nil {
			return err
		}
		if strings.TrimSpace(spec.Command) == "" {
			return fmt.Errorf("shell.command must not be empty")
		}
		return nil
	}
	return s.dispatcher.ValidateJob(job)
}
