package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type Store interface {
	ListDueJobs(ctx context.Context, now time.Time, limit int) ([]model.Job, error)
	UpdateJobNextRun(ctx context.Context, jobID uuid.UUID, prevNextRun, newNextRun time.Time) (bool, error)
	HasActiveRun(ctx context.Context, jobID uuid.UUID) (bool, error)
	CancelActiveRuns(ctx context.Context, jobID uuid.UUID, reason string) ([]uuid.UUID, error)
	CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error)
	ReapExpiredLeases(ctx context.Context, now time.Time) (int64, error)
}

type Scheduler struct {
	store      Store
	tick       time.Duration
	logger     *slog.Logger
	metrics    *telemetry.Metrics
	nowFunc    func() time.Time
	onEnqueued func()
	onCancel   func(runID uuid.UUID)

	cacheMu   sync.RWMutex
	cronCache map[string]CronExpr
	locCache  map[string]*time.Location
}

const maxSchedulerCacheEntries = 4096

func (s *Scheduler) SetMetrics(m *telemetry.Metrics) {
	s.metrics = m
}

func New(store Store, tick time.Duration, logger *slog.Logger, onEnqueued func(), onCancel func(uuid.UUID)) *Scheduler {
	if tick <= 0 {
		tick = time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		store:      store,
		tick:       tick,
		logger:     logger,
		nowFunc:    func() time.Time { return time.Now().UTC() },
		onEnqueued: onEnqueued,
		onCancel:   onCancel,
		cronCache:  make(map[string]CronExpr, 64),
		locCache:   make(map[string]*time.Location, 16),
	}
}

func (s *Scheduler) parseCronCached(spec string) (CronExpr, error) {
	s.cacheMu.RLock()
	expr, ok := s.cronCache[spec]
	s.cacheMu.RUnlock()
	if ok {
		return expr, nil
	}
	parsed, err := ParseCron(spec)
	if err != nil {
		return CronExpr{}, err
	}
	s.cacheMu.Lock()
	if len(s.cronCache) >= maxSchedulerCacheEntries {
		clear(s.cronCache)
	}
	s.cronCache[spec] = parsed
	s.cacheMu.Unlock()
	return parsed, nil
}

func (s *Scheduler) loadLocationCached(tz string) *time.Location {
	if tz == "" || tz == "UTC" {
		return time.UTC
	}
	s.cacheMu.RLock()
	loc, ok := s.locCache[tz]
	s.cacheMu.RUnlock()
	if ok {
		return loc
	}
	loaded, err := time.LoadLocation(tz)
	if err != nil {
		return time.UTC
	}
	s.cacheMu.Lock()
	if len(s.locCache) >= 256 {
		clear(s.locCache)
	}
	s.locCache[tz] = loaded
	s.cacheMu.Unlock()
	return loaded
}

func (s *Scheduler) Run(ctx context.Context) {
	ticker := time.NewTicker(s.tick)
	defer ticker.Stop()

	s.Tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Tick(ctx)
		}
	}
}

// Tick executes one scheduling pass: reap expired leases, then enqueue due jobs respecting overlap policy.
func (s *Scheduler) Tick(ctx context.Context) {
	now := s.nowFunc()
	s.metrics.IncSchedulerTick()

	if reaped, err := s.store.ReapExpiredLeases(ctx, now); err != nil {
		s.logger.Error("reap expired leases failed", "err", err)
	} else if reaped > 0 {
		s.metrics.AddLeasesReaped(reaped)
		s.logger.Warn("reaped expired running leases", "count", reaped)
	}

	dueJobs, err := s.store.ListDueJobs(ctx, now, 100)
	if err != nil {
		s.logger.Error("list due jobs failed", "err", err)
		return
	}

	enqueuedCount := 0
	for _, job := range dueJobs {
		if job.NextRunAt == nil {
			continue
		}
		created, err := s.dispatchJob(ctx, job, now)
		if err != nil {
			s.logger.Error("dispatch due job failed", "job_id", job.ID, "name", job.Name, "err", err)
			continue
		}
		if created {
			enqueuedCount++
		}
	}

	if enqueuedCount > 0 {
		s.metrics.AddRunsEnqueued(enqueuedCount)
		if s.onEnqueued != nil {
			s.onEnqueued()
		}
	}
}

func (s *Scheduler) dispatchJob(ctx context.Context, job model.Job, now time.Time) (bool, error) {
	expr, err := s.parseCronCached(job.Schedule)
	if err != nil {
		return false, err
	}
	loc := s.loadLocationCached(job.Timezone)

	dueAt := job.NextRunAt.UTC()
	nextRun := expr.Next(dueAt.In(loc)).UTC()
	// Avoid firing a backlog storm after downtime; jump forward to the next future slot.
	if !nextRun.After(now) {
		nextRun = expr.Next(now.In(loc)).UTC()
	}

	advanced, err := s.store.UpdateJobNextRun(ctx, job.ID, dueAt, nextRun)
	if err != nil {
		return false, err
	}
	if !advanced {
		return false, nil
	}

	switch job.OverlapPolicy {
	case model.OverlapSkip:
		active, err := s.store.HasActiveRun(ctx, job.ID)
		if err != nil {
			return false, err
		}
		if active {
			s.logger.Info("skipped overlapping scheduled run", "job_id", job.ID, "scheduled_at", dueAt)
			return false, nil
		}
	case model.OverlapReplace:
		canceledIDs, err := s.store.CancelActiveRuns(ctx, job.ID, "replaced by new scheduled run")
		if err != nil {
			return false, err
		}
		if s.onCancel != nil {
			for _, id := range canceledIDs {
				s.onCancel(id)
			}
		}
	case model.OverlapQueue:
		// Always enqueue.
	}

	_, created, err := s.store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       job.ID,
		TriggerType: model.TriggerSchedule,
		ScheduledAt: dueAt,
		Status:      model.RunPending,
		Attempt:     1,
	})
	return created, err
}
