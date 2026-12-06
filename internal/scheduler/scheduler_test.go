package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

type fakeSchedulerStore struct {
	jobs           []model.Job
	hasActive      map[uuid.UUID]bool
	activeRunIDs   map[uuid.UUID][]uuid.UUID
	createdRuns    []model.JobRun
	reapedCalled   int
	nextRunUpdates int
}

func (f *fakeSchedulerStore) ListDueJobs(_ context.Context, _ time.Time, _ int) ([]model.Job, error) {
	return f.jobs, nil
}

func (f *fakeSchedulerStore) UpdateJobNextRun(_ context.Context, _ uuid.UUID, _, _ time.Time) (bool, error) {
	f.nextRunUpdates++
	return true, nil
}

func (f *fakeSchedulerStore) HasActiveRun(_ context.Context, jobID uuid.UUID) (bool, error) {
	return f.hasActive[jobID], nil
}

func (f *fakeSchedulerStore) CancelActiveRuns(_ context.Context, jobID uuid.UUID, _ string) ([]uuid.UUID, error) {
	return f.activeRunIDs[jobID], nil
}

func (f *fakeSchedulerStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	f.createdRuns = append(f.createdRuns, run)
	return run, true, nil
}

func (f *fakeSchedulerStore) ReapExpiredLeases(_ context.Context, _ time.Time) (int64, error) {
	f.reapedCalled++
	return 1, nil
}

func TestScheduler_OverlapPolicies(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	due := now.Add(-time.Second)

	skipJobID := uuid.New()
	queueJobID := uuid.New()
	replaceJobID := uuid.New()
	runningReplaceID := uuid.New()

	store := &fakeSchedulerStore{
		jobs: []model.Job{
			{ID: skipJobID, Name: "skip-job", Schedule: "*/5 * * * *", Timezone: "UTC", OverlapPolicy: model.OverlapSkip, NextRunAt: &due},
			{ID: queueJobID, Name: "queue-job", Schedule: "*/5 * * * *", Timezone: "UTC", OverlapPolicy: model.OverlapQueue, NextRunAt: &due},
			{ID: replaceJobID, Name: "replace-job", Schedule: "*/5 * * * *", Timezone: "UTC", OverlapPolicy: model.OverlapReplace, NextRunAt: &due},
		},
		hasActive: map[uuid.UUID]bool{
			skipJobID:  true,
			queueJobID: true,
		},
		activeRunIDs: map[uuid.UUID][]uuid.UUID{
			replaceJobID: {runningReplaceID},
		},
	}

	var enqueuedNotified bool
	var canceled []uuid.UUID

	sched := New(store, time.Second, nil, func() { enqueuedNotified = true }, func(id uuid.UUID) {
		canceled = append(canceled, id)
	})
	sched.nowFunc = func() time.Time { return now }
	sched.Tick(context.Background())

	if store.reapedCalled != 1 {
		t.Fatalf("expected ReapExpiredLeases to run once, got %d", store.reapedCalled)
	}
	if !enqueuedNotified {
		t.Fatal("expected onEnqueued callback to be triggered")
	}
	if len(canceled) != 1 || canceled[0] != runningReplaceID {
		t.Fatalf("expected replace policy to cancel %s, got %+v", runningReplaceID, canceled)
	}
	if len(store.createdRuns) != 2 {
		t.Fatalf("expected 2 created runs (queue + replace, skip omitted), got %d", len(store.createdRuns))
	}
}
