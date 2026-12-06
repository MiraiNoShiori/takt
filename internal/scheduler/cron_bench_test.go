package scheduler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

func BenchmarkParseCron(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseCron("*/5 9-18 * * 1-5"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCronNext(b *testing.B) {
	expr, err := ParseCron("*/5 9-18 * * 1-5")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Date(2026, 12, 6, 8, 57, 0, 0, time.UTC)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = expr.Next(base)
	}
}

type noopBenchStore struct {
	jobs []model.Job
}

func (n *noopBenchStore) ListDueJobs(_ context.Context, _ time.Time, _ int) ([]model.Job, error) {
	return n.jobs, nil
}
func (n *noopBenchStore) UpdateJobNextRun(_ context.Context, _ uuid.UUID, _, _ time.Time) (bool, error) {
	return true, nil
}
func (n *noopBenchStore) HasActiveRun(_ context.Context, _ uuid.UUID) (bool, error) {
	return false, nil
}
func (n *noopBenchStore) CancelActiveRuns(_ context.Context, _ uuid.UUID, _ string) ([]uuid.UUID, error) {
	return nil, nil
}
func (n *noopBenchStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	return run, true, nil
}
func (n *noopBenchStore) ReapExpiredLeases(_ context.Context, _ time.Time) (int64, error) {
	return 0, nil
}

func BenchmarkSchedulerTick100DueJobs(b *testing.B) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	jobs := make([]model.Job, 100)
	for i := range jobs {
		due := now
		jobs[i] = model.Job{
			ID:            uuid.New(),
			Name:          "bench-job",
			Kind:          model.JobKindHTTPProbe,
			Schedule:      "*/5 * * * *",
			Timezone:      "UTC",
			OverlapPolicy: model.OverlapSkip,
			Spec:          json.RawMessage(`{"url":"https://example.com"}`),
			Enabled:       true,
			NextRunAt:     &due,
		}
	}
	store := &noopBenchStore{jobs: jobs}
	sched := New(store, time.Second, nil, nil, nil)
	sched.nowFunc = func() time.Time { return now }

	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sched.Tick(ctx)
	}
}
