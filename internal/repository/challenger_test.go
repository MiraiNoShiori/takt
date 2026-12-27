package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

func TestChallenger_WALStoreTruncatedTailLargeSpecsAndRapidCompact(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "challenger.wal")
	dsn := "local://" + walPath

	store, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	ctx := context.Background()

	// 1. Large (>128 KiB) job spec + large (>128 KiB) log entry exceeding 64 KiB scanner limit.
	largeHeaderVal := strings.Repeat("A", 160*1024)
	specBytes, err := json.Marshal(model.HTTPProbeSpec{
		URL:     "https://example.com/hook",
		Method:  "POST",
		Headers: map[string]string{"X-Large": largeHeaderVal},
		Body:    strings.Repeat("B", 160*1024),
	})
	if err != nil {
		t.Fatalf("marshal large spec: %v", err)
	}
	if len(specBytes) <= 256*1024 {
		t.Fatalf("expected >256 KiB spec, got %d", len(specBytes))
	}

	bigJob, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "large-spec-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 30,
		Spec:           specBytes,
		Enabled:        true,
	})
	if err != nil {
		t.Fatalf("CreateJob large spec: %v", err)
	}

	run, created, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       bigJob.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil || !created {
		t.Fatalf("CreateRun: created=%v err=%v", created, err)
	}

	bigLog := strings.Repeat("L", 192*1024)
	if err := store.AppendRunLog(ctx, model.RunLog{
		RunID:     run.ID,
		Seq:       1,
		Stream:    model.LogStdout,
		Content:   bigLog,
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("AppendRunLog >128 KiB: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}

	// Reopen before compaction (must replay >128 KiB job spec and >128 KiB log line).
	reopened, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("reopen large WAL: %v", err)
	}
	gotJob, err := reopened.GetJob(ctx, bigJob.ID)
	if err != nil || len(gotJob.Spec) != len(specBytes) {
		_ = reopened.Close()
		t.Fatalf("large spec mismatch after WAL replay: len=%d want=%d err=%v", len(gotJob.Spec), len(specBytes), err)
	}
	gotLogs, err := reopened.ListRunLogs(ctx, run.ID, 0, 10)
	if err != nil || len(gotLogs) != 1 || len(gotLogs[0].Content) != len(bigLog) {
		_ = reopened.Close()
		t.Fatalf("large log mismatch after WAL replay: logs=%d err=%v", len(gotLogs), err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close after large replay: %v", err)
	}

	// 2. Rapid Compact() + reopen cycles on Windows (15 cycles).
	for i := 0; i < 15; i++ {
		st, err := NewWALStore(dsn)
		if err != nil {
			t.Fatalf("cycle %d open: %v", i, err)
		}
		if err := st.AppendRunLog(ctx, model.RunLog{
			RunID:     run.ID,
			Seq:       int64(i + 2),
			Stream:    model.LogStdout,
			Content:   fmt.Sprintf("cycle-%d", i),
			CreatedAt: time.Now().UTC(),
		}); err != nil {
			_ = st.Close()
			t.Fatalf("cycle %d append: %v", i, err)
		}
		if err := st.Compact(); err != nil {
			_ = st.Close()
			t.Fatalf("cycle %d Compact: %v", i, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("cycle %d Close: %v", i, err)
		}
	}

	// 3. Inject binary garbage / truncated trailing line without newline and verify crash resilience.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open wal to inject garbage tail: %v", err)
	}
	_, _ = f.Write([]byte("\x00\xff\xfe{\"seq\":99999,\"op\":\"put_job\",\"broken\":"))
	_ = f.Close()

	afterCrash, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("reopen after binary garbage tail: %v", err)
	}
	defer afterCrash.Close()

	logsAfterCrash, err := afterCrash.ListRunLogs(ctx, run.ID, 0, 100)
	if err != nil || len(logsAfterCrash) != 16 {
		t.Fatalf("expected 16 logs after 15 compact cycles + crash tail, got %d err=%v", len(logsAfterCrash), err)
	}
}

func TestChallenger_WALStoreAutoCompactThresholdDoesNotDropOp(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "autocompact.wal")
	dsn := "local://" + walPath

	store, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	ctx := context.Background()

	parent, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "seed-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
	})
	if err != nil {
		t.Fatalf("CreateJob seed: %v", err)
	}
	run, _, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       parent.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: time.Now().UTC(),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		t.Fatalf("CreateRun seed: %v", err)
	}

	// Bring opsSinceCompact to defaultCompactInterval - 1 (currently 2 ops recorded).
	for i := 1; i <= defaultCompactInterval-3; i++ {
		if err := store.AppendRunLog(ctx, model.RunLog{
			RunID:     run.ID,
			Seq:       int64(i),
			Stream:    model.LogStdout,
			Content:   "x",
			CreatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("AppendRunLog #%d: %v", i, err)
		}
	}

	// The 5000th operation triggers automatic compactLocked() inside appendWALocked().
	job5000, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "op-5000-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com/5000"}`),
		Enabled:        true,
	})
	if err != nil {
		t.Fatalf("CreateJob 5000th op: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("reopen after auto-compact: %v", err)
	}
	defer reopened.Close()

	if _, err := reopened.GetJob(ctx, job5000.ID); err != nil {
		t.Fatalf("5000th operation (auto-compact boundary) lost on reopen: %v", err)
	}
}

func TestChallenger_WALStoreConcurrentClaimAndDeleteJobRace(t *testing.T) {
	store, err := NewWALStore("local://" + filepath.Join(t.TempDir(), "race.wal"))
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	const numJobs = 12
	jobIDs := make([]uuid.UUID, 0, numJobs)
	for i := 0; i < numJobs; i++ {
		j, err := store.CreateJob(ctx, model.Job{
			ID:             uuid.New(),
			Name:           fmt.Sprintf("race-job-%d", i),
			Kind:           model.JobKindHTTPProbe,
			Schedule:       "@hourly",
			Timezone:       "UTC",
			OverlapPolicy:  model.OverlapQueue,
			TimeoutSeconds: 10,
			Spec:           json.RawMessage(`{"url":"https://example.com"}`),
			Enabled:        true,
		})
		if err != nil {
			t.Fatalf("CreateJob %d: %v", i, err)
		}
		jobIDs = append(jobIDs, j.ID)
		for r := 0; r < 6; r++ {
			_, _, err := store.CreateRun(ctx, model.JobRun{
				ID:          uuid.New(),
				JobID:       j.ID,
				TriggerType: model.TriggerManual,
				ScheduledAt: time.Now().UTC().Add(-time.Second),
				Status:      model.RunPending,
				Attempt:     1,
			})
			if err != nil {
				t.Fatalf("CreateRun: %v", err)
			}
		}
	}

	var wg sync.WaitGroup
	var stop atomic.Bool

	// Claimers
	for w := 0; w < 6; w++ {
		wg.Add(1)
		worker := fmt.Sprintf("claimer-%d", w)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				runs, err := store.ClaimPendingRuns(ctx, worker, time.Now().UTC(), 10*time.Second, 2)
				if err != nil {
					t.Errorf("ClaimPendingRuns: %v", err)
					return
				}
				for _, r := range runs {
					_ = store.AppendRunLog(ctx, model.RunLog{
						RunID:     r.ID,
						Seq:       1,
						Stream:    model.LogStdout,
						Content:   "claimed",
						CreatedAt: time.Now().UTC(),
					})
					_ = store.CompleteRun(ctx, r.ID, model.RunSucceeded, nil, "", time.Now().UTC())
				}
				if len(runs) == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}

	// Deleters
	wg.Add(1)
	go func() {
		defer wg.Done()
		for idx, id := range jobIDs {
			if idx%2 == 0 {
				time.Sleep(2 * time.Millisecond)
				err := store.DeleteJob(ctx, id)
				if err != nil && err != ErrNotFound {
					t.Errorf("DeleteJob(%s): %v", id, err)
				}
			}
		}
	}()

	// Compactor
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			time.Sleep(3 * time.Millisecond)
			if err := store.Compact(); err != nil {
				t.Errorf("Compact: %v", err)
			}
		}
		stop.Store(true)
	}()

	wg.Wait()
}
