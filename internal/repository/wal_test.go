package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

func TestWALStore_ReplayCompactLargeLineAndCrashTail(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "takt.wal")
	dsn := "local://" + walPath

	store, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	ctx := context.Background()

	now := time.Now().UTC().Truncate(time.Second)
	parent, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "wal-parent",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "*/5 * * * *",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 15,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
		NextRunAt:      &now,
	})
	if err != nil {
		t.Fatalf("CreateJob parent: %v", err)
	}

	child, err := store.CreateJob(ctx, model.Job{
		ID:               uuid.New(),
		Name:             "wal-child",
		Kind:             model.JobKindHTTPProbe,
		Schedule:         "@hourly",
		Timezone:         "UTC",
		OverlapPolicy:    model.OverlapSkip,
		TimeoutSeconds:   15,
		Spec:             json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:          true,
		DependsOn:        []uuid.UUID{parent.ID},
		TriggerCondition: model.TriggerConditionOnSuccess,
	})
	if err != nil {
		t.Fatalf("CreateJob child: %v", err)
	}

	// Schedule slot idempotency.
	slot := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	run1, created, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       parent.ID,
		TriggerType: model.TriggerSchedule,
		ScheduledAt: slot,
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil || !created {
		t.Fatalf("first CreateRun: created=%v err=%v", created, err)
	}
	_, created2, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       parent.ID,
		TriggerType: model.TriggerSchedule,
		ScheduledAt: slot,
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil || created2 {
		t.Fatalf("expected duplicate schedule slot ignored, got created=%v err=%v", created2, err)
	}

	// Append a >64 KiB log line to verify WAL replay buffer >= 4 MiB.
	bigContent := strings.Repeat("X", 128*1024)
	if err := store.AppendRunLog(ctx, model.RunLog{
		RunID:     run1.ID,
		Seq:       1,
		Stream:    model.LogStdout,
		Content:   bigContent,
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("AppendRunLog >64KiB: %v", err)
	}

	// Compact while active handle is open (must flush+close+rename+reopen cleanly on Windows).
	if err := store.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// Write a secret & alert after compaction, then close.
	if _, err := store.UpsertSecret(ctx, model.Secret{
		Name:       "API_KEY",
		Ciphertext: "v1:cipher",
	}); err != nil {
		t.Fatalf("UpsertSecret: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate an unclean crash leaving a truncated trailing line in the WAL file.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open wal to inject corrupt tail: %v", err)
	}
	_, _ = f.WriteString(`{"seq":9999,"op":"put_job","job":{"name":"partial`)
	_ = f.Close()

	// Reopen and verify snapshot + WAL replay + corrupt tail tolerance + large log preservation.
	reopened, err := NewWALStore(dsn)
	if err != nil {
		t.Fatalf("reopen WALStore after crash tail: %v", err)
	}
	defer reopened.Close()

	gotParent, err := reopened.GetJob(ctx, parent.ID)
	if err != nil || gotParent.Name != "wal-parent" {
		t.Fatalf("GetJob parent after reopen: %+v err=%v", gotParent, err)
	}
	downstream, err := reopened.ListDownstreamJobs(ctx, parent.ID)
	if err != nil || len(downstream) != 1 || downstream[0].ID != child.ID {
		t.Fatalf("ListDownstreamJobs after reopen: %+v err=%v", downstream, err)
	}
	logs, err := reopened.ListRunLogs(ctx, run1.ID, 0, 10)
	if err != nil || len(logs) != 1 || len(logs[0].Content) != len(bigContent) {
		t.Fatalf("ListRunLogs large line after reopen: len=%d err=%v", len(logs), err)
	}
	secs, err := reopened.ListSecrets(ctx)
	if err != nil || len(secs) != 1 || secs[0].Name != "API_KEY" || secs[0].Ciphertext != "" {
		t.Fatalf("ListSecrets after reopen: %+v err=%v", secs, err)
	}
}

func TestWALStore_ConcurrentClaimsAgentMatchingAndDeleteCascade(t *testing.T) {
	store, err := NewWALStore("local://" + filepath.Join(t.TempDir(), "concurrent.wal"))
	if err != nil {
		t.Fatalf("NewWALStore: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	now := time.Now().UTC()
	localJob, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "local-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
	})
	if err != nil {
		t.Fatalf("CreateJob local: %v", err)
	}
	remoteJob, err := store.CreateJob(ctx, model.Job{
		ID:               uuid.New(),
		Name:             "remote-shell-job",
		Kind:             model.JobKindShell,
		Schedule:         "@hourly",
		Timezone:         "UTC",
		OverlapPolicy:    model.OverlapQueue,
		TimeoutSeconds:   10,
		Spec:             json.RawMessage(`{"command":"echo ok"}`),
		Enabled:          true,
		TargetLabels:     map[string]string{"env": "prod"},
		DependsOn:        []uuid.UUID{localJob.ID},
		TriggerCondition: model.TriggerConditionAlways,
	})
	if err != nil {
		t.Fatalf("CreateJob remote: %v", err)
	}

	const totalLocal = 24
	for i := 0; i < totalLocal; i++ {
		_, _, err := store.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       localJob.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: now.Add(-time.Second),
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil {
			t.Fatalf("seed local run: %v", err)
		}
	}
	remoteRun, _, err := store.CreateRun(ctx, model.JobRun{
		ID:          uuid.New(),
		JobID:       remoteJob.ID,
		TriggerType: model.TriggerManual,
		ScheduledAt: now.Add(-time.Second),
		Status:      model.RunPending,
		Attempt:     1,
	})
	if err != nil {
		t.Fatalf("seed remote run: %v", err)
	}

	// Concurrent local workers must claim each local run once and ignore remoteJob.
	var mu sync.Mutex
	claimed := make(map[uuid.UUID]string)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		name := fmt.Sprintf("w-%d", w)
		go func(worker string) {
			defer wg.Done()
			for {
				runs, err := store.ClaimPendingRuns(ctx, worker, time.Now().UTC(), 10*time.Second, 2)
				if err != nil {
					t.Errorf("ClaimPendingRuns: %v", err)
					return
				}
				if len(runs) == 0 {
					return
				}
				mu.Lock()
				for _, r := range runs {
					if r.JobID == remoteJob.ID {
						t.Errorf("local runner claimed remote job run %s", r.ID)
					}
					if prev, dup := claimed[r.ID]; dup {
						t.Errorf("run %s claimed twice: %s and %s", r.ID, prev, worker)
					}
					claimed[r.ID] = worker
				}
				mu.Unlock()
			}
		}(name)
	}
	wg.Wait()
	if len(claimed) != totalLocal {
		t.Fatalf("expected %d unique local claims, got %d", totalLocal, len(claimed))
	}

	// Agent without shellEnabled cannot claim remoteJob.
	none, err := store.ClaimPendingRunsForAgent(ctx, "agent:no-shell", map[string]string{"env": "prod"}, false, time.Now().UTC(), 10*time.Second, 5)
	if err != nil || len(none) != 0 {
		t.Fatalf("expected 0 claims without shellEnabled, got %d err=%v", len(none), err)
	}
	// Agent with shellEnabled + matching labels claims remoteRun.
	gotRemote, err := store.ClaimPendingRunsForAgent(ctx, "agent:with-shell", map[string]string{"env": "prod"}, true, time.Now().UTC(), 10*time.Second, 5)
	if err != nil || len(gotRemote) != 1 || gotRemote[0].ID != remoteRun.ID {
		t.Fatalf("expected remoteRun claimed, got %+v err=%v", gotRemote, err)
	}

	// Reap expired lease.
	reaped, err := store.ReapExpiredLeases(ctx, time.Now().UTC().Add(20*time.Second))
	if err != nil || reaped != int64(totalLocal+1) {
		t.Fatalf("expected %d reaped leases, got %d err=%v", totalLocal+1, reaped, err)
	}

	// Alert event linked to localJob + DeleteJob cascade check.
	var firstLocalRunID uuid.UUID
	for id := range claimed {
		firstLocalRunID = id
		break
	}
	_ = store.AppendRunLog(ctx, model.RunLog{RunID: firstLocalRunID, Seq: 1, Stream: model.LogSystem, Content: "log", CreatedAt: now})
	_, _ = store.CreateAlertEvent(ctx, model.AlertEvent{
		ID:        uuid.New(),
		JobID:     &localJob.ID,
		JobName:   localJob.Name,
		RunID:     &firstLocalRunID,
		EventType: model.AlertEventFailed,
		Status:    model.AlertStatusSent,
	})

	if err := store.DeleteJob(ctx, localJob.ID); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	if _, err := store.GetRun(ctx, firstLocalRunID); err != ErrNotFound {
		t.Fatalf("expected cascaded job run deleted, got err=%v", err)
	}
	if logs, _ := store.ListRunLogs(ctx, firstLocalRunID, 0, 10); len(logs) != 0 {
		t.Fatalf("expected cascaded run logs deleted, got %d", len(logs))
	}
	events, _ := store.ListAlertEvents(ctx, 10)
	if len(events) != 1 || events[0].JobID != nil || events[0].RunID != nil {
		t.Fatalf("expected alert_event job_id/run_id nullified on DeleteJob, got %+v", events)
	}
	updatedRemote, err := store.GetJob(ctx, remoteJob.ID)
	if err != nil || len(updatedRemote.DependsOn) != 0 {
		t.Fatalf("expected deleted parent pruned from downstream depends_on, got %+v err=%v", updatedRemote.DependsOn, err)
	}
}

func BenchmarkWALStoreClaim(b *testing.B) {
	store, err := NewWALStore("local://" + filepath.Join(b.TempDir(), "bench.wal"))
	if err != nil {
		b.Fatalf("NewWALStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	now := time.Now().UTC()
	job, err := store.CreateJob(ctx, model.Job{
		ID:             uuid.New(),
		Name:           "bench-wal-job",
		Kind:           model.JobKindHTTPProbe,
		Schedule:       "@hourly",
		Timezone:       "UTC",
		OverlapPolicy:  model.OverlapQueue,
		TimeoutSeconds: 10,
		Spec:           json.RawMessage(`{"url":"https://example.com"}`),
		Enabled:        true,
	})
	if err != nil {
		b.Fatalf("CreateJob: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run, _, err := store.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       job.ID,
			TriggerType: model.TriggerManual,
			ScheduledAt: now,
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil {
			b.Fatalf("CreateRun: %v", err)
		}
		claimed, err := store.ClaimPendingRuns(ctx, "bench-w", now.Add(time.Second), 10*time.Second, 1)
		if err != nil || len(claimed) != 1 {
			b.Fatalf("ClaimPendingRuns: len=%d err=%v", len(claimed), err)
		}
		if err := store.CompleteRun(ctx, run.ID, model.RunSucceeded, nil, "", now.Add(2*time.Second)); err != nil {
			b.Fatalf("CompleteRun: %v", err)
		}
	}
}
