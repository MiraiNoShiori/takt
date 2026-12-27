package runner

import (
	"context"
	"log/slog"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

// DAGStore is optionally implemented by Store to query downstream dependent jobs directly.
type DAGStore interface {
	ListDownstreamJobs(ctx context.Context, upstreamJobID uuid.UUID) ([]model.Job, error)
}

type jobLister interface {
	ListJobs(ctx context.Context) ([]model.Job, error)
}

type runCreator interface {
	CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error)
}

// ConditionMatches reports whether a downstream job's trigger_condition matches a parent run's final terminal status.
func ConditionMatches(cond model.TriggerCondition, status model.RunStatus) bool {
	if !status.IsTerminal() || status == model.RunCanceled {
		return false
	}
	switch cond {
	case "", model.TriggerConditionOnSuccess:
		return status == model.RunSucceeded
	case model.TriggerConditionOnFailure:
		return status == model.RunFailed || status == model.RunTimedOut
	case model.TriggerConditionAlways:
		return status == model.RunSucceeded || status == model.RunFailed || status == model.RunTimedOut
	default:
		return false
	}
}

// TriggerDownstream enqueues enabled downstream DAG jobs whose trigger_condition matches run.Status.
// Callers MUST invoke this only once a run reaches its final terminal outcome (never on intermediate retries).
func TriggerDownstream(ctx context.Context, store any, run model.JobRun, logger *slog.Logger, onEnqueued func()) int {
	if !run.Status.IsTerminal() || run.Status == model.RunCanceled {
		return 0
	}
	creator, ok := store.(runCreator)
	if !ok {
		return 0
	}

	var downstream []model.Job
	var err error
	if dagStore, ok := store.(DAGStore); ok {
		downstream, err = dagStore.ListDownstreamJobs(ctx, run.JobID)
	} else if lister, ok := store.(jobLister); ok {
		var all []model.Job
		all, err = lister.ListJobs(ctx)
		if err == nil {
			for _, j := range all {
				for _, dep := range j.DependsOn {
					if dep == run.JobID {
						downstream = append(downstream, j)
						break
					}
				}
			}
		}
	} else {
		return 0
	}

	if err != nil {
		if logger != nil {
			logger.Warn("list downstream dag jobs failed", "job_id", run.JobID, "run_id", run.ID, "err", err)
		}
		return 0
	}

	now := time.Now().UTC()
	parentRunID := run.ID
	enqueued := 0
	for _, dj := range downstream {
		if !dj.Enabled {
			continue
		}
		if !ConditionMatches(dj.TriggerCondition, run.Status) {
			continue
		}
		_, created, err := creator.CreateRun(ctx, model.JobRun{
			ID:          uuid.New(),
			JobID:       dj.ID,
			JobName:     dj.Name,
			ParentRunID: &parentRunID,
			TriggerType: model.TriggerDAG,
			ScheduledAt: now,
			Status:      model.RunPending,
			Attempt:     1,
		})
		if err != nil {
			if logger != nil {
				logger.Error("enqueue downstream dag run failed", "parent_job_id", run.JobID, "downstream_job_id", dj.ID, "err", err)
			}
			continue
		}
		if created {
			enqueued++
		}
	}

	if enqueued > 0 && onEnqueued != nil {
		onEnqueued()
	}
	return enqueued
}
