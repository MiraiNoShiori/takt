package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound = errors.New("record not found")
	ErrConflict = errors.New("record conflict")
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func marshalUUIDs(ids []uuid.UUID) ([]byte, error) {
	if ids == nil {
		ids = []uuid.UUID{}
	}
	return json.Marshal(ids)
}

func unmarshalUUIDs(raw []byte) ([]uuid.UUID, error) {
	if len(raw) == 0 {
		return []uuid.UUID{}, nil
	}
	var ids []uuid.UUID
	if err := json.Unmarshal(raw, &ids); err != nil {
		return nil, err
	}
	if ids == nil {
		ids = []uuid.UUID{}
	}
	return ids, nil
}

func marshalLabels(labels map[string]string) ([]byte, error) {
	if labels == nil {
		labels = map[string]string{}
	}
	return json.Marshal(labels)
}

func unmarshalLabels(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return map[string]string{}, nil
	}
	var labels map[string]string
	if err := json.Unmarshal(raw, &labels); err != nil {
		return nil, err
	}
	if labels == nil {
		labels = map[string]string{}
	}
	return labels, nil
}

func (s *PostgresStore) CreateJob(ctx context.Context, job model.Job) (model.Job, error) {
	if job.ID == uuid.Nil {
		job.ID = uuid.New()
	}
	if job.AlertChannelIDs == nil {
		job.AlertChannelIDs = []uuid.UUID{}
	}
	if job.TargetLabels == nil {
		job.TargetLabels = map[string]string{}
	}
	if job.DependsOn == nil {
		job.DependsOn = []uuid.UUID{}
	}
	if job.TriggerCondition == "" {
		job.TriggerCondition = model.TriggerConditionOnSuccess
	}
	alertIDsJSON, err := marshalUUIDs(job.AlertChannelIDs)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal alert_channel_ids: %w", err)
	}
	targetLabelsJSON, err := marshalLabels(job.TargetLabels)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal target_labels: %w", err)
	}
	dependsOnJSON, err := marshalUUIDs(job.DependsOn)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal depends_on: %w", err)
	}
	err = s.pool.QueryRow(ctx, `
		INSERT INTO jobs (
			id, name, kind, schedule, timezone, overlap_policy,
			timeout_seconds, max_retries, spec, enabled,
			alert_channel_ids, alert_on_recovery, target_labels,
			depends_on, trigger_condition, next_run_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		RETURNING created_at, updated_at
	`,
		job.ID, job.Name, job.Kind, job.Schedule, job.Timezone, job.OverlapPolicy,
		job.TimeoutSeconds, job.MaxRetries, job.Spec, job.Enabled,
		alertIDsJSON, job.AlertOnRecovery, targetLabelsJSON,
		dependsOnJSON, string(job.TriggerCondition), job.NextRunAt,
	).Scan(&job.CreatedAt, &job.UpdatedAt)
	if err != nil {
		return model.Job{}, fmt.Errorf("insert job: %w", err)
	}
	return job, nil
}

func (s *PostgresStore) UpdateJob(ctx context.Context, job model.Job) (model.Job, error) {
	if job.AlertChannelIDs == nil {
		job.AlertChannelIDs = []uuid.UUID{}
	}
	if job.TargetLabels == nil {
		job.TargetLabels = map[string]string{}
	}
	if job.DependsOn == nil {
		job.DependsOn = []uuid.UUID{}
	}
	if job.TriggerCondition == "" {
		job.TriggerCondition = model.TriggerConditionOnSuccess
	}
	alertIDsJSON, err := marshalUUIDs(job.AlertChannelIDs)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal alert_channel_ids: %w", err)
	}
	targetLabelsJSON, err := marshalLabels(job.TargetLabels)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal target_labels: %w", err)
	}
	dependsOnJSON, err := marshalUUIDs(job.DependsOn)
	if err != nil {
		return model.Job{}, fmt.Errorf("marshal depends_on: %w", err)
	}
	err = s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET name = $2,
		    kind = $3,
		    schedule = $4,
		    timezone = $5,
		    overlap_policy = $6,
		    timeout_seconds = $7,
		    max_retries = $8,
		    spec = $9,
		    enabled = $10,
		    alert_channel_ids = $11,
		    alert_on_recovery = $12,
		    target_labels = $13,
		    depends_on = $14,
		    trigger_condition = $15,
		    next_run_at = $16,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING created_at, updated_at
	`,
		job.ID, job.Name, job.Kind, job.Schedule, job.Timezone, job.OverlapPolicy,
		job.TimeoutSeconds, job.MaxRetries, job.Spec, job.Enabled,
		alertIDsJSON, job.AlertOnRecovery, targetLabelsJSON,
		dependsOnJSON, string(job.TriggerCondition), job.NextRunAt,
	).Scan(&job.CreatedAt, &job.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Job{}, ErrNotFound
	}
	if err != nil {
		return model.Job{}, fmt.Errorf("update job: %w", err)
	}
	return job, nil
}

func (s *PostgresStore) GetJob(ctx context.Context, id uuid.UUID) (model.Job, error) {
	var job model.Job
	var alertIDsRaw, targetLabelsRaw, dependsOnRaw []byte
	var trigCond string
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, kind, schedule, timezone, overlap_policy,
		       timeout_seconds, max_retries, spec, enabled,
		       alert_channel_ids, alert_on_recovery, target_labels,
		       depends_on, trigger_condition, next_run_at,
		       created_at, updated_at
		FROM jobs
		WHERE id = $1
	`, id).Scan(
		&job.ID, &job.Name, &job.Kind, &job.Schedule, &job.Timezone, &job.OverlapPolicy,
		&job.TimeoutSeconds, &job.MaxRetries, &job.Spec, &job.Enabled,
		&alertIDsRaw, &job.AlertOnRecovery, &targetLabelsRaw,
		&dependsOnRaw, &trigCond, &job.NextRunAt,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Job{}, ErrNotFound
	}
	if err != nil {
		return model.Job{}, fmt.Errorf("get job: %w", err)
	}
	if job.AlertChannelIDs, err = unmarshalUUIDs(alertIDsRaw); err != nil {
		return model.Job{}, fmt.Errorf("decode alert_channel_ids: %w", err)
	}
	if job.TargetLabels, err = unmarshalLabels(targetLabelsRaw); err != nil {
		return model.Job{}, fmt.Errorf("decode target_labels: %w", err)
	}
	if job.DependsOn, err = unmarshalUUIDs(dependsOnRaw); err != nil {
		return model.Job{}, fmt.Errorf("decode depends_on: %w", err)
	}
	job.TriggerCondition = model.TriggerCondition(trigCond)
	if job.TriggerCondition == "" {
		job.TriggerCondition = model.TriggerConditionOnSuccess
	}
	return job, nil
}

func (s *PostgresStore) ListJobs(ctx context.Context) ([]model.Job, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, kind, schedule, timezone, overlap_policy,
		       timeout_seconds, max_retries, spec, enabled,
		       alert_channel_ids, alert_on_recovery, target_labels,
		       depends_on, trigger_condition, next_run_at,
		       created_at, updated_at
		FROM jobs
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	return scanJobs(rows)
}

func (s *PostgresStore) ListDownstreamJobs(ctx context.Context, upstreamJobID uuid.UUID) ([]model.Job, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, kind, schedule, timezone, overlap_policy,
		       timeout_seconds, max_retries, spec, enabled,
		       alert_channel_ids, alert_on_recovery, target_labels,
		       depends_on, trigger_condition, next_run_at,
		       created_at, updated_at
		FROM jobs
		WHERE depends_on @> jsonb_build_array($1::text)
		ORDER BY created_at ASC
	`, upstreamJobID.String())
	if err != nil {
		return nil, fmt.Errorf("list downstream jobs: %w", err)
	}
	defer rows.Close()

	return scanJobs(rows)
}

func scanJobs(rows pgx.Rows) ([]model.Job, error) {
	var jobs []model.Job
	for rows.Next() {
		var job model.Job
		var alertIDsRaw, targetLabelsRaw, dependsOnRaw []byte
		var trigCond string
		if err := rows.Scan(
			&job.ID, &job.Name, &job.Kind, &job.Schedule, &job.Timezone, &job.OverlapPolicy,
			&job.TimeoutSeconds, &job.MaxRetries, &job.Spec, &job.Enabled,
			&alertIDsRaw, &job.AlertOnRecovery, &targetLabelsRaw,
			&dependsOnRaw, &trigCond, &job.NextRunAt,
			&job.CreatedAt, &job.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		var err error
		if job.AlertChannelIDs, err = unmarshalUUIDs(alertIDsRaw); err != nil {
			return nil, fmt.Errorf("decode alert_channel_ids: %w", err)
		}
		if job.TargetLabels, err = unmarshalLabels(targetLabelsRaw); err != nil {
			return nil, fmt.Errorf("decode target_labels: %w", err)
		}
		if job.DependsOn, err = unmarshalUUIDs(dependsOnRaw); err != nil {
			return nil, fmt.Errorf("decode depends_on: %w", err)
		}
		job.TriggerCondition = model.TriggerCondition(trigCond)
		if job.TriggerCondition == "" {
			job.TriggerCondition = model.TriggerConditionOnSuccess
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (s *PostgresStore) DeleteJob(ctx context.Context, id uuid.UUID) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin delete job: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE jobs
		SET depends_on = COALESCE(
			(SELECT jsonb_agg(elem) FROM jsonb_array_elements(depends_on) elem WHERE elem <> to_jsonb($1::text)),
			'[]'::jsonb
		),
		updated_at = NOW()
		WHERE depends_on @> jsonb_build_array($1::text)
	`, id.String()); err != nil {
		return fmt.Errorf("prune downstream depends_on: %w", err)
	}

	tag, err := tx.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return tx.Commit(ctx)
}

func (s *PostgresStore) ListDueJobs(ctx context.Context, now time.Time, limit int) ([]model.Job, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, kind, schedule, timezone, overlap_policy,
		       timeout_seconds, max_retries, spec, enabled,
		       alert_channel_ids, alert_on_recovery, target_labels,
		       depends_on, trigger_condition, next_run_at,
		       created_at, updated_at
		FROM jobs
		WHERE enabled = TRUE AND next_run_at IS NOT NULL AND next_run_at <= $1
		ORDER BY next_run_at ASC
		LIMIT $2
	`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list due jobs: %w", err)
	}
	defer rows.Close()

	return scanJobs(rows)
}

func (s *PostgresStore) UpdateJobNextRun(ctx context.Context, jobID uuid.UUID, prevNextRun, newNextRun time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET next_run_at = $3, updated_at = NOW()
		WHERE id = $1 AND next_run_at = $2
	`, jobID, prevNextRun, newNextRun)
	if err != nil {
		return false, fmt.Errorf("update job next_run_at: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (s *PostgresStore) HasActiveRun(ctx context.Context, jobID uuid.UUID) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM job_runs
			WHERE job_id = $1 AND status IN ('pending', 'running')
		)
	`, jobID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check active run: %w", err)
	}
	return exists, nil
}

func (s *PostgresStore) CancelActiveRuns(ctx context.Context, jobID uuid.UUID, reason string) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE job_runs
		SET status = 'canceled',
		    error_message = $2,
		    lease_until = NULL,
		    finished_at = NOW()
		WHERE job_id = $1 AND status IN ('pending', 'running')
		RETURNING id
	`, jobID, reason)
	if err != nil {
		return nil, fmt.Errorf("cancel active runs: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *PostgresStore) CreateRun(ctx context.Context, run model.JobRun) (model.JobRun, bool, error) {
	if run.ID == uuid.Nil {
		run.ID = uuid.New()
	}
	if run.Attempt <= 0 {
		run.Attempt = 1
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO job_runs (
			id, job_id, parent_run_id, trigger_type, scheduled_at, status, attempt
		) VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (job_id, scheduled_at) WHERE trigger_type = 'schedule'
		DO NOTHING
		RETURNING created_at
	`,
		run.ID, run.JobID, run.ParentRunID, run.TriggerType, run.ScheduledAt, run.Status, run.Attempt,
	).Scan(&run.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.JobRun{}, false, nil
	}
	if err != nil {
		return model.JobRun{}, false, fmt.Errorf("insert job run: %w", err)
	}
	return run, true, nil
}

// ClaimPendingRuns atomically claims up to limit due pending local runs (target_labels = {})
// using FOR UPDATE SKIP LOCKED.
func (s *PostgresStore) ClaimPendingRuns(ctx context.Context, workerID string, now time.Time, leaseDuration time.Duration, limit int) ([]model.JobRun, error) {
	leaseUntil := now.Add(leaseDuration)
	rows, err := s.pool.Query(ctx, `
		WITH next_runs AS (
			SELECT r.id
			FROM job_runs r
			JOIN jobs j ON j.id = r.job_id
			WHERE r.status = 'pending'
			  AND r.scheduled_at <= $2
			  AND j.target_labels = '{}'::jsonb
			ORDER BY r.scheduled_at ASC
			FOR UPDATE OF r SKIP LOCKED
			LIMIT $4
		)
		UPDATE job_runs r
		SET status = 'running',
		    worker_id = $1,
		    lease_until = $3,
		    started_at = COALESCE(r.started_at, $2)
		FROM next_runs
		WHERE r.id = next_runs.id
		RETURNING r.id, r.job_id, r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		          r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		          COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
	`, workerID, now, leaseUntil, limit)
	if err != nil {
		return nil, fmt.Errorf("claim pending runs: %w", err)
	}
	defer rows.Close()

	var claimed []model.JobRun
	for rows.Next() {
		var run model.JobRun
		if err := rows.Scan(
			&run.ID, &run.JobID, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
			&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
			&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan claimed run: %w", err)
		}
		claimed = append(claimed, run)
	}
	return claimed, rows.Err()
}

// ClaimPendingRunsForAgent atomically claims due pending runs whose target_labels are a non-empty
// subset of agentLabels using FOR UPDATE SKIP LOCKED.
func (s *PostgresStore) ClaimPendingRunsForAgent(
	ctx context.Context,
	workerID string,
	agentLabels map[string]string,
	shellEnabled bool,
	now time.Time,
	leaseDuration time.Duration,
	limit int,
) ([]model.JobRun, error) {
	if limit <= 0 {
		return nil, nil
	}
	labelsJSON, err := marshalLabels(agentLabels)
	if err != nil {
		return nil, fmt.Errorf("marshal agent labels: %w", err)
	}
	leaseUntil := now.Add(leaseDuration)
	rows, err := s.pool.Query(ctx, `
		WITH next_runs AS (
			SELECT r.id
			FROM job_runs r
			JOIN jobs j ON j.id = r.job_id
			WHERE r.status = 'pending'
			  AND r.scheduled_at <= $2
			  AND j.target_labels <> '{}'::jsonb
			  AND $5::jsonb @> j.target_labels
			  AND ($6::bool OR j.kind <> 'shell')
			ORDER BY r.scheduled_at ASC
			FOR UPDATE OF r SKIP LOCKED
			LIMIT $4
		)
		UPDATE job_runs r
		SET status = 'running',
		    worker_id = $1,
		    lease_until = $3,
		    started_at = COALESCE(r.started_at, $2)
		FROM next_runs
		WHERE r.id = next_runs.id
		RETURNING r.id, r.job_id, r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		          r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		          COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
	`, workerID, now, leaseUntil, limit, labelsJSON, shellEnabled)
	if err != nil {
		return nil, fmt.Errorf("claim pending runs for agent: %w", err)
	}
	defer rows.Close()

	var claimed []model.JobRun
	for rows.Next() {
		var run model.JobRun
		if err := rows.Scan(
			&run.ID, &run.JobID, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
			&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
			&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan claimed agent run: %w", err)
		}
		claimed = append(claimed, run)
	}
	return claimed, rows.Err()
}

// RequeueRun releases a running task back to pending for immediate failover to another healthy agent.
func (s *PostgresStore) RequeueRun(ctx context.Context, runID uuid.UUID, expectedWorkerID, reason string, nextScheduledAt time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE job_runs
		SET status = 'pending',
		    worker_id = '',
		    lease_until = NULL,
		    attempt = attempt + 1,
		    scheduled_at = $4,
		    error_message = $3
		WHERE id = $1 AND status = 'running' AND worker_id = $2
	`, runID, expectedWorkerID, reason, nextScheduledAt)
	if err != nil {
		return false, fmt.Errorf("requeue run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (s *PostgresStore) RenewLease(ctx context.Context, runID uuid.UUID, workerID string, leaseUntil time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE job_runs
		SET lease_until = $3
		WHERE id = $1 AND worker_id = $2 AND status = 'running'
	`, runID, workerID, leaseUntil)
	if err != nil {
		return false, fmt.Errorf("renew lease: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (s *PostgresStore) CompleteRun(ctx context.Context, runID uuid.UUID, status model.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE job_runs
		SET status = $2,
		    exit_code = $3,
		    error_message = $4,
		    lease_until = NULL,
		    finished_at = $5
		WHERE id = $1 AND status = 'running'
	`, runID, status, exitCode, errMsg, finishedAt)
	if err != nil {
		return fmt.Errorf("complete run: %w", err)
	}
	return nil
}

// ReapExpiredLeases marks running jobs whose lease expired as failed so they never stay stuck as zombies.
func (s *PostgresStore) ReapExpiredLeases(ctx context.Context, now time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE job_runs
		SET status = 'failed',
		    error_message = 'worker lease expired',
		    lease_until = NULL,
		    finished_at = $1
		WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until < $1
	`, now)
	if err != nil {
		return 0, fmt.Errorf("reap expired leases: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (s *PostgresStore) GetRun(ctx context.Context, runID uuid.UUID) (model.JobRun, error) {
	var run model.JobRun
	err := s.pool.QueryRow(ctx, `
		SELECT r.id, r.job_id, COALESCE(j.name, ''), r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		       r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		       COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
		FROM job_runs r
		LEFT JOIN jobs j ON j.id = r.job_id
		WHERE r.id = $1
	`, runID).Scan(
		&run.ID, &run.JobID, &run.JobName, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
		&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
		&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.JobRun{}, ErrNotFound
	}
	if err != nil {
		return model.JobRun{}, fmt.Errorf("get run: %w", err)
	}
	return run, nil
}

func (s *PostgresStore) GetPreviousTerminalRun(ctx context.Context, jobID, excludeRunID uuid.UUID) (model.JobRun, error) {
	var run model.JobRun
	err := s.pool.QueryRow(ctx, `
		SELECT r.id, r.job_id, COALESCE(j.name, ''), r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		       r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		       COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
		FROM job_runs r
		LEFT JOIN jobs j ON j.id = r.job_id
		WHERE r.job_id = $1 AND r.id <> $2 AND r.status IN ('succeeded', 'failed', 'timed_out', 'canceled')
		ORDER BY COALESCE(r.finished_at, r.created_at) DESC
		LIMIT 1
	`, jobID, excludeRunID).Scan(
		&run.ID, &run.JobID, &run.JobName, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
		&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
		&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.JobRun{}, ErrNotFound
	}
	if err != nil {
		return model.JobRun{}, fmt.Errorf("get previous terminal run: %w", err)
	}
	return run, nil
}

func (s *PostgresStore) ListJobRuns(ctx context.Context, jobID uuid.UUID, limit int) ([]model.JobRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.job_id, COALESCE(j.name, ''), r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		       r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		       COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
		FROM job_runs r
		LEFT JOIN jobs j ON j.id = r.job_id
		WHERE r.job_id = $1
		ORDER BY r.created_at DESC
		LIMIT $2
	`, jobID, limit)
	if err != nil {
		return nil, fmt.Errorf("list job runs: %w", err)
	}
	defer rows.Close()

	var runs []model.JobRun
	for rows.Next() {
		var run model.JobRun
		if err := rows.Scan(
			&run.ID, &run.JobID, &run.JobName, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
			&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
			&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan job run: %w", err)
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func (s *PostgresStore) ListRecentRuns(ctx context.Context, limit int) ([]model.JobRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 60
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.job_id, COALESCE(j.name, ''), r.parent_run_id, r.trigger_type, r.scheduled_at, r.status,
		       r.attempt, COALESCE(r.worker_id, ''), r.lease_until, r.exit_code,
		       COALESCE(r.error_message, ''), r.started_at, r.finished_at, r.created_at
		FROM job_runs r
		LEFT JOIN jobs j ON j.id = r.job_id
		ORDER BY r.created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("list recent runs: %w", err)
	}
	defer rows.Close()

	var runs []model.JobRun
	for rows.Next() {
		var run model.JobRun
		if err := rows.Scan(
			&run.ID, &run.JobID, &run.JobName, &run.ParentRunID, &run.TriggerType, &run.ScheduledAt, &run.Status,
			&run.Attempt, &run.WorkerID, &run.LeaseUntil, &run.ExitCode,
			&run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan recent run: %w", err)
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func (s *PostgresStore) AppendRunLog(ctx context.Context, entry model.RunLog) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO run_logs (run_id, seq, stream, content, created_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (run_id, seq) DO NOTHING
	`, entry.RunID, entry.Seq, entry.Stream, entry.Content, entry.CreatedAt)
	if err != nil {
		return fmt.Errorf("append run log: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListRunLogs(ctx context.Context, runID uuid.UUID, afterSeq int64, limit int) ([]model.RunLog, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id, seq, stream, content, created_at
		FROM run_logs
		WHERE run_id = $1 AND seq > $2
		ORDER BY seq ASC
		LIMIT $3
	`, runID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("list run logs: %w", err)
	}
	defer rows.Close()

	var logs []model.RunLog
	for rows.Next() {
		var entry model.RunLog
		if err := rows.Scan(&entry.ID, &entry.RunID, &entry.Seq, &entry.Stream, &entry.Content, &entry.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan run log: %w", err)
		}
		logs = append(logs, entry)
	}
	return logs, rows.Err()
}

// --- M2 Secrets ---

func (s *PostgresStore) UpsertSecret(ctx context.Context, sec model.Secret) (model.Secret, error) {
	if sec.ID == uuid.Nil {
		sec.ID = uuid.New()
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO secrets (id, name, description, ciphertext)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE
		SET description = EXCLUDED.description,
		    ciphertext = EXCLUDED.ciphertext,
		    updated_at = NOW()
		RETURNING id, created_at, updated_at
	`, sec.ID, sec.Name, sec.Description, sec.Ciphertext).Scan(&sec.ID, &sec.CreatedAt, &sec.UpdatedAt)
	if err != nil {
		return model.Secret{}, fmt.Errorf("upsert secret: %w", err)
	}
	return sec, nil
}

func (s *PostgresStore) ListSecrets(ctx context.Context) ([]model.Secret, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, description, created_at, updated_at
		FROM secrets
		ORDER BY name ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list secrets: %w", err)
	}
	defer rows.Close()

	var items []model.Secret
	for rows.Next() {
		var sec model.Secret
		if err := rows.Scan(&sec.ID, &sec.Name, &sec.Description, &sec.CreatedAt, &sec.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan secret: %w", err)
		}
		items = append(items, sec)
	}
	return items, rows.Err()
}

func (s *PostgresStore) GetSecretsByNames(ctx context.Context, names []string) ([]model.Secret, error) {
	if len(names) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, description, ciphertext, created_at, updated_at
		FROM secrets
		WHERE name = ANY($1)
	`, names)
	if err != nil {
		return nil, fmt.Errorf("get secrets by names: %w", err)
	}
	defer rows.Close()

	var items []model.Secret
	for rows.Next() {
		var sec model.Secret
		if err := rows.Scan(&sec.ID, &sec.Name, &sec.Description, &sec.Ciphertext, &sec.CreatedAt, &sec.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan secret: %w", err)
		}
		items = append(items, sec)
	}
	return items, rows.Err()
}

func (s *PostgresStore) DeleteSecret(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM secrets WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete secret: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// --- M2 Alert Channels & Events ---

func (s *PostgresStore) CreateAlertChannel(ctx context.Context, ch model.AlertChannel) (model.AlertChannel, error) {
	if ch.ID == uuid.Nil {
		ch.ID = uuid.New()
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO alert_channels (id, name, kind, config_ciphertext, enabled)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING created_at, updated_at
	`, ch.ID, ch.Name, ch.Kind, ch.ConfigCiphertext, ch.Enabled).Scan(&ch.CreatedAt, &ch.UpdatedAt)
	if err != nil {
		return model.AlertChannel{}, fmt.Errorf("create alert channel: %w", err)
	}
	return ch, nil
}

func (s *PostgresStore) GetAlertChannel(ctx context.Context, id uuid.UUID) (model.AlertChannel, error) {
	var ch model.AlertChannel
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, kind, config_ciphertext, enabled, created_at, updated_at
		FROM alert_channels
		WHERE id = $1
	`, id).Scan(&ch.ID, &ch.Name, &ch.Kind, &ch.ConfigCiphertext, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.AlertChannel{}, ErrNotFound
	}
	if err != nil {
		return model.AlertChannel{}, fmt.Errorf("get alert channel: %w", err)
	}
	return ch, nil
}

func (s *PostgresStore) ListAlertChannels(ctx context.Context) ([]model.AlertChannel, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, kind, config_ciphertext, enabled, created_at, updated_at
		FROM alert_channels
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list alert channels: %w", err)
	}
	defer rows.Close()

	var items []model.AlertChannel
	for rows.Next() {
		var ch model.AlertChannel
		if err := rows.Scan(&ch.ID, &ch.Name, &ch.Kind, &ch.ConfigCiphertext, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan alert channel: %w", err)
		}
		items = append(items, ch)
	}
	return items, rows.Err()
}

func (s *PostgresStore) GetAlertChannelsByIDs(ctx context.Context, ids []uuid.UUID) ([]model.AlertChannel, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, name, kind, config_ciphertext, enabled, created_at, updated_at
		FROM alert_channels
		WHERE id = ANY($1)
	`, ids)
	if err != nil {
		return nil, fmt.Errorf("get alert channels by ids: %w", err)
	}
	defer rows.Close()

	var items []model.AlertChannel
	for rows.Next() {
		var ch model.AlertChannel
		if err := rows.Scan(&ch.ID, &ch.Name, &ch.Kind, &ch.ConfigCiphertext, &ch.Enabled, &ch.CreatedAt, &ch.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan alert channel: %w", err)
		}
		items = append(items, ch)
	}
	return items, rows.Err()
}

func (s *PostgresStore) DeleteAlertChannel(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM alert_channels WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete alert channel: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresStore) CreateAlertEvent(ctx context.Context, ev model.AlertEvent) (model.AlertEvent, error) {
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO alert_events (
			id, job_id, job_name, run_id, channel_id, channel_name,
			event_type, status, message, error_message
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		RETURNING created_at
	`,
		ev.ID, ev.JobID, ev.JobName, ev.RunID, ev.ChannelID, ev.ChannelName,
		ev.EventType, ev.Status, ev.Message, ev.ErrorMessage,
	).Scan(&ev.CreatedAt)
	if err != nil {
		return model.AlertEvent{}, fmt.Errorf("create alert event: %w", err)
	}
	return ev, nil
}

func (s *PostgresStore) ListAlertEvents(ctx context.Context, limit int) ([]model.AlertEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, job_id, job_name, run_id, channel_id, channel_name,
		       event_type, status, message, error_message, created_at
		FROM alert_events
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("list alert events: %w", err)
	}
	defer rows.Close()

	var items []model.AlertEvent
	for rows.Next() {
		var ev model.AlertEvent
		if err := rows.Scan(
			&ev.ID, &ev.JobID, &ev.JobName, &ev.RunID, &ev.ChannelID, &ev.ChannelName,
			&ev.EventType, &ev.Status, &ev.Message, &ev.ErrorMessage, &ev.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan alert event: %w", err)
		}
		items = append(items, ev)
	}
	return items, rows.Err()
}

// --- M3 Remote Agents ---

func (s *PostgresStore) UpsertAgentOnline(ctx context.Context, ag model.Agent) error {
	labelsJSON, err := marshalLabels(ag.Labels)
	if err != nil {
		return fmt.Errorf("marshal agent labels: %w", err)
	}
	now := ag.LastHeartbeatAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO agents (
			id, hostname, version, labels, concurrency, active_runs,
			shell_enabled, status, last_heartbeat_at, connected_at, disconnected_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,'online',$8,$8,NULL)
		ON CONFLICT (id) DO UPDATE
		SET hostname = EXCLUDED.hostname,
		    version = EXCLUDED.version,
		    labels = EXCLUDED.labels,
		    concurrency = EXCLUDED.concurrency,
		    active_runs = EXCLUDED.active_runs,
		    shell_enabled = EXCLUDED.shell_enabled,
		    status = 'online',
		    last_heartbeat_at = EXCLUDED.last_heartbeat_at,
		    connected_at = EXCLUDED.connected_at,
		    disconnected_at = NULL
	`, ag.ID, ag.Hostname, ag.Version, labelsJSON, ag.Concurrency, ag.ActiveRuns, ag.ShellEnabled, now)
	if err != nil {
		return fmt.Errorf("upsert agent online: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateAgentHeartbeat(ctx context.Context, agentID string, activeRuns int, at time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE agents
		SET active_runs = $2,
		    last_heartbeat_at = $3,
		    status = 'online',
		    disconnected_at = NULL
		WHERE id = $1
	`, agentID, activeRuns, at)
	if err != nil {
		return fmt.Errorf("update agent heartbeat: %w", err)
	}
	return nil
}

func (s *PostgresStore) MarkAgentOffline(ctx context.Context, agentID string, at time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE agents
		SET status = 'offline',
		    active_runs = 0,
		    disconnected_at = $2
		WHERE id = $1
	`, agentID, at)
	if err != nil {
		return fmt.Errorf("mark agent offline: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListAgents(ctx context.Context) ([]model.Agent, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, hostname, version, labels, concurrency, active_runs,
		       shell_enabled, status, last_heartbeat_at, connected_at, disconnected_at
		FROM agents
		ORDER BY CASE WHEN status = 'online' THEN 0 ELSE 1 END, last_heartbeat_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", err)
	}
	defer rows.Close()

	var items []model.Agent
	for rows.Next() {
		var ag model.Agent
		var labelsRaw []byte
		if err := rows.Scan(
			&ag.ID, &ag.Hostname, &ag.Version, &labelsRaw, &ag.Concurrency, &ag.ActiveRuns,
			&ag.ShellEnabled, &ag.Status, &ag.LastHeartbeatAt, &ag.ConnectedAt, &ag.DisconnectedAt,
		); err != nil {
			return nil, fmt.Errorf("scan agent: %w", err)
		}
		if ag.Labels, err = unmarshalLabels(labelsRaw); err != nil {
			return nil, fmt.Errorf("decode agent labels: %w", err)
		}
		items = append(items, ag)
	}
	return items, rows.Err()
}
