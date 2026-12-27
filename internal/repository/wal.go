package repository

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/google/uuid"
)

const (
	walMaxLineBytes        = 8 << 20 // 8 MiB (> 4 MiB minimum requirement)
	defaultCompactInterval = 5000
)

type walOp string

const (
	opPutJob          walOp = "put_job"
	opDeleteJob       walOp = "delete_job"
	opPutRun          walOp = "put_run"
	opDeleteRun       walOp = "delete_run"
	opAppendLog       walOp = "append_log"
	opPutSecret       walOp = "put_secret"
	opDeleteSecret    walOp = "delete_secret"
	opPutAlertChannel walOp = "put_alert_channel"
	opDelAlertChannel walOp = "del_alert_channel"
	opPutAlertEvent   walOp = "put_alert_event"
	opPutAgent        walOp = "put_agent"
)

type walEntry struct {
	Seq          uint64              `json:"seq"`
	Op           walOp               `json:"op"`
	Job          *model.Job          `json:"job,omitempty"`
	JobID        *uuid.UUID          `json:"job_id,omitempty"`
	Run          *model.JobRun       `json:"run,omitempty"`
	RunID        *uuid.UUID          `json:"run_id,omitempty"`
	Log          *model.RunLog       `json:"log,omitempty"`
	Secret       *model.Secret       `json:"secret,omitempty"`
	SecretID     *uuid.UUID          `json:"secret_id,omitempty"`
	AlertChannel *model.AlertChannel `json:"alert_channel,omitempty"`
	ChannelID    *uuid.UUID          `json:"channel_id,omitempty"`
	AlertEvent   *model.AlertEvent   `json:"alert_event,omitempty"`
	Agent        *model.Agent        `json:"agent,omitempty"`
}

type walSnapshot struct {
	LastSeq       uint64                           `json:"last_seq"`
	NextLogID     int64                            `json:"next_log_id"`
	Jobs          map[uuid.UUID]model.Job          `json:"jobs"`
	Runs          map[uuid.UUID]model.JobRun       `json:"runs"`
	Logs          map[uuid.UUID][]model.RunLog     `json:"logs"`
	Secrets       map[uuid.UUID]model.Secret       `json:"secrets"`
	AlertChannels map[uuid.UUID]model.AlertChannel `json:"alert_channels"`
	AlertEvents   []model.AlertEvent               `json:"alert_events"`
	Agents        map[string]model.Agent           `json:"agents"`
}

// WALStore is an embedded, crash-safe, zero-dependency store backed by an
// append-only JSONL write-ahead log and atomic snapshot compaction.
type WALStore struct {
	mu               sync.RWMutex
	walPath          string
	snapPath         string
	memoryOnly       bool
	walFile          *os.File
	lastSeq          uint64
	opsSinceCompact  int
	compactThreshold int
	nextLogID        int64

	jobs          map[uuid.UUID]model.Job
	runs          map[uuid.UUID]model.JobRun
	logs          map[uuid.UUID][]model.RunLog
	secrets       map[uuid.UUID]model.Secret
	alertChannels map[uuid.UUID]model.AlertChannel
	alertEvents   []model.AlertEvent
	agents        map[string]model.Agent
}

// ParseLocalDSN resolves a local://, file://, or memory:// DSN into a WAL path and memory flag.
func ParseLocalDSN(dsn string) (path string, memoryOnly bool, err error) {
	trimmed := strings.TrimSpace(dsn)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "memory://"):
		return "", true, nil
	case strings.HasPrefix(lower, "local://"):
		raw := strings.TrimSpace(trimmed[len("local://"):])
		if raw == "" {
			return "", false, fmt.Errorf("local:// DSN requires a file path")
		}
		if len(raw) >= 3 && raw[0] == '/' && raw[2] == ':' {
			raw = raw[1:]
		}
		return filepath.Clean(filepath.FromSlash(raw)), false, nil
	case strings.HasPrefix(lower, "file://"):
		raw := strings.TrimSpace(trimmed[len("file://"):])
		if raw == "" {
			return "", false, fmt.Errorf("file:// DSN requires a file path")
		}
		if len(raw) >= 3 && raw[0] == '/' && raw[2] == ':' {
			raw = raw[1:]
		}
		return filepath.Clean(filepath.FromSlash(raw)), false, nil
	default:
		return filepath.Clean(trimmed), false, nil
	}
}

// NewWALStore opens or creates an embedded WALStore from a local://, file://, memory://, or file path.
func NewWALStore(dsn string) (*WALStore, error) {
	walPath, memoryOnly, err := ParseLocalDSN(dsn)
	if err != nil {
		return nil, err
	}

	s := &WALStore{
		walPath:          walPath,
		memoryOnly:       memoryOnly,
		compactThreshold: defaultCompactInterval,
		jobs:             make(map[uuid.UUID]model.Job),
		runs:             make(map[uuid.UUID]model.JobRun),
		logs:             make(map[uuid.UUID][]model.RunLog),
		secrets:          make(map[uuid.UUID]model.Secret),
		alertChannels:    make(map[uuid.UUID]model.AlertChannel),
		agents:           make(map[string]model.Agent),
	}

	if memoryOnly {
		return s, nil
	}

	s.snapPath = walPath + ".snap"
	if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
		return nil, fmt.Errorf("create wal directory: %w", err)
	}

	if err := s.loadSnapshot(); err != nil {
		return nil, err
	}
	if err := s.replayWAL(); err != nil {
		return nil, err
	}

	f, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open wal file: %w", err)
	}
	s.walFile = f
	return s, nil
}

func (s *WALStore) loadSnapshot() error {
	data, err := os.ReadFile(s.snapPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read wal snapshot: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	var snap walSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("decode wal snapshot: %w", err)
	}
	s.lastSeq = snap.LastSeq
	s.nextLogID = snap.NextLogID
	if snap.Jobs != nil {
		s.jobs = snap.Jobs
	}
	if snap.Runs != nil {
		s.runs = snap.Runs
	}
	if snap.Logs != nil {
		s.logs = snap.Logs
	}
	if snap.Secrets != nil {
		s.secrets = snap.Secrets
	}
	if snap.AlertChannels != nil {
		s.alertChannels = snap.AlertChannels
	}
	if snap.AlertEvents != nil {
		s.alertEvents = snap.AlertEvents
	}
	if snap.Agents != nil {
		s.agents = snap.Agents
	}
	return nil
}

func (s *WALStore) replayWAL() error {
	f, err := os.Open(s.walPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open wal for replay: %w", err)
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	var lineNum int
	for {
		line, readErr := readLineLimited(reader, walMaxLineBytes)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read wal line %d: %w", lineNum+1, readErr)
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			lineNum++
			var entry walEntry
			if err := json.Unmarshal(trimmed, &entry); err != nil {
				// Tolerate a truncated/corrupt trailing line caused by an unclean crash.
				if errors.Is(readErr, io.EOF) || isTrailingWhitespaceOnly(reader) {
					break
				}
				return fmt.Errorf("corrupt wal entry at line %d: %w", lineNum, err)
			}
			if entry.Seq > s.lastSeq {
				s.applyEntryLocked(entry)
				s.lastSeq = entry.Seq
				s.opsSinceCompact++
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return nil
}

func readLineLimited(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var out []byte
	for {
		frag, err := r.ReadSlice('\n')
		out = append(out, frag...)
		if len(out) > maxBytes {
			return nil, fmt.Errorf("wal record exceeds %d bytes", maxBytes)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return out, err
		}
	}
}

func isTrailingWhitespaceOnly(r *bufio.Reader) bool {
	for {
		b, err := r.ReadByte()
		if errors.Is(err, io.EOF) {
			return true
		}
		if err != nil {
			return false
		}
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			return false
		}
	}
}

func (s *WALStore) applyEntryLocked(entry walEntry) {
	switch entry.Op {
	case opPutJob:
		if entry.Job != nil {
			s.jobs[entry.Job.ID] = cloneJob(*entry.Job)
		}
	case opDeleteJob:
		if entry.JobID != nil {
			s.deleteJobLocked(*entry.JobID)
		}
	case opPutRun:
		if entry.Run != nil {
			s.runs[entry.Run.ID] = cloneRun(*entry.Run)
		}
	case opDeleteRun:
		if entry.RunID != nil {
			delete(s.runs, *entry.RunID)
			delete(s.logs, *entry.RunID)
		}
	case opAppendLog:
		if entry.Log != nil {
			s.appendLogLocked(*entry.Log)
		}
	case opPutSecret:
		if entry.Secret != nil {
			s.secrets[entry.Secret.ID] = *entry.Secret
		}
	case opDeleteSecret:
		if entry.SecretID != nil {
			delete(s.secrets, *entry.SecretID)
		}
	case opPutAlertChannel:
		if entry.AlertChannel != nil {
			s.alertChannels[entry.AlertChannel.ID] = *entry.AlertChannel
		}
	case opDelAlertChannel:
		if entry.ChannelID != nil {
			delete(s.alertChannels, *entry.ChannelID)
		}
	case opPutAlertEvent:
		if entry.AlertEvent != nil {
			s.alertEvents = append(s.alertEvents, *entry.AlertEvent)
		}
	case opPutAgent:
		if entry.Agent != nil {
			s.agents[entry.Agent.ID] = cloneAgent(*entry.Agent)
		}
	}
}

func (s *WALStore) appendWALocked(entry walEntry) error {
	nextSeq := s.lastSeq + 1
	entry.Seq = nextSeq
	if s.memoryOnly {
		s.lastSeq = nextSeq
		return nil
	}
	if s.walFile == nil {
		return fmt.Errorf("wal store is closed")
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal wal entry: %w", err)
	}
	if len(raw) > walMaxLineBytes {
		return fmt.Errorf("wal entry exceeds max size %d bytes", walMaxLineBytes)
	}
	raw = append(raw, '\n')
	if _, err := s.walFile.Write(raw); err != nil {
		return fmt.Errorf("write wal entry: %w", err)
	}
	s.lastSeq = nextSeq
	s.opsSinceCompact++
	return nil
}

func (s *WALStore) maybeCompactLocked() error {
	if s.compactThreshold > 0 && s.opsSinceCompact >= s.compactThreshold {
		return s.compactLocked()
	}
	return nil
}

// Compact flushes and closes the active WAL handle, atomically writes a snapshot,
// truncates the WAL, and reopens the WAL handle. Safe under Windows file locking.
func (s *WALStore) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compactLocked()
}

func (s *WALStore) compactLocked() error {
	if s.memoryOnly {
		s.opsSinceCompact = 0
		return nil
	}

	if s.walFile != nil {
		if err := s.walFile.Sync(); err != nil {
			return fmt.Errorf("sync wal before compact: %w", err)
		}
		if err := s.walFile.Close(); err != nil {
			return fmt.Errorf("close wal before compact: %w", err)
		}
		s.walFile = nil
	}

	snap := walSnapshot{
		LastSeq:       s.lastSeq,
		NextLogID:     s.nextLogID,
		Jobs:          s.jobs,
		Runs:          s.runs,
		Logs:          s.logs,
		Secrets:       s.secrets,
		AlertChannels: s.alertChannels,
		AlertEvents:   s.alertEvents,
		Agents:        s.agents,
	}
	snapBytes, err := json.Marshal(snap)
	if err != nil {
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("marshal wal snapshot: %w", err)
	}

	tmpSnap := fmt.Sprintf("%s.tmp.%d", s.snapPath, os.Getpid())
	tmpFile, err := os.OpenFile(tmpSnap, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("create temp snapshot: %w", err)
	}
	if _, err := tmpFile.Write(snapBytes); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpSnap)
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("write temp snapshot: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpSnap)
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("sync temp snapshot: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpSnap)
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("close temp snapshot: %w", err)
	}
	if err := os.Rename(tmpSnap, s.snapPath); err != nil {
		_ = os.Remove(tmpSnap)
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("rename snapshot: %w", err)
	}

	if err := os.Truncate(s.walPath, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
		return fmt.Errorf("truncate wal after snapshot: %w", err)
	}
	s.opsSinceCompact = 0
	return s.reopenWALLocked(os.O_CREATE | os.O_WRONLY | os.O_APPEND)
}

func (s *WALStore) reopenWALLocked(flags int) error {
	f, err := os.OpenFile(s.walPath, flags, 0o600)
	if err != nil {
		return fmt.Errorf("reopen wal file: %w", err)
	}
	s.walFile = f
	return nil
}

// Close syncs and closes the underlying WAL file handle cleanly.
func (s *WALStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile == nil {
		return nil
	}
	_ = s.walFile.Sync()
	err := s.walFile.Close()
	s.walFile = nil
	return err
}

func (s *WALStore) Ping(_ context.Context) error {
	return nil
}

func (s *WALStore) CreateJob(_ context.Context, job model.Job) (model.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, existing := range s.jobs {
		if existing.Name == job.Name {
			return model.Job{}, fmt.Errorf("%w: job name %q already exists", ErrConflict, job.Name)
		}
	}
	if job.ID == uuid.Nil {
		job.ID = uuid.New()
	}
	now := time.Now().UTC()
	job.CreatedAt = now
	job.UpdatedAt = now
	job = normalizeJobDefaults(job)

	if err := s.appendWALocked(walEntry{Op: opPutJob, Job: &job}); err != nil {
		return model.Job{}, err
	}
	s.jobs[job.ID] = cloneJob(job)
	if err := s.maybeCompactLocked(); err != nil {
		return model.Job{}, err
	}
	return cloneJob(job), nil
}

func (s *WALStore) UpdateJob(_ context.Context, job model.Job) (model.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	prev, ok := s.jobs[job.ID]
	if !ok {
		return model.Job{}, ErrNotFound
	}
	for id, existing := range s.jobs {
		if id != job.ID && existing.Name == job.Name {
			return model.Job{}, fmt.Errorf("%w: job name %q already exists", ErrConflict, job.Name)
		}
	}
	job.CreatedAt = prev.CreatedAt
	job.UpdatedAt = time.Now().UTC()
	job = normalizeJobDefaults(job)

	if err := s.appendWALocked(walEntry{Op: opPutJob, Job: &job}); err != nil {
		return model.Job{}, err
	}
	s.jobs[job.ID] = cloneJob(job)
	if err := s.maybeCompactLocked(); err != nil {
		return model.Job{}, err
	}
	return cloneJob(job), nil
}

func (s *WALStore) GetJob(_ context.Context, id uuid.UUID) (model.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return model.Job{}, ErrNotFound
	}
	return cloneJob(job), nil
}

func (s *WALStore) ListJobs(_ context.Context) ([]model.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		out = append(out, cloneJob(job))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

func (s *WALStore) ListDownstreamJobs(_ context.Context, upstreamJobID uuid.UUID) ([]model.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.Job
	for _, job := range s.jobs {
		for _, dep := range job.DependsOn {
			if dep == upstreamJobID {
				out = append(out, cloneJob(job))
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

func (s *WALStore) DeleteJob(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[id]; !ok {
		return ErrNotFound
	}
	if err := s.appendWALocked(walEntry{Op: opDeleteJob, JobID: &id}); err != nil {
		return err
	}
	s.deleteJobLocked(id)
	return s.maybeCompactLocked()
}

func (s *WALStore) deleteJobLocked(id uuid.UUID) {
	delete(s.jobs, id)

	deletedRuns := make(map[uuid.UUID]struct{})
	for runID, r := range s.runs {
		if r.JobID == id {
			deletedRuns[runID] = struct{}{}
			delete(s.runs, runID)
			delete(s.logs, runID)
		}
	}
	for i := range s.alertEvents {
		if s.alertEvents[i].JobID != nil && *s.alertEvents[i].JobID == id {
			s.alertEvents[i].JobID = nil
		}
		if s.alertEvents[i].RunID != nil {
			if _, ok := deletedRuns[*s.alertEvents[i].RunID]; ok {
				s.alertEvents[i].RunID = nil
			}
		}
	}
	now := time.Now().UTC()
	for otherID, job := range s.jobs {
		if len(job.DependsOn) == 0 {
			continue
		}
		filtered := job.DependsOn[:0]
		changed := false
		for _, dep := range job.DependsOn {
			if dep == id {
				changed = true
				continue
			}
			filtered = append(filtered, dep)
		}
		if changed {
			cp := make([]uuid.UUID, len(filtered))
			copy(cp, filtered)
			job.DependsOn = cp
			job.UpdatedAt = now
			s.jobs[otherID] = job
		}
	}
}

func (s *WALStore) ListDueJobs(_ context.Context, now time.Time, limit int) ([]model.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var due []model.Job
	for _, job := range s.jobs {
		if !job.Enabled || job.NextRunAt == nil || job.NextRunAt.After(now) {
			continue
		}
		due = append(due, cloneJob(job))
	}
	sort.Slice(due, func(i, j int) bool {
		return due[i].NextRunAt.Before(*due[j].NextRunAt)
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	return due, nil
}

func (s *WALStore) UpdateJobNextRun(_ context.Context, jobID uuid.UUID, prevNextRun, newNextRun time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[jobID]
	if !ok || job.NextRunAt == nil || !job.NextRunAt.Equal(prevNextRun) {
		return false, nil
	}
	next := newNextRun.UTC()
	job.NextRunAt = &next
	job.UpdatedAt = time.Now().UTC()
	if err := s.appendWALocked(walEntry{Op: opPutJob, Job: &job}); err != nil {
		return false, err
	}
	s.jobs[jobID] = cloneJob(job)
	if err := s.maybeCompactLocked(); err != nil {
		return true, err
	}
	return true, nil
}

func (s *WALStore) HasActiveRun(_ context.Context, jobID uuid.UUID) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.runs {
		if r.JobID == jobID && (r.Status == model.RunPending || r.Status == model.RunRunning) {
			return true, nil
		}
	}
	return false, nil
}

func (s *WALStore) CancelActiveRuns(_ context.Context, jobID uuid.UUID, reason string) ([]uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	var ids []uuid.UUID
	for id, r := range s.runs {
		if r.JobID == jobID && (r.Status == model.RunPending || r.Status == model.RunRunning) {
			r.Status = model.RunCanceled
			r.ErrorMessage = reason
			r.LeaseUntil = nil
			r.FinishedAt = &now
			if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
				return nil, err
			}
			s.runs[id] = cloneRun(r)
			ids = append(ids, id)
		}
	}
	if len(ids) > 0 {
		if err := s.maybeCompactLocked(); err != nil {
			return ids, err
		}
	}
	return ids, nil
}

func (s *WALStore) CreateRun(_ context.Context, run model.JobRun) (model.JobRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if run.ID == uuid.Nil {
		run.ID = uuid.New()
	}
	if run.Attempt <= 0 {
		run.Attempt = 1
	}
	if run.TriggerType == model.TriggerSchedule {
		for _, existing := range s.runs {
			if existing.JobID == run.JobID &&
				existing.TriggerType == model.TriggerSchedule &&
				existing.ScheduledAt.Equal(run.ScheduledAt) {
				return model.JobRun{}, false, nil
			}
		}
	}
	run.CreatedAt = time.Now().UTC()
	if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &run}); err != nil {
		return model.JobRun{}, false, err
	}
	s.runs[run.ID] = cloneRun(run)
	if err := s.maybeCompactLocked(); err != nil {
		return cloneRun(run), true, err
	}
	return cloneRun(run), true, nil
}

func (s *WALStore) ClaimPendingRuns(_ context.Context, workerID string, now time.Time, leaseDuration time.Duration, limit int) ([]model.JobRun, error) {
	if limit <= 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var candidates []model.JobRun
	for _, r := range s.runs {
		if r.Status != model.RunPending || r.ScheduledAt.After(now) {
			continue
		}
		job, ok := s.jobs[r.JobID]
		if !ok || len(job.TargetLabels) != 0 {
			continue
		}
		candidates = append(candidates, r)
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].ScheduledAt.Before(candidates[j].ScheduledAt)
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	leaseUntil := now.Add(leaseDuration).UTC()
	started := now.UTC()
	claimed := make([]model.JobRun, 0, len(candidates))
	for _, r := range candidates {
		r.Status = model.RunRunning
		r.WorkerID = workerID
		r.LeaseUntil = &leaseUntil
		if r.StartedAt == nil {
			r.StartedAt = &started
		}
		if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
			return nil, err
		}
		s.runs[r.ID] = cloneRun(r)
		claimed = append(claimed, cloneRun(r))
	}
	if len(claimed) > 0 {
		if err := s.maybeCompactLocked(); err != nil {
			return claimed, err
		}
	}
	return claimed, nil
}

func (s *WALStore) ClaimPendingRunsForAgent(
	_ context.Context,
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
	s.mu.Lock()
	defer s.mu.Unlock()

	var candidates []model.JobRun
	for _, r := range s.runs {
		if r.Status != model.RunPending || r.ScheduledAt.After(now) {
			continue
		}
		job, ok := s.jobs[r.JobID]
		if !ok || len(job.TargetLabels) == 0 {
			continue
		}
		if !shellEnabled && job.Kind == model.JobKindShell {
			continue
		}
		if !model.LabelsMatch(agentLabels, job.TargetLabels) {
			continue
		}
		candidates = append(candidates, r)
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].ScheduledAt.Before(candidates[j].ScheduledAt)
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	leaseUntil := now.Add(leaseDuration).UTC()
	started := now.UTC()
	claimed := make([]model.JobRun, 0, len(candidates))
	for _, r := range candidates {
		r.Status = model.RunRunning
		r.WorkerID = workerID
		r.LeaseUntil = &leaseUntil
		if r.StartedAt == nil {
			r.StartedAt = &started
		}
		if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
			return nil, err
		}
		s.runs[r.ID] = cloneRun(r)
		claimed = append(claimed, cloneRun(r))
	}
	if len(claimed) > 0 {
		if err := s.maybeCompactLocked(); err != nil {
			return claimed, err
		}
	}
	return claimed, nil
}

func (s *WALStore) RequeueRun(_ context.Context, runID uuid.UUID, expectedWorkerID, reason string, nextScheduledAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok || r.Status != model.RunRunning || r.WorkerID != expectedWorkerID {
		return false, nil
	}
	r.Status = model.RunPending
	r.WorkerID = ""
	r.LeaseUntil = nil
	r.Attempt++
	r.ScheduledAt = nextScheduledAt.UTC()
	r.ErrorMessage = reason
	if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
		return false, err
	}
	s.runs[runID] = cloneRun(r)
	if err := s.maybeCompactLocked(); err != nil {
		return true, err
	}
	return true, nil
}

func (s *WALStore) RenewLease(_ context.Context, runID uuid.UUID, workerID string, leaseUntil time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok || r.Status != model.RunRunning || r.WorkerID != workerID {
		return false, nil
	}
	lu := leaseUntil.UTC()
	r.LeaseUntil = &lu
	if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
		return false, err
	}
	s.runs[runID] = cloneRun(r)
	if err := s.maybeCompactLocked(); err != nil {
		return true, err
	}
	return true, nil
}

func (s *WALStore) CompleteRun(_ context.Context, runID uuid.UUID, status model.RunStatus, exitCode *int, errMsg string, finishedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[runID]
	if !ok || r.Status != model.RunRunning {
		return nil
	}
	r.Status = status
	if exitCode != nil {
		ec := *exitCode
		r.ExitCode = &ec
	} else {
		r.ExitCode = nil
	}
	r.ErrorMessage = errMsg
	r.LeaseUntil = nil
	ft := finishedAt.UTC()
	r.FinishedAt = &ft
	if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
		return err
	}
	s.runs[runID] = cloneRun(r)
	return s.maybeCompactLocked()
}

func (s *WALStore) ReapExpiredLeases(_ context.Context, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var count int64
	ft := now.UTC()
	for id, r := range s.runs {
		if r.Status == model.RunRunning && r.LeaseUntil != nil && r.LeaseUntil.Before(now) {
			r.Status = model.RunFailed
			r.ErrorMessage = "worker lease expired"
			r.LeaseUntil = nil
			r.FinishedAt = &ft
			if err := s.appendWALocked(walEntry{Op: opPutRun, Run: &r}); err != nil {
				return count, err
			}
			s.runs[id] = cloneRun(r)
			count++
		}
	}
	if count > 0 {
		if err := s.maybeCompactLocked(); err != nil {
			return count, err
		}
	}
	return count, nil
}

func (s *WALStore) GetRun(_ context.Context, runID uuid.UUID) (model.JobRun, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.runs[runID]
	if !ok {
		return model.JobRun{}, ErrNotFound
	}
	out := cloneRun(r)
	if job, ok := s.jobs[out.JobID]; ok {
		out.JobName = job.Name
	}
	return out, nil
}

func (s *WALStore) GetPreviousTerminalRun(_ context.Context, jobID, excludeRunID uuid.UUID) (model.JobRun, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best *model.JobRun
	var bestTime time.Time
	for _, r := range s.runs {
		if r.JobID != jobID || r.ID == excludeRunID || !r.Status.IsTerminal() {
			continue
		}
		t := r.CreatedAt
		if r.FinishedAt != nil {
			t = *r.FinishedAt
		}
		if best == nil || t.After(bestTime) {
			cp := cloneRun(r)
			best = &cp
			bestTime = t
		}
	}
	if best == nil {
		return model.JobRun{}, ErrNotFound
	}
	if job, ok := s.jobs[best.JobID]; ok {
		best.JobName = job.Name
	}
	return *best, nil
}

func (s *WALStore) ListJobRuns(_ context.Context, jobID uuid.UUID, limit int) ([]model.JobRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.JobRun
	jobName := ""
	if j, ok := s.jobs[jobID]; ok {
		jobName = j.Name
	}
	for _, r := range s.runs {
		if r.JobID != jobID {
			continue
		}
		cp := cloneRun(r)
		if cp.JobName == "" {
			cp.JobName = jobName
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *WALStore) ListRecentRuns(_ context.Context, limit int) ([]model.JobRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 60
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.JobRun, 0, len(s.runs))
	for _, r := range s.runs {
		cp := cloneRun(r)
		if j, ok := s.jobs[cp.JobID]; ok {
			cp.JobName = j.Name
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *WALStore) AppendRunLog(_ context.Context, entry model.RunLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.logs[entry.RunID] {
		if existing.Seq == entry.Seq {
			return nil
		}
	}
	s.nextLogID++
	entry.ID = s.nextLogID
	if err := s.appendWALocked(walEntry{Op: opAppendLog, Log: &entry}); err != nil {
		return err
	}
	s.appendLogLocked(entry)
	return s.maybeCompactLocked()
}

func (s *WALStore) appendLogLocked(entry model.RunLog) {
	for _, existing := range s.logs[entry.RunID] {
		if existing.Seq == entry.Seq {
			return
		}
	}
	if entry.ID > s.nextLogID {
		s.nextLogID = entry.ID
	}
	s.logs[entry.RunID] = append(s.logs[entry.RunID], entry)
}

func (s *WALStore) ListRunLogs(_ context.Context, runID uuid.UUID, afterSeq int64, limit int) ([]model.RunLog, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries := s.logs[runID]
	var out []model.RunLog
	for _, e := range entries {
		if e.Seq > afterSeq {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *WALStore) UpsertSecret(_ context.Context, sec model.Secret) (model.Secret, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for id, existing := range s.secrets {
		if existing.Name == sec.Name {
			sec.ID = id
			sec.CreatedAt = existing.CreatedAt
			sec.UpdatedAt = now
			if err := s.appendWALocked(walEntry{Op: opPutSecret, Secret: &sec}); err != nil {
				return model.Secret{}, err
			}
			s.secrets[id] = sec
			if err := s.maybeCompactLocked(); err != nil {
				return model.Secret{}, err
			}
			return sec, nil
		}
	}
	if sec.ID == uuid.Nil {
		sec.ID = uuid.New()
	}
	sec.CreatedAt = now
	sec.UpdatedAt = now
	if err := s.appendWALocked(walEntry{Op: opPutSecret, Secret: &sec}); err != nil {
		return model.Secret{}, err
	}
	s.secrets[sec.ID] = sec
	if err := s.maybeCompactLocked(); err != nil {
		return model.Secret{}, err
	}
	return sec, nil
}

func (s *WALStore) ListSecrets(_ context.Context) ([]model.Secret, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Secret, 0, len(s.secrets))
	for _, sec := range s.secrets {
		sec.Ciphertext = ""
		out = append(out, sec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (s *WALStore) GetSecretsByNames(_ context.Context, names []string) ([]model.Secret, error) {
	if len(names) == 0 {
		return nil, nil
	}
	want := make(map[string]struct{}, len(names))
	for _, n := range names {
		want[n] = struct{}{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.Secret
	for _, sec := range s.secrets {
		if _, ok := want[sec.Name]; ok {
			out = append(out, sec)
		}
	}
	return out, nil
}

func (s *WALStore) DeleteSecret(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.secrets[id]; !ok {
		return ErrNotFound
	}
	if err := s.appendWALocked(walEntry{Op: opDeleteSecret, SecretID: &id}); err != nil {
		return err
	}
	delete(s.secrets, id)
	return s.maybeCompactLocked()
}

func (s *WALStore) CreateAlertChannel(_ context.Context, ch model.AlertChannel) (model.AlertChannel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.alertChannels {
		if existing.Name == ch.Name {
			return model.AlertChannel{}, fmt.Errorf("%w: alert channel %q already exists", ErrConflict, ch.Name)
		}
	}
	if ch.ID == uuid.Nil {
		ch.ID = uuid.New()
	}
	now := time.Now().UTC()
	ch.CreatedAt = now
	ch.UpdatedAt = now
	if err := s.appendWALocked(walEntry{Op: opPutAlertChannel, AlertChannel: &ch}); err != nil {
		return model.AlertChannel{}, err
	}
	s.alertChannels[ch.ID] = ch
	if err := s.maybeCompactLocked(); err != nil {
		return model.AlertChannel{}, err
	}
	return ch, nil
}

func (s *WALStore) GetAlertChannel(_ context.Context, id uuid.UUID) (model.AlertChannel, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ch, ok := s.alertChannels[id]
	if !ok {
		return model.AlertChannel{}, ErrNotFound
	}
	return ch, nil
}

func (s *WALStore) ListAlertChannels(_ context.Context) ([]model.AlertChannel, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.AlertChannel, 0, len(s.alertChannels))
	for _, ch := range s.alertChannels {
		out = append(out, ch)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

func (s *WALStore) GetAlertChannelsByIDs(_ context.Context, ids []uuid.UUID) ([]model.AlertChannel, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.AlertChannel
	for _, id := range ids {
		if ch, ok := s.alertChannels[id]; ok {
			out = append(out, ch)
		}
	}
	return out, nil
}

func (s *WALStore) DeleteAlertChannel(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.alertChannels[id]; !ok {
		return ErrNotFound
	}
	if err := s.appendWALocked(walEntry{Op: opDelAlertChannel, ChannelID: &id}); err != nil {
		return err
	}
	delete(s.alertChannels, id)
	return s.maybeCompactLocked()
}

func (s *WALStore) CreateAlertEvent(_ context.Context, ev model.AlertEvent) (model.AlertEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	if err := s.appendWALocked(walEntry{Op: opPutAlertEvent, AlertEvent: &ev}); err != nil {
		return model.AlertEvent{}, err
	}
	s.alertEvents = append(s.alertEvents, ev)
	if err := s.maybeCompactLocked(); err != nil {
		return model.AlertEvent{}, err
	}
	return ev, nil
}

func (s *WALStore) ListAlertEvents(_ context.Context, limit int) ([]model.AlertEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := append([]model.AlertEvent(nil), s.alertEvents...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *WALStore) UpsertAgentOnline(_ context.Context, ag model.Agent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := ag.LastHeartbeatAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ag.Status = model.AgentOnline
	ag.LastHeartbeatAt = now
	ag.ConnectedAt = now
	ag.DisconnectedAt = nil
	if ag.Labels == nil {
		ag.Labels = map[string]string{}
	}
	if err := s.appendWALocked(walEntry{Op: opPutAgent, Agent: &ag}); err != nil {
		return err
	}
	s.agents[ag.ID] = cloneAgent(ag)
	return s.maybeCompactLocked()
}

func (s *WALStore) UpdateAgentHeartbeat(_ context.Context, agentID string, activeRuns int, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ag := s.agents[agentID]
	ag.ID = agentID
	ag.ActiveRuns = activeRuns
	ag.LastHeartbeatAt = at.UTC()
	ag.Status = model.AgentOnline
	ag.DisconnectedAt = nil
	if ag.Labels == nil {
		ag.Labels = map[string]string{}
	}
	if err := s.appendWALocked(walEntry{Op: opPutAgent, Agent: &ag}); err != nil {
		return err
	}
	s.agents[agentID] = cloneAgent(ag)
	return s.maybeCompactLocked()
}

func (s *WALStore) MarkAgentOffline(_ context.Context, agentID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ag := s.agents[agentID]
	ag.ID = agentID
	ag.Status = model.AgentOffline
	ag.ActiveRuns = 0
	dt := at.UTC()
	ag.DisconnectedAt = &dt
	if ag.Labels == nil {
		ag.Labels = map[string]string{}
	}
	if err := s.appendWALocked(walEntry{Op: opPutAgent, Agent: &ag}); err != nil {
		return err
	}
	s.agents[agentID] = cloneAgent(ag)
	return s.maybeCompactLocked()
}

func (s *WALStore) ListAgents(_ context.Context) ([]model.Agent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Agent, 0, len(s.agents))
	for _, ag := range s.agents {
		out = append(out, cloneAgent(ag))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Status != out[j].Status {
			return out[i].Status == model.AgentOnline
		}
		return out[i].LastHeartbeatAt.After(out[j].LastHeartbeatAt)
	})
	return out, nil
}

func normalizeJobDefaults(job model.Job) model.Job {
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
	return job
}

func cloneJob(job model.Job) model.Job {
	job = normalizeJobDefaults(job)
	if len(job.Spec) > 0 {
		spec := make([]byte, len(job.Spec))
		copy(spec, job.Spec)
		job.Spec = spec
	}
	if len(job.AlertChannelIDs) > 0 {
		ids := make([]uuid.UUID, len(job.AlertChannelIDs))
		copy(ids, job.AlertChannelIDs)
		job.AlertChannelIDs = ids
	}
	if len(job.DependsOn) > 0 {
		deps := make([]uuid.UUID, len(job.DependsOn))
		copy(deps, job.DependsOn)
		job.DependsOn = deps
	}
	labels := make(map[string]string, len(job.TargetLabels))
	for k, v := range job.TargetLabels {
		labels[k] = v
	}
	job.TargetLabels = labels
	if job.NextRunAt != nil {
		t := *job.NextRunAt
		job.NextRunAt = &t
	}
	return job
}

func cloneRun(r model.JobRun) model.JobRun {
	if r.ParentRunID != nil {
		p := *r.ParentRunID
		r.ParentRunID = &p
	}
	if r.LeaseUntil != nil {
		t := *r.LeaseUntil
		r.LeaseUntil = &t
	}
	if r.ExitCode != nil {
		ec := *r.ExitCode
		r.ExitCode = &ec
	}
	if r.StartedAt != nil {
		t := *r.StartedAt
		r.StartedAt = &t
	}
	if r.FinishedAt != nil {
		t := *r.FinishedAt
		r.FinishedAt = &t
	}
	return r
}

func cloneAgent(ag model.Agent) model.Agent {
	labels := make(map[string]string, len(ag.Labels))
	for k, v := range ag.Labels {
		labels[k] = v
	}
	ag.Labels = labels
	if ag.DisconnectedAt != nil {
		t := *ag.DisconnectedAt
		ag.DisconnectedAt = &t
	}
	return ag
}
