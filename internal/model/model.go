package model

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type JobKind string

const (
	JobKindHTTPProbe JobKind = "http_probe"
	JobKindShell     JobKind = "shell"
)

func (k JobKind) Valid() bool {
	return k == JobKindHTTPProbe || k == JobKindShell
}

type OverlapPolicy string

const (
	OverlapSkip    OverlapPolicy = "skip"
	OverlapQueue   OverlapPolicy = "queue"
	OverlapReplace OverlapPolicy = "replace"
)

func (p OverlapPolicy) Valid() bool {
	return p == OverlapSkip || p == OverlapQueue || p == OverlapReplace
}

type TriggerType string

const (
	TriggerSchedule TriggerType = "schedule"
	TriggerManual   TriggerType = "manual"
	TriggerDAG      TriggerType = "dag"
)

type TriggerCondition string

const (
	TriggerConditionOnSuccess TriggerCondition = "on_success"
	TriggerConditionOnFailure TriggerCondition = "on_failure"
	TriggerConditionAlways    TriggerCondition = "always"
)

func (c TriggerCondition) Valid() bool {
	return c == TriggerConditionOnSuccess || c == TriggerConditionOnFailure || c == TriggerConditionAlways
}

type RunStatus string

const (
	RunPending   RunStatus = "pending"
	RunRunning   RunStatus = "running"
	RunSucceeded RunStatus = "succeeded"
	RunFailed    RunStatus = "failed"
	RunTimedOut  RunStatus = "timed_out"
	RunCanceled  RunStatus = "canceled"
)

func (s RunStatus) IsTerminal() bool {
	switch s {
	case RunSucceeded, RunFailed, RunTimedOut, RunCanceled:
		return true
	default:
		return false
	}
}

type LogStream string

const (
	LogStdout LogStream = "stdout"
	LogStderr LogStream = "stderr"
	LogSystem LogStream = "system"
)

// HTTPProbeSpec defines an HTTP availability & content probe.
type HTTPProbeSpec struct {
	URL            string            `json:"url"`
	Method         string            `json:"method,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	Body           string            `json:"body,omitempty"`
	ExpectedStatus int               `json:"expected_status,omitempty"`
	BodyContains   string            `json:"body_contains,omitempty"`
}

// ShellSpec defines a local command execution task (requires TAKT_ENABLE_SHELL=true).
type ShellSpec struct {
	Command string            `json:"command"`
	WorkDir string            `json:"work_dir,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

type Job struct {
	ID               uuid.UUID         `json:"id"`
	Name             string            `json:"name"`
	Kind             JobKind           `json:"kind"`
	Schedule         string            `json:"schedule"`
	Timezone         string            `json:"timezone"`
	OverlapPolicy    OverlapPolicy     `json:"overlap_policy"`
	TimeoutSeconds   int               `json:"timeout_seconds"`
	MaxRetries       int               `json:"max_retries"`
	Spec             json.RawMessage   `json:"spec"`
	Enabled          bool              `json:"enabled"`
	AlertChannelIDs  []uuid.UUID       `json:"alert_channel_ids"`
	AlertOnRecovery  bool              `json:"alert_on_recovery"`
	TargetLabels     map[string]string `json:"target_labels"`
	DependsOn        []uuid.UUID       `json:"depends_on"`
	TriggerCondition TriggerCondition  `json:"trigger_condition"`
	NextRunAt        *time.Time        `json:"next_run_at,omitempty"`
	CreatedAt        time.Time         `json:"created_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

type JobRun struct {
	ID           uuid.UUID   `json:"id"`
	JobID        uuid.UUID   `json:"job_id"`
	JobName      string      `json:"job_name,omitempty"`
	ParentRunID  *uuid.UUID  `json:"parent_run_id,omitempty"`
	TriggerType  TriggerType `json:"trigger_type"`
	ScheduledAt  time.Time   `json:"scheduled_at"`
	Status       RunStatus   `json:"status"`
	Attempt      int         `json:"attempt"`
	WorkerID     string      `json:"worker_id,omitempty"`
	LeaseUntil   *time.Time  `json:"lease_until,omitempty"`
	ExitCode     *int        `json:"exit_code,omitempty"`
	ErrorMessage string      `json:"error_message,omitempty"`
	StartedAt    *time.Time  `json:"started_at,omitempty"`
	FinishedAt   *time.Time  `json:"finished_at,omitempty"`
	CreatedAt    time.Time   `json:"created_at"`
}

type RunLog struct {
	ID        int64     `json:"id,omitempty"`
	RunID     uuid.UUID `json:"run_id"`
	Seq       int64     `json:"seq"`
	Stream    LogStream `json:"stream"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// Secret stores encrypted key-value metadata. Ciphertext is never serialized to JSON responses.
type Secret struct {
	ID          uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Ciphertext  string    `json:"-"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type AlertChannelKind string

const (
	AlertChannelWebhook  AlertChannelKind = "webhook"
	AlertChannelFeishu   AlertChannelKind = "feishu"
	AlertChannelDingTalk AlertChannelKind = "dingtalk"
	AlertChannelTelegram AlertChannelKind = "telegram"
)

func (k AlertChannelKind) Valid() bool {
	switch k {
	case AlertChannelWebhook, AlertChannelFeishu, AlertChannelDingTalk, AlertChannelTelegram:
		return true
	default:
		return false
	}
}

// AlertChannelConfig holds channel-specific delivery parameters (encrypted at rest).
type AlertChannelConfig struct {
	URL      string `json:"url,omitempty"`
	Secret   string `json:"secret,omitempty"`
	BotToken string `json:"bot_token,omitempty"`
	ChatID   string `json:"chat_id,omitempty"`
}

type AlertChannel struct {
	ID               uuid.UUID        `json:"id"`
	Name             string           `json:"name"`
	Kind             AlertChannelKind `json:"kind"`
	ConfigCiphertext string           `json:"-"`
	TargetHint       string           `json:"target_hint,omitempty"`
	Enabled          bool             `json:"enabled"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

type AlertEventType string

const (
	AlertEventFailed    AlertEventType = "failed"
	AlertEventTimedOut  AlertEventType = "timed_out"
	AlertEventRecovered AlertEventType = "recovered"
	AlertEventTest      AlertEventType = "test"
)

type AlertDeliveryStatus string

const (
	AlertStatusSent       AlertDeliveryStatus = "sent"
	AlertStatusSuppressed AlertDeliveryStatus = "suppressed"
	AlertStatusFailed     AlertDeliveryStatus = "failed"
)

type AlertEvent struct {
	ID           uuid.UUID           `json:"id"`
	JobID        *uuid.UUID          `json:"job_id,omitempty"`
	JobName      string              `json:"job_name,omitempty"`
	RunID        *uuid.UUID          `json:"run_id,omitempty"`
	ChannelID    *uuid.UUID          `json:"channel_id,omitempty"`
	ChannelName  string              `json:"channel_name,omitempty"`
	EventType    AlertEventType      `json:"event_type"`
	Status       AlertDeliveryStatus `json:"status"`
	Message      string              `json:"message,omitempty"`
	ErrorMessage string              `json:"error_message,omitempty"`
	CreatedAt    time.Time           `json:"created_at"`
}

type AgentStatus string

const (
	AgentOnline  AgentStatus = "online"
	AgentOffline AgentStatus = "offline"
)

// Agent describes a remote gRPC worker node connected to the Takt server.
type Agent struct {
	ID              string            `json:"id"`
	Hostname        string            `json:"hostname"`
	Version         string            `json:"version"`
	Labels          map[string]string `json:"labels"`
	Concurrency     int               `json:"concurrency"`
	ActiveRuns      int               `json:"active_runs"`
	ShellEnabled    bool              `json:"shell_enabled"`
	Status          AgentStatus       `json:"status"`
	LastHeartbeatAt time.Time         `json:"last_heartbeat_at"`
	ConnectedAt     time.Time         `json:"connected_at"`
	DisconnectedAt  *time.Time        `json:"disconnected_at,omitempty"`
}

// LabelsMatch reports whether an agent's labels satisfy all required target labels.
func LabelsMatch(agentLabels, targetLabels map[string]string) bool {
	if len(targetLabels) == 0 {
		return true
	}
	for k, v := range targetLabels {
		if agentLabels[k] != v {
			return false
		}
	}
	return true
}

func (j Job) DecodeHTTPProbeSpec() (HTTPProbeSpec, error) {
	if j.Kind != JobKindHTTPProbe {
		return HTTPProbeSpec{}, fmt.Errorf("job kind %q is not %q", j.Kind, JobKindHTTPProbe)
	}
	var spec HTTPProbeSpec
	if err := json.Unmarshal(j.Spec, &spec); err != nil {
		return HTTPProbeSpec{}, fmt.Errorf("invalid http_probe spec: %w", err)
	}
	return spec, nil
}

func (j Job) DecodeShellSpec() (ShellSpec, error) {
	if j.Kind != JobKindShell {
		return ShellSpec{}, fmt.Errorf("job kind %q is not %q", j.Kind, JobKindShell)
	}
	var spec ShellSpec
	if err := json.Unmarshal(j.Spec, &spec); err != nil {
		return ShellSpec{}, fmt.Errorf("invalid shell spec: %w", err)
	}
	return spec, nil
}
