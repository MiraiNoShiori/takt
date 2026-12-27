package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings loaded from TAKT_* environment variables.
type Config struct {
	HTTPAddr           string
	DatabaseURL        string
	EnableShell        bool
	HTTPAllowPrivate   bool
	WorkerConcurrency  int
	SchedulerTick      time.Duration
	LeaseDuration      time.Duration
	LeaseRenewInterval time.Duration
	ShutdownGrace      time.Duration
	MaxOutputBytes     int
	InstanceID         string

	// M2 security, alerting, and optional multi-node logbus settings.
	SecretKey       string
	AuthToken       string
	AdminPassword   string
	SessionTTL      time.Duration
	AlertRateWindow time.Duration
	AlertRateMax    int
	RedisAddr       string
	RedisPassword   string
	RedisDB         int

	// M3/M4 distributed agent transport and observability settings.
	GRPCAddr       string
	AgentToken     string
	EnablePprof    bool
	MetricsEnabled bool
}

// AgentConfig holds runtime settings for the remote `takt agent` worker process.
type AgentConfig struct {
	ServerAddr       string
	AgentID          string
	Token            string
	Labels           map[string]string
	Concurrency      int
	Heartbeat        time.Duration
	ReconnectBackoff time.Duration
	EnableShell      bool
	HTTPAllowPrivate bool
	MaxOutputBytes   int
}

// Load reads TAKT_* environment variables with safe defaults.
func Load() (Config, error) {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "local"
	}

	cfg := Config{
		HTTPAddr:           envString("TAKT_HTTP_ADDR", ":8090"),
		DatabaseURL:        envString("TAKT_DATABASE_URL", "postgres://takt:takt@127.0.0.1:5432/takt?sslmode=disable"),
		EnableShell:        false, // Security default: explicitly opt-in only.
		HTTPAllowPrivate:   false, // Security default: anti-SSRF enabled.
		WorkerConcurrency:  4,
		SchedulerTick:      time.Second,
		LeaseDuration:      30 * time.Second,
		LeaseRenewInterval: 10 * time.Second,
		ShutdownGrace:      15 * time.Second,
		MaxOutputBytes:     1 << 20, // 1 MiB
		InstanceID:         envString("TAKT_INSTANCE_ID", fmt.Sprintf("takt-%s-%d", hostname, os.Getpid())),
		SecretKey:          envString("TAKT_SECRET_KEY", ""),
		AuthToken:          envString("TAKT_AUTH_TOKEN", ""),
		AdminPassword:      envString("TAKT_ADMIN_PASSWORD", ""),
		SessionTTL:         24 * time.Hour,
		AlertRateWindow:    5 * time.Minute,
		AlertRateMax:       3,
		RedisAddr:          envString("TAKT_REDIS_ADDR", ""),
		RedisPassword:      envString("TAKT_REDIS_PASSWORD", ""),
		RedisDB:            0,
		GRPCAddr:           envStringRawFallback("TAKT_GRPC_ADDR", "TAKT_AGENT_LISTEN_ADDR", ":9090"),
		AgentToken:         envString("TAKT_AGENT_TOKEN", ""),
		EnablePprof:        false, // Security default: pprof disabled unless explicitly enabled.
		MetricsEnabled:     true,
	}

	var err error
	if cfg.EnableShell, err = envBool("TAKT_ENABLE_SHELL", cfg.EnableShell); err != nil {
		return Config{}, err
	}
	if cfg.HTTPAllowPrivate, err = envBool("TAKT_HTTP_ALLOW_PRIVATE", cfg.HTTPAllowPrivate); err != nil {
		return Config{}, err
	}
	if cfg.WorkerConcurrency, err = envInt("TAKT_WORKER_CONCURRENCY", cfg.WorkerConcurrency); err != nil {
		return Config{}, err
	}
	if cfg.MaxOutputBytes, err = envInt("TAKT_MAX_OUTPUT_BYTES", cfg.MaxOutputBytes); err != nil {
		return Config{}, err
	}
	if cfg.SchedulerTick, err = envDuration("TAKT_SCHEDULER_TICK", cfg.SchedulerTick); err != nil {
		return Config{}, err
	}
	if cfg.LeaseDuration, err = envDuration("TAKT_LEASE_DURATION", cfg.LeaseDuration); err != nil {
		return Config{}, err
	}
	if cfg.LeaseRenewInterval, err = envDuration("TAKT_LEASE_RENEW_INTERVAL", cfg.LeaseRenewInterval); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownGrace, err = envDuration("TAKT_SHUTDOWN_GRACE", cfg.ShutdownGrace); err != nil {
		return Config{}, err
	}
	if cfg.SessionTTL, err = envDuration("TAKT_SESSION_TTL", cfg.SessionTTL); err != nil {
		return Config{}, err
	}
	if cfg.AlertRateWindow, err = envDuration("TAKT_ALERT_RATE_WINDOW", cfg.AlertRateWindow); err != nil {
		return Config{}, err
	}
	if cfg.AlertRateMax, err = envInt("TAKT_ALERT_RATE_MAX", cfg.AlertRateMax); err != nil {
		return Config{}, err
	}
	if cfg.RedisDB, err = envInt("TAKT_REDIS_DB", cfg.RedisDB); err != nil {
		return Config{}, err
	}
	if cfg.EnablePprof, err = envBool("TAKT_ENABLE_PPROF", cfg.EnablePprof); err != nil {
		return Config{}, err
	}
	if cfg.MetricsEnabled, err = envBool("TAKT_METRICS_ENABLED", cfg.MetricsEnabled); err != nil {
		return Config{}, err
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks internal invariants across configuration fields.
func (c Config) Validate() error {
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("TAKT_HTTP_ADDR must not be empty")
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("TAKT_DATABASE_URL must not be empty")
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("TAKT_WORKER_CONCURRENCY must be > 0")
	}
	if c.SchedulerTick <= 0 {
		return fmt.Errorf("TAKT_SCHEDULER_TICK must be > 0")
	}
	if c.LeaseDuration <= 0 {
		return fmt.Errorf("TAKT_LEASE_DURATION must be > 0")
	}
	if c.LeaseRenewInterval <= 0 || c.LeaseRenewInterval >= c.LeaseDuration {
		return fmt.Errorf("TAKT_LEASE_RENEW_INTERVAL must be > 0 and < TAKT_LEASE_DURATION")
	}
	if c.ShutdownGrace <= 0 {
		return fmt.Errorf("TAKT_SHUTDOWN_GRACE must be > 0")
	}
	if c.MaxOutputBytes <= 0 {
		return fmt.Errorf("TAKT_MAX_OUTPUT_BYTES must be > 0")
	}
	if c.SessionTTL <= 0 {
		return fmt.Errorf("TAKT_SESSION_TTL must be > 0")
	}
	if c.AlertRateWindow <= 0 {
		return fmt.Errorf("TAKT_ALERT_RATE_WINDOW must be > 0")
	}
	if c.AlertRateMax <= 0 {
		return fmt.Errorf("TAKT_ALERT_RATE_MAX must be > 0")
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("TAKT_REDIS_DB must be >= 0")
	}
	return nil
}

// AuthEnabled reports whether API/console authentication is enforced.
func (c Config) AuthEnabled() bool {
	return strings.TrimSpace(c.AuthToken) != "" || strings.TrimSpace(c.AdminPassword) != ""
}

// LoadAgent reads TAKT_* environment variables for `takt agent`.
func LoadAgent() (AgentConfig, error) {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker"
	}
	cfg := AgentConfig{
		ServerAddr:       envString("TAKT_SERVER_ADDR", "127.0.0.1:9090"),
		AgentID:          envString("TAKT_AGENT_ID", fmt.Sprintf("agent-%s-%d", hostname, os.Getpid())),
		Token:            envString("TAKT_AGENT_TOKEN", ""),
		Labels:           ParseLabels(envString("TAKT_AGENT_LABELS", "")),
		Concurrency:      4,
		Heartbeat:        10 * time.Second,
		ReconnectBackoff: 2 * time.Second,
		EnableShell:      false, // Security default: explicitly opt-in only.
		HTTPAllowPrivate: false, // Security default: anti-SSRF enabled.
		MaxOutputBytes:   1 << 20,
	}

	var err error
	if cfg.Concurrency, err = envInt("TAKT_AGENT_CONCURRENCY", cfg.Concurrency); err != nil {
		return AgentConfig{}, err
	}
	if cfg.Heartbeat, err = envDuration("TAKT_AGENT_HEARTBEAT", cfg.Heartbeat); err != nil {
		return AgentConfig{}, err
	}
	if cfg.ReconnectBackoff, err = envDuration("TAKT_AGENT_RECONNECT_BACKOFF", cfg.ReconnectBackoff); err != nil {
		return AgentConfig{}, err
	}
	if cfg.EnableShell, err = envBool("TAKT_ENABLE_SHELL", cfg.EnableShell); err != nil {
		return AgentConfig{}, err
	}
	if cfg.HTTPAllowPrivate, err = envBool("TAKT_HTTP_ALLOW_PRIVATE", cfg.HTTPAllowPrivate); err != nil {
		return AgentConfig{}, err
	}
	if cfg.MaxOutputBytes, err = envInt("TAKT_MAX_OUTPUT_BYTES", cfg.MaxOutputBytes); err != nil {
		return AgentConfig{}, err
	}

	if strings.TrimSpace(cfg.ServerAddr) == "" {
		return AgentConfig{}, fmt.Errorf("TAKT_SERVER_ADDR must not be empty")
	}
	if strings.TrimSpace(cfg.AgentID) == "" {
		return AgentConfig{}, fmt.Errorf("TAKT_AGENT_ID must not be empty")
	}
	if cfg.Concurrency <= 0 {
		return AgentConfig{}, fmt.Errorf("TAKT_AGENT_CONCURRENCY must be > 0")
	}
	if cfg.Heartbeat <= 0 {
		return AgentConfig{}, fmt.Errorf("TAKT_AGENT_HEARTBEAT must be > 0")
	}
	if cfg.ReconnectBackoff <= 0 {
		return AgentConfig{}, fmt.Errorf("TAKT_AGENT_RECONNECT_BACKOFF must be > 0")
	}
	if cfg.MaxOutputBytes <= 0 {
		return AgentConfig{}, fmt.Errorf("TAKT_MAX_OUTPUT_BYTES must be > 0")
	}
	return cfg, nil
}

// ParseLabels parses comma-separated key=value pairs into a normalized map.
func ParseLabels(raw string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			continue
		}
		out[k] = v
	}
	return out
}

// envStringRawFallback resolves the primary env var first, falling back to an alias env var, then fallback.
func envStringRawFallback(primary, alias, fallback string) string {
	if _, ok := os.LookupEnv(primary); ok {
		return envStringRaw(primary, fallback)
	}
	if _, ok := os.LookupEnv(alias); ok {
		return envStringRaw(alias, fallback)
	}
	return fallback
}

// IsLocalDatabaseURL reports whether dsn targets an embedded WAL/memory store instead of PostgreSQL.
func IsLocalDatabaseURL(dsn string) bool {
	lower := strings.ToLower(strings.TrimSpace(dsn))
	return strings.HasPrefix(lower, "local://") ||
		strings.HasPrefix(lower, "file://") ||
		strings.HasPrefix(lower, "memory://")
}
func envStringRaw(key, fallback string) string {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	trimmed := strings.TrimSpace(v)
	if strings.EqualFold(trimmed, "disabled") || strings.EqualFold(trimmed, "off") {
		return ""
	}
	return trimmed
}

func envString(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func envBool(key string, fallback bool) (bool, error) {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return false, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return b, nil
}

func envInt(key string, fallback int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return n, nil
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return d, nil
}
