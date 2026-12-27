package config

import "testing"

func TestLoadSecurityDefaults(t *testing.T) {
	t.Setenv("TAKT_ENABLE_SHELL", "")
	t.Setenv("TAKT_HTTP_ALLOW_PRIVATE", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.EnableShell {
		t.Fatal("expected EnableShell to default to false")
	}
	if cfg.HTTPAllowPrivate {
		t.Fatal("expected HTTPAllowPrivate to default to false")
	}
	if cfg.WorkerConcurrency != 4 {
		t.Fatalf("expected default WorkerConcurrency=4, got %d", cfg.WorkerConcurrency)
	}
}

func TestLoadExplicitShellOptIn(t *testing.T) {
	t.Setenv("TAKT_ENABLE_SHELL", "true")
	t.Setenv("TAKT_WORKER_CONCURRENCY", "8")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if !cfg.EnableShell {
		t.Fatal("expected EnableShell=true when TAKT_ENABLE_SHELL=true")
	}
	if cfg.WorkerConcurrency != 8 {
		t.Fatalf("expected WorkerConcurrency=8, got %d", cfg.WorkerConcurrency)
	}
}

func TestLoadInvalidLeaseRenewInterval(t *testing.T) {
	t.Setenv("TAKT_LEASE_DURATION", "10s")
	t.Setenv("TAKT_LEASE_RENEW_INTERVAL", "15s")

	if _, err := Load(); err == nil {
		t.Fatal("expected error when TAKT_LEASE_RENEW_INTERVAL >= TAKT_LEASE_DURATION")
	}
}

func TestLoadAgentListenAddrAliasAndLocalDSN(t *testing.T) {
	t.Setenv("TAKT_AGENT_LISTEN_ADDR", ":9191")
	t.Setenv("TAKT_DATABASE_URL", "local://./data/takt.wal")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.GRPCAddr != ":9191" {
		t.Fatalf("expected GRPCAddr=:9191 from TAKT_AGENT_LISTEN_ADDR, got %q", cfg.GRPCAddr)
	}
	if !IsLocalDatabaseURL(cfg.DatabaseURL) {
		t.Fatalf("expected IsLocalDatabaseURL true for %q", cfg.DatabaseURL)
	}
	if IsLocalDatabaseURL("postgres://user:pass@localhost/takt") {
		t.Fatal("expected IsLocalDatabaseURL false for postgres DSN")
	}
}
