package scheduler

import (
	"testing"
	"time"
)

func TestParseCronAndNext(t *testing.T) {
	base := time.Date(2026, 11, 28, 10, 15, 30, 0, time.UTC)

	tests := []struct {
		spec string
		want time.Time
	}{
		{"*/5 * * * *", time.Date(2026, 11, 28, 10, 20, 0, 0, time.UTC)},
		{"0 12 * * *", time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)},
		{"@hourly", time.Date(2026, 11, 28, 11, 0, 0, 0, time.UTC)},
		{"@daily", time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)},
		{"@every 10s", time.Date(2026, 11, 28, 10, 15, 40, 0, time.UTC)},
		{"0 0 * * 7", time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)}, // 2026-11-29 is Sunday
	}

	for _, tc := range tests {
		expr, err := ParseCron(tc.spec)
		if err != nil {
			t.Fatalf("ParseCron(%q) error: %v", tc.spec, err)
		}
		got := expr.Next(base)
		if !got.Equal(tc.want) {
			t.Errorf("ParseCron(%q).Next(%s) = %s, want %s", tc.spec, base, got, tc.want)
		}
	}
}

func TestParseCron_Invalid(t *testing.T) {
	invalid := []string{
		"",
		"* * *",
		"60 * * * *",
		"* 24 * * *",
		"* * * * */0",
		"@every 500ms",
		"@unknown",
	}
	for _, spec := range invalid {
		if _, err := ParseCron(spec); err == nil {
			t.Errorf("expected error for invalid cron %q", spec)
		}
	}
}
