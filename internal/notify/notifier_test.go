package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/model"
)

func TestSlidingWindowLimiter(t *testing.T) {
	limiter := NewSlidingWindowLimiter(time.Minute, 2)
	base := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	if !limiter.Allow("job1:ch1", base) {
		t.Fatalf("1st event should be allowed")
	}
	if !limiter.Allow("job1:ch1", base.Add(10*time.Second)) {
		t.Fatalf("2nd event should be allowed")
	}
	if limiter.Allow("job1:ch1", base.Add(20*time.Second)) {
		t.Fatalf("3rd event inside window should be suppressed")
	}
	// Different channel key is independent.
	if !limiter.Allow("job1:ch2", base.Add(20*time.Second)) {
		t.Fatalf("independent channel should be allowed")
	}
	// Once 1st event slides outside the window, a new event is allowed.
	if !limiter.Allow("job1:ch1", base.Add(61*time.Second)) {
		t.Fatalf("event after window slide should be allowed")
	}
}

func TestDispatcher_SSRFBlockedAndRecoveryBypass(t *testing.T) {
	d := NewDispatcher(false, time.Minute, 1)
	err := d.ValidateConfig(model.AlertChannelWebhook, model.AlertChannelConfig{
		URL: "http://127.0.0.1:9999/hook",
	})
	if !errors.Is(err, executor.ErrSSRFBlocked) {
		t.Fatalf("expected ErrSSRFBlocked for private webhook, got %v", err)
	}

	now := time.Now().UTC()
	if !d.Allow("j1", "c1", model.AlertEventFailed, now) {
		t.Fatalf("first failure should pass")
	}
	if d.Allow("j1", "c1", model.AlertEventFailed, now.Add(time.Second)) {
		t.Fatalf("second failure should be throttled")
	}
	if !d.Allow("j1", "c1", model.AlertEventRecovered, now.Add(2*time.Second)) {
		t.Fatalf("recovery notification must bypass failure throttling")
	}
}

func TestDispatcher_SendAllChannelKinds(t *testing.T) {
	var received []struct {
		path      string
		query     string
		signature string
		body      string
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received = append(received, struct {
			path      string
			query     string
			signature string
			body      string
		}{
			path:      r.URL.Path,
			query:     r.URL.RawQuery,
			signature: r.Header.Get("X-Takt-Signature"),
			body:      string(b),
		})
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d := NewDispatcher(true, time.Minute, 10)
	msg := Message{
		EventType: model.AlertEventFailed,
		JobID:     "job-1",
		JobName:   "health-check",
		RunID:     "run-1",
		Status:    "failed",
		Summary:   "HTTP 503",
		Timestamp: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC),
	}

	// 1. Webhook with HMAC signature.
	if err := d.Send(context.Background(), model.AlertChannelWebhook, model.AlertChannelConfig{
		URL:    srv.URL + "/webhook",
		Secret: "hook-secret",
	}, msg); err != nil {
		t.Fatalf("webhook send failed: %v", err)
	}

	// 2. Feishu with sign.
	if err := d.Send(context.Background(), model.AlertChannelFeishu, model.AlertChannelConfig{
		URL:    srv.URL + "/feishu",
		Secret: "feishu-secret",
	}, msg); err != nil {
		t.Fatalf("feishu send failed: %v", err)
	}

	// 3. DingTalk with query timestamp+sign.
	if err := d.Send(context.Background(), model.AlertChannelDingTalk, model.AlertChannelConfig{
		URL:    srv.URL + "/dingtalk?access_token=abc",
		Secret: "SEC-test",
	}, msg); err != nil {
		t.Fatalf("dingtalk send failed: %v", err)
	}

	// 4. Telegram.
	if err := d.Send(context.Background(), model.AlertChannelTelegram, model.AlertChannelConfig{
		URL:      srv.URL,
		BotToken: "12345:TOKEN",
		ChatID:   "-100999",
	}, msg); err != nil {
		t.Fatalf("telegram send failed: %v", err)
	}

	if len(received) != 4 {
		t.Fatalf("expected 4 requests, got %d", len(received))
	}

	// Verify Webhook HMAC-SHA256.
	mac := hmac.New(sha256.New, []byte("hook-secret"))
	_, _ = mac.Write([]byte(received[0].body))
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if received[0].signature != wantSig {
		t.Fatalf("webhook signature mismatch: got %q, want %q", received[0].signature, wantSig)
	}

	// Verify Feishu payload includes sign.
	var feishuPayload map[string]any
	if err := json.Unmarshal([]byte(received[1].body), &feishuPayload); err != nil {
		t.Fatalf("decode feishu payload: %v", err)
	}
	if feishuPayload["sign"] == "" || feishuPayload["timestamp"] == "" {
		t.Fatalf("expected feishu timestamp and sign, got %v", feishuPayload)
	}

	// Verify DingTalk signed query string.
	if !strings.Contains(received[2].query, "timestamp=") || !strings.Contains(received[2].query, "sign=") {
		t.Fatalf("expected dingtalk signed query, got %q", received[2].query)
	}

	// Verify Telegram path and chat_id.
	if received[3].path != "/bot12345:TOKEN/sendMessage" || !strings.Contains(received[3].body, "-100999") {
		t.Fatalf("unexpected telegram call: path=%q body=%q", received[3].path, received[3].body)
	}
}
