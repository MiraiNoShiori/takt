package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/model"
)

// Message is the structured notification payload sent to an alert channel.
type Message struct {
	EventType model.AlertEventType `json:"event_type"`
	JobID     string               `json:"job_id,omitempty"`
	JobName   string               `json:"job_name"`
	RunID     string               `json:"run_id,omitempty"`
	Status    string               `json:"status"`
	Summary   string               `json:"summary"`
	Timestamp time.Time            `json:"timestamp"`
}

// Dispatcher delivers notifications to webhook, Feishu, DingTalk, and Telegram channels
// using Takt's SSRF-protected HTTP client and a sliding-window rate limiter.
type Dispatcher struct {
	allowPrivate bool
	client       *http.Client
	limiter      *SlidingWindowLimiter
}

func NewDispatcher(allowPrivate bool, rateWindow time.Duration, rateMax int) *Dispatcher {
	client := executor.NewSafeHTTPClient(allowPrivate)
	client.Timeout = 10 * time.Second
	return &Dispatcher{
		allowPrivate: allowPrivate,
		client:       client,
		limiter:      NewSlidingWindowLimiter(rateWindow, rateMax),
	}
}

// ValidateConfig checks channel parameters and enforces anti-SSRF URL validation.
func (d *Dispatcher) ValidateConfig(kind model.AlertChannelKind, cfg model.AlertChannelConfig) error {
	if !kind.Valid() {
		return fmt.Errorf("unsupported alert channel kind %q", kind)
	}
	switch kind {
	case model.AlertChannelWebhook, model.AlertChannelFeishu, model.AlertChannelDingTalk:
		if strings.TrimSpace(cfg.URL) == "" {
			return fmt.Errorf("%s channel requires url", kind)
		}
		if _, err := executor.ValidateProbeURL(cfg.URL, d.allowPrivate); err != nil {
			return err
		}
		return nil
	case model.AlertChannelTelegram:
		if strings.TrimSpace(cfg.BotToken) == "" {
			return fmt.Errorf("telegram channel requires bot_token")
		}
		if strings.TrimSpace(cfg.ChatID) == "" {
			return fmt.Errorf("telegram channel requires chat_id")
		}
		if strings.TrimSpace(cfg.URL) != "" {
			if _, err := executor.ValidateProbeURL(cfg.URL, d.allowPrivate); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported alert channel kind %q", kind)
	}
}

// TargetHint produces a safe, non-secret display summary for UI listings.
func TargetHint(kind model.AlertChannelKind, cfg model.AlertChannelConfig) string {
	switch kind {
	case model.AlertChannelTelegram:
		return "chat:" + strings.TrimSpace(cfg.ChatID)
	default:
		u, err := url.Parse(strings.TrimSpace(cfg.URL))
		if err != nil || u.Host == "" {
			return string(kind)
		}
		return u.Scheme + "://" + u.Host + "/..."
	}
}

// Allow checks the sliding-window rate limiter. Recovery and test notifications bypass failure throttling.
func (d *Dispatcher) Allow(jobID, channelID string, eventType model.AlertEventType, now time.Time) bool {
	if eventType == model.AlertEventRecovered || eventType == model.AlertEventTest {
		return true
	}
	key := jobID + ":" + channelID
	return d.limiter.Allow(key, now)
}

// Send delivers msg through the specified channel configuration.
func (d *Dispatcher) Send(ctx context.Context, kind model.AlertChannelKind, cfg model.AlertChannelConfig, msg Message) error {
	if err := d.ValidateConfig(kind, cfg); err != nil {
		return err
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}

	switch kind {
	case model.AlertChannelWebhook:
		return d.sendWebhook(ctx, cfg, msg)
	case model.AlertChannelFeishu:
		return d.sendFeishu(ctx, cfg, msg)
	case model.AlertChannelDingTalk:
		return d.sendDingTalk(ctx, cfg, msg)
	case model.AlertChannelTelegram:
		return d.sendTelegram(ctx, cfg, msg)
	default:
		return fmt.Errorf("unsupported alert channel kind %q", kind)
	}
}

func (d *Dispatcher) sendWebhook(ctx context.Context, cfg model.AlertChannelConfig, msg Message) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"Content-Type": "application/json",
		"User-Agent":   "Takt-Notifier/0.2",
	}
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		headers["X-Takt-Signature"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	return d.postJSON(ctx, cfg.URL, body, headers)
}

func (d *Dispatcher) sendFeishu(ctx context.Context, cfg model.AlertChannelConfig, msg Message) error {
	payload := map[string]any{
		"msg_type": "text",
		"content": map[string]string{
			"text": formatPlainText(msg),
		},
	}
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		ts := strconv.FormatInt(msg.Timestamp.Unix(), 10)
		stringToSign := ts + "\n" + secret
		mac := hmac.New(sha256.New, []byte(stringToSign))
		payload["timestamp"] = ts
		payload["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return d.postJSON(ctx, cfg.URL, body, map[string]string{"Content-Type": "application/json"})
}

func (d *Dispatcher) sendDingTalk(ctx context.Context, cfg model.AlertChannelConfig, msg Message) error {
	targetURL := cfg.URL
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		ts := strconv.FormatInt(msg.Timestamp.UnixMilli(), 10)
		stringToSign := ts + "\n" + secret
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(stringToSign))
		sign := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		sep := "?"
		if strings.Contains(targetURL, "?") {
			sep = "&"
		}
		targetURL = fmt.Sprintf("%s%stimestamp=%s&sign=%s", targetURL, sep, ts, sign)
	}
	payload := map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"title": fmt.Sprintf("[Takt] %s (%s)", msg.JobName, msg.EventType),
			"text":  formatMarkdown(msg),
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return d.postJSON(ctx, targetURL, body, map[string]string{"Content-Type": "application/json"})
}

func (d *Dispatcher) sendTelegram(ctx context.Context, cfg model.AlertChannelConfig, msg Message) error {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if baseURL == "" {
		baseURL = "https://api.telegram.org"
	}
	endpoint := fmt.Sprintf("%s/bot%s/sendMessage", baseURL, strings.TrimSpace(cfg.BotToken))
	payload := map[string]any{
		"chat_id": strings.TrimSpace(cfg.ChatID),
		"text":    formatPlainText(msg),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return d.postJSON(ctx, endpoint, body, map[string]string{"Content-Type": "application/json"})
}

func (d *Dispatcher) postJSON(ctx context.Context, targetURL string, body []byte, headers map[string]string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build alert request: %w", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("send alert: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("alert endpoint returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

func formatPlainText(msg Message) string {
	return fmt.Sprintf("[Takt %s] Job: %s\nStatus: %s\nRun: %s\nDetail: %s\nTime: %s",
		strings.ToUpper(string(msg.EventType)),
		msg.JobName,
		msg.Status,
		msg.RunID,
		msg.Summary,
		msg.Timestamp.UTC().Format(time.RFC3339),
	)
}

func formatMarkdown(msg Message) string {
	return fmt.Sprintf("### [Takt %s] %s\n- **Status**: %s\n- **Run**: `%s`\n- **Detail**: %s\n- **Time**: %s",
		strings.ToUpper(string(msg.EventType)),
		msg.JobName,
		msg.Status,
		msg.RunID,
		msg.Summary,
		msg.Timestamp.UTC().Format(time.RFC3339),
	)
}
