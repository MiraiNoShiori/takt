package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
)

type HTTPProbeExecutor struct {
	allowPrivate   bool
	maxOutputBytes int
	client         *http.Client
}

func NewHTTPProbeExecutor(allowPrivate bool, maxOutputBytes int) *HTTPProbeExecutor {
	if maxOutputBytes <= 0 {
		maxOutputBytes = 1 << 20
	}
	return &HTTPProbeExecutor{
		allowPrivate:   allowPrivate,
		maxOutputBytes: maxOutputBytes,
		client:         NewSafeHTTPClient(allowPrivate),
	}
}

func (e *HTTPProbeExecutor) Validate(spec model.HTTPProbeSpec) error {
	urlToCheck := strings.TrimSpace(spec.URL)
	if strings.Contains(urlToCheck, "${{") {
		// Allow secret placeholders in query/path during job save; runtime Execute validates the expanded URL strictly.
		urlToCheck = replaceSecretPlaceholders(urlToCheck, "takt-placeholder")
	}
	if _, err := ValidateProbeURL(urlToCheck, e.allowPrivate); err != nil {
		return err
	}
	method := strings.ToUpper(strings.TrimSpace(spec.Method))
	if method != "" {
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		default:
			return fmt.Errorf("unsupported HTTP method %q", spec.Method)
		}
	}
	if spec.ExpectedStatus < 0 || spec.ExpectedStatus > 599 {
		return fmt.Errorf("expected_status must be between 0 and 599")
	}
	return nil
}

func replaceSecretPlaceholders(s, replacement string) string {
	for {
		start := strings.Index(s, "${{")
		if start < 0 {
			return s
		}
		end := strings.Index(s[start:], "}}")
		if end < 0 {
			return s
		}
		s = s[:start] + replacement + s[start+end+2:]
	}
}

func (e *HTTPProbeExecutor) Execute(ctx context.Context, spec model.HTTPProbeSpec, emit LogFunc) Result {
	if err := e.Validate(spec); err != nil {
		emit(model.LogSystem, fmt.Sprintf("validation failed: %v", err))
		return Result{Status: model.RunFailed, ErrorMessage: err.Error()}
	}

	method := strings.ToUpper(strings.TrimSpace(spec.Method))
	if method == "" {
		method = http.MethodGet
	}

	var bodyReader io.Reader
	if spec.Body != "" {
		bodyReader = strings.NewReader(spec.Body)
	}

	req, err := http.NewRequestWithContext(ctx, method, spec.URL, bodyReader)
	if err != nil {
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("build request: %v", err)}
	}
	for k, v := range spec.Headers {
		req.Header.Set(k, v)
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", "Takt-Probe/0.1")
	}

	start := time.Now()
	resp, err := e.client.Do(req)
	elapsed := time.Since(start).Round(time.Millisecond)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			emit(model.LogSystem, fmt.Sprintf("%s %s timed out after %s", method, spec.URL, elapsed))
			return Result{Status: model.RunTimedOut, ErrorMessage: "http probe timed out"}
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			emit(model.LogSystem, fmt.Sprintf("%s %s canceled", method, spec.URL))
			return Result{Status: model.RunCanceled, ErrorMessage: "http probe canceled"}
		}
		emit(model.LogStderr, fmt.Sprintf("request error: %v", err))
		return Result{Status: model.RunFailed, ErrorMessage: err.Error()}
	}
	defer resp.Body.Close()

	limited := io.LimitReader(resp.Body, int64(e.maxOutputBytes)+1)
	bodyBytes, readErr := io.ReadAll(limited)
	if readErr != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Result{Status: model.RunTimedOut, ErrorMessage: "http probe timed out reading body"}
		}
		return Result{Status: model.RunFailed, ErrorMessage: fmt.Sprintf("read body: %v", readErr)}
	}

	truncated := false
	if len(bodyBytes) > e.maxOutputBytes {
		bodyBytes = bodyBytes[:e.maxOutputBytes]
		truncated = true
	}

	emit(model.LogSystem, fmt.Sprintf("%s %s -> %d (%s, %d bytes)", method, spec.URL, resp.StatusCode, elapsed, len(bodyBytes)))
	if truncated {
		emit(model.LogSystem, fmt.Sprintf("response body truncated at %d bytes", e.maxOutputBytes))
	}

	statusCode := resp.StatusCode
	statusOK := false
	if spec.ExpectedStatus > 0 {
		statusOK = statusCode == spec.ExpectedStatus
	} else {
		statusOK = statusCode >= 200 && statusCode < 300
	}

	if !statusOK {
		msg := fmt.Sprintf("unexpected HTTP status %d", statusCode)
		if spec.ExpectedStatus > 0 {
			msg = fmt.Sprintf("expected HTTP status %d, got %d", spec.ExpectedStatus, statusCode)
		}
		emit(model.LogStderr, msg)
		return Result{Status: model.RunFailed, ExitCode: &statusCode, ErrorMessage: msg}
	}

	if spec.BodyContains != "" && !strings.Contains(string(bodyBytes), spec.BodyContains) {
		msg := fmt.Sprintf("response body did not contain expected substring %q", spec.BodyContains)
		emit(model.LogStderr, msg)
		return Result{Status: model.RunFailed, ExitCode: &statusCode, ErrorMessage: msg}
	}

	return Result{Status: model.RunSucceeded, ExitCode: &statusCode}
}
