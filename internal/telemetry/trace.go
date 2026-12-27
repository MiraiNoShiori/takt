package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type traceKey struct{}

// TraceContext carries W3C traceparent identifiers across HTTP, scheduler, runner, and gRPC agents.
type TraceContext struct {
	TraceID string
	SpanID  string
}

func (tc TraceContext) TraceParent() string {
	if tc.TraceID == "" || tc.SpanID == "" {
		return ""
	}
	return fmt.Sprintf("00-%s-%s-01", tc.TraceID, tc.SpanID)
}

// ParseTraceParent extracts trace_id and span_id from a W3C traceparent header value.
func ParseTraceParent(raw string) (TraceContext, bool) {
	parts := strings.Split(strings.TrimSpace(raw), "-")
	if len(parts) != 4 || parts[0] != "00" {
		return TraceContext{}, false
	}
	if len(parts[1]) != 32 || len(parts[2]) != 16 {
		return TraceContext{}, false
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return TraceContext{}, false
	}
	if _, err := hex.DecodeString(parts[2]); err != nil {
		return TraceContext{}, false
	}
	return TraceContext{TraceID: strings.ToLower(parts[1]), SpanID: strings.ToLower(parts[2])}, true
}

// StartSpan creates a child span inheriting an existing trace ID if present in ctx.
func StartSpan(ctx context.Context) (context.Context, TraceContext) {
	parent, ok := TraceFromContext(ctx)
	traceID := parent.TraceID
	if !ok || traceID == "" {
		traceID = randomHex(16)
	}
	tc := TraceContext{
		TraceID: traceID,
		SpanID:  randomHex(8),
	}
	return context.WithValue(ctx, traceKey{}, tc), tc
}

// WithTraceParent parses an incoming traceparent string and attaches a new child span to ctx.
func WithTraceParent(ctx context.Context, raw string) (context.Context, TraceContext) {
	if parent, ok := ParseTraceParent(raw); ok {
		tc := TraceContext{
			TraceID: parent.TraceID,
			SpanID:  randomHex(8),
		}
		return context.WithValue(ctx, traceKey{}, tc), tc
	}
	return StartSpan(ctx)
}

// TraceFromContext returns the active TraceContext from ctx, if any.
func TraceFromContext(ctx context.Context) (TraceContext, bool) {
	tc, ok := ctx.Value(traceKey{}).(TraceContext)
	return tc, ok
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// HTTPMiddleware propagates W3C traceparent headers and records HTTP request metrics.
func HTTPMiddleware(metrics *Metrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, tc := WithTraceParent(r.Context(), r.Header.Get("traceparent"))
			w.Header().Set("traceparent", tc.TraceParent())

			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			start := time.Now()
			next.ServeHTTP(rec, r.WithContext(ctx))
			if metrics != nil && !strings.HasPrefix(r.URL.Path, "/metrics") {
				metrics.RecordHTTP(r.Method, rec.status, time.Since(start))
			}
		})
	}
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
