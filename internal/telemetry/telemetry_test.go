package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMetricsRenderAndSnapshot(t *testing.T) {
	m := NewMetrics()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.IncSchedulerTick()
			m.AddRunsEnqueued(2)
			m.ObserveSchedulerLag(15 * time.Millisecond)
			m.ObserveDBClaim(4 * time.Millisecond)
			m.AddActiveLocalRuns(1)
			m.AddActiveLocalRuns(-1)
			m.RecordRunCompleted("local", "succeeded", 80*time.Millisecond)
			m.RecordAlert("sent")
			m.RecordHTTP("GET", 200, 12*time.Millisecond)
		}()
	}
	wg.Wait()
	m.SetOnlineAgents(2)
	m.IncAgentFailover()

	out := m.RenderPrometheus()
	for _, want := range []string{
		"takt_scheduler_ticks_total 8",
		"takt_scheduler_runs_enqueued_total 16",
		"takt_agents_online 2",
		"takt_agent_failovers_total 1",
		`takt_runs_completed_total{executor="local",status="succeeded"} 8`,
		`takt_alerts_total{status="sent"} 8`,
		`takt_http_requests_total{method="GET",status_class="2xx"} 8`,
		`takt_scheduler_lag_seconds_bucket{le="+Inf"} 8`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, out)
		}
	}

	snap := m.Snapshot()
	if snap.SchedulerTicks != 8 || snap.OnlineAgents != 2 || snap.AgentFailovers != 1 || snap.RunsCompletedTotal != 8 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if snap.SchedulerLagP95Ms <= 0 {
		t.Fatalf("expected positive p95 lag, got %v", snap.SchedulerLagP95Ms)
	}
}

func TestTracePropagationAndHTTPMiddleware(t *testing.T) {
	m := NewMetrics()
	mw := HTTPMiddleware(m)

	incomingTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	incomingParent := "00-" + incomingTraceID + "-00f067aa0ba902b7-01"

	var seen TraceContext
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc, ok := TraceFromContext(r.Context())
		if !ok {
			t.Fatal("expected trace context in request")
		}
		seen = tc
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", nil)
	req.Header.Set("traceparent", incomingParent)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if seen.TraceID != incomingTraceID {
		t.Fatalf("trace_id = %q, want %q", seen.TraceID, incomingTraceID)
	}
	if seen.SpanID == "" || seen.SpanID == "00f067aa0ba902b7" {
		t.Fatalf("expected fresh child span_id, got %q", seen.SpanID)
	}
	if got := rec.Header().Get("traceparent"); got != seen.TraceParent() {
		t.Fatalf("response traceparent = %q, want %q", got, seen.TraceParent())
	}

	ctx, root := StartSpan(context.Background())
	_, child := StartSpan(ctx)
	if child.TraceID != root.TraceID || child.SpanID == root.SpanID {
		t.Fatalf("child span did not inherit trace_id properly: root=%+v child=%+v", root, child)
	}
}
