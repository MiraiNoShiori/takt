package telemetry

import (
	"fmt"
	"math"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	defaultLagBuckets   = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	defaultRunBuckets   = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60}
	defaultClaimBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}
	defaultHTTPBuckets  = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
)

type histogram struct {
	mu     sync.RWMutex
	bounds []float64
	counts []uint64 // len(bounds)+1; last slot is +Inf
	sum    float64
	total  uint64
}

func newHistogram(bounds []float64) *histogram {
	cp := make([]float64, len(bounds))
	copy(cp, bounds)
	return &histogram{
		bounds: cp,
		counts: make([]uint64, len(cp)+1),
	}
}

func (h *histogram) observe(v float64) {
	if math.IsNaN(v) || v < 0 {
		v = 0
	}
	idx := len(h.bounds)
	for i, b := range h.bounds {
		if v <= b {
			idx = i
			break
		}
	}
	h.mu.Lock()
	h.counts[idx]++
	h.sum += v
	h.total++
	h.mu.Unlock()
}

// quantile approximates a quantile (0..1) from histogram bucket upper bounds.
func (h *histogram) quantile(q float64) float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.total == 0 {
		return 0
	}
	target := uint64(math.Ceil(float64(h.total) * q))
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for i, c := range h.counts {
		cumulative += c
		if cumulative >= target {
			if i < len(h.bounds) {
				return h.bounds[i]
			}
			if len(h.bounds) > 0 {
				return h.bounds[len(h.bounds)-1]
			}
			return 0
		}
	}
	return 0
}

func (h *histogram) writePrometheus(b *strings.Builder, name, help string) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, bound := range h.bounds {
		cumulative += h.counts[i]
		fmt.Fprintf(b, "%s_bucket{le=\"%s\"} %d\n", name, strconv.FormatFloat(bound, 'f', -1, 64), cumulative)
	}
	cumulative += h.counts[len(h.bounds)]
	fmt.Fprintf(b, "%s_bucket{le=\"+Inf\"} %d\n", name, cumulative)
	fmt.Fprintf(b, "%s_sum %s\n", name, strconv.FormatFloat(h.sum, 'f', 6, 64))
	fmt.Fprintf(b, "%s_count %d\n", name, h.total)
}

// SummarySnapshot is a JSON-friendly runtime snapshot rendered by the console UI.
type SummarySnapshot struct {
	SchedulerTicks     uint64  `json:"scheduler_ticks"`
	RunsEnqueued       uint64  `json:"runs_enqueued"`
	LeasesReaped       uint64  `json:"leases_reaped"`
	ActiveLocalRuns    int64   `json:"active_local_runs"`
	ActiveRemoteRuns   int64   `json:"active_remote_runs"`
	OnlineAgents       int64   `json:"online_agents"`
	AgentFailovers     uint64  `json:"agent_failovers"`
	SchedulerLagP50Ms  float64 `json:"scheduler_lag_p50_ms"`
	SchedulerLagP95Ms  float64 `json:"scheduler_lag_p95_ms"`
	DBClaimP95Ms       float64 `json:"db_claim_p95_ms"`
	RunsCompletedTotal uint64  `json:"runs_completed_total"`
	AlertsSentTotal    uint64  `json:"alerts_sent_total"`
	AlertsSuppressed   uint64  `json:"alerts_suppressed_total"`
	Goroutines         int     `json:"goroutines"`
	MemAllocBytes      uint64  `json:"mem_alloc_bytes"`
	UptimeSeconds      int64   `json:"uptime_seconds"`
}

// Metrics collects in-process Prometheus metrics without external heavyweight dependencies.
type Metrics struct {
	startedAt time.Time

	schedulerTicks atomic.Uint64
	runsEnqueued   atomic.Uint64
	leasesReaped   atomic.Uint64

	activeLocalRuns  atomic.Int64
	activeRemoteRuns atomic.Int64
	onlineAgents     atomic.Int64
	agentFailovers   atomic.Uint64

	schedulerLag *histogram
	runDuration  *histogram
	dbClaim      *histogram
	httpDuration *histogram

	mu            sync.RWMutex
	runCompleted  map[string]uint64 // key: executor|status
	alertOutcomes map[string]uint64 // key: status
	httpRequests  map[string]uint64 // key: method|status_class
}

func NewMetrics() *Metrics {
	return &Metrics{
		startedAt:     time.Now().UTC(),
		schedulerLag:  newHistogram(defaultLagBuckets),
		runDuration:   newHistogram(defaultRunBuckets),
		dbClaim:       newHistogram(defaultClaimBuckets),
		httpDuration:  newHistogram(defaultHTTPBuckets),
		runCompleted:  make(map[string]uint64),
		alertOutcomes: make(map[string]uint64),
		httpRequests:  make(map[string]uint64),
	}
}

func (m *Metrics) IncSchedulerTick() {
	if m == nil {
		return
	}
	m.schedulerTicks.Add(1)
}

func (m *Metrics) AddRunsEnqueued(n int) {
	if m == nil || n <= 0 {
		return
	}
	m.runsEnqueued.Add(uint64(n))
}

func (m *Metrics) AddLeasesReaped(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.leasesReaped.Add(uint64(n))
}

func (m *Metrics) ObserveSchedulerLag(d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.schedulerLag.observe(d.Seconds())
}

func (m *Metrics) ObserveDBClaim(d time.Duration) {
	if m == nil {
		return
	}
	m.dbClaim.observe(d.Seconds())
}

func (m *Metrics) AddActiveLocalRuns(delta int64) {
	if m == nil {
		return
	}
	m.activeLocalRuns.Add(delta)
}

func (m *Metrics) AddActiveRemoteRuns(delta int64) {
	if m == nil {
		return
	}
	m.activeRemoteRuns.Add(delta)
}

func (m *Metrics) SetOnlineAgents(n int64) {
	if m == nil {
		return
	}
	m.onlineAgents.Store(n)
}

func (m *Metrics) IncAgentFailover() {
	if m == nil {
		return
	}
	m.agentFailovers.Add(1)
}

func (m *Metrics) RecordRunCompleted(executorKind, status string, duration time.Duration) {
	if m == nil {
		return
	}
	m.runDuration.observe(duration.Seconds())
	key := executorKind + "|" + status
	m.mu.Lock()
	m.runCompleted[key]++
	m.mu.Unlock()
}

func (m *Metrics) RecordAlert(status string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.alertOutcomes[status]++
	m.mu.Unlock()
}

func (m *Metrics) RecordHTTP(method string, statusCode int, duration time.Duration) {
	if m == nil {
		return
	}
	m.httpDuration.observe(duration.Seconds())
	class := fmt.Sprintf("%dxx", statusCode/100)
	key := method + "|" + class
	m.mu.Lock()
	m.httpRequests[key]++
	m.mu.Unlock()
}

func (m *Metrics) Snapshot() SummarySnapshot {
	if m == nil {
		return SummarySnapshot{}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	m.mu.RLock()
	var totalCompleted uint64
	for _, v := range m.runCompleted {
		totalCompleted += v
	}
	alertsSent := m.alertOutcomes["sent"]
	alertsSuppressed := m.alertOutcomes["suppressed"]
	m.mu.RUnlock()

	return SummarySnapshot{
		SchedulerTicks:     m.schedulerTicks.Load(),
		RunsEnqueued:       m.runsEnqueued.Load(),
		LeasesReaped:       m.leasesReaped.Load(),
		ActiveLocalRuns:    m.activeLocalRuns.Load(),
		ActiveRemoteRuns:   m.activeRemoteRuns.Load(),
		OnlineAgents:       m.onlineAgents.Load(),
		AgentFailovers:     m.agentFailovers.Load(),
		SchedulerLagP50Ms:  math.Round(m.schedulerLag.quantile(0.50)*10000) / 10,
		SchedulerLagP95Ms:  math.Round(m.schedulerLag.quantile(0.95)*10000) / 10,
		DBClaimP95Ms:       math.Round(m.dbClaim.quantile(0.95)*10000) / 10,
		RunsCompletedTotal: totalCompleted,
		AlertsSentTotal:    alertsSent,
		AlertsSuppressed:   alertsSuppressed,
		Goroutines:         runtime.NumGoroutine(),
		MemAllocBytes:      mem.Alloc,
		UptimeSeconds:      int64(time.Since(m.startedAt).Seconds()),
	}
}

// RenderPrometheus serializes all metrics in Prometheus text exposition format 0.0.4.
func (m *Metrics) RenderPrometheus() string {
	var b strings.Builder
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	writeCounter := func(name, help string, val uint64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, val)
	}
	writeGauge := func(name, help string, val int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, val)
	}

	writeCounter("takt_scheduler_ticks_total", "Total scheduler tick passes executed.", m.schedulerTicks.Load())
	writeCounter("takt_scheduler_runs_enqueued_total", "Total scheduled runs enqueued.", m.runsEnqueued.Load())
	writeCounter("takt_scheduler_leases_reaped_total", "Total expired running leases reaped.", m.leasesReaped.Load())

	fmt.Fprintf(&b, "# HELP takt_runs_active Currently executing job runs by executor location.\n")
	fmt.Fprintf(&b, "# TYPE takt_runs_active gauge\n")
	fmt.Fprintf(&b, "takt_runs_active{executor=\"local\"} %d\n", m.activeLocalRuns.Load())
	fmt.Fprintf(&b, "takt_runs_active{executor=\"remote\"} %d\n", m.activeRemoteRuns.Load())

	writeGauge("takt_agents_online", "Number of remote gRPC worker agents currently online.", m.onlineAgents.Load())
	writeCounter("takt_agent_failovers_total", "Total in-flight remote runs failed over after agent disconnect.", m.agentFailovers.Load())

	m.mu.RLock()
	fmt.Fprintf(&b, "# HELP takt_runs_completed_total Completed job runs by executor and terminal status.\n")
	fmt.Fprintf(&b, "# TYPE takt_runs_completed_total counter\n")
	runKeys := sortedKeys(m.runCompleted)
	for _, k := range runKeys {
		execKind, status, _ := strings.Cut(k, "|")
		fmt.Fprintf(&b, "takt_runs_completed_total{executor=%q,status=%q} %d\n", execKind, status, m.runCompleted[k])
	}

	fmt.Fprintf(&b, "# HELP takt_alerts_total Alert notifications processed by delivery status.\n")
	fmt.Fprintf(&b, "# TYPE takt_alerts_total counter\n")
	alertKeys := sortedKeys(m.alertOutcomes)
	for _, k := range alertKeys {
		fmt.Fprintf(&b, "takt_alerts_total{status=%q} %d\n", k, m.alertOutcomes[k])
	}

	fmt.Fprintf(&b, "# HELP takt_http_requests_total HTTP API requests served by method and status class.\n")
	fmt.Fprintf(&b, "# TYPE takt_http_requests_total counter\n")
	httpKeys := sortedKeys(m.httpRequests)
	for _, k := range httpKeys {
		method, class, _ := strings.Cut(k, "|")
		fmt.Fprintf(&b, "takt_http_requests_total{method=%q,status_class=%q} %d\n", method, class, m.httpRequests[k])
	}
	m.mu.RUnlock()

	m.schedulerLag.writePrometheus(&b, "takt_scheduler_lag_seconds", "Delay between scheduled_at and actual execution start.")
	m.runDuration.writePrometheus(&b, "takt_run_duration_seconds", "Job run execution duration in seconds.")
	m.dbClaim.writePrometheus(&b, "takt_db_claim_duration_seconds", "Latency of PostgreSQL FOR UPDATE SKIP LOCKED claim queries.")
	m.httpDuration.writePrometheus(&b, "takt_http_request_duration_seconds", "HTTP API handler latency in seconds.")

	writeGauge("takt_go_goroutines", "Current number of active goroutines.", int64(runtime.NumGoroutine()))
	writeGauge("takt_go_mem_alloc_bytes", "Bytes of allocated heap objects.", int64(mem.Alloc))

	return b.String()
}

// Handler serves /metrics in Prometheus exposition format.
func (m *Metrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(m.RenderPrometheus()))
	}
}

func sortedKeys(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
