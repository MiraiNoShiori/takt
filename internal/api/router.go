package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/repository"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/internal/telemetry"
	"github.com/google/uuid"
)

type requestIDKey struct{}

type RouterOptions struct {
	Auth          *security.Authenticator
	WebFS         fs.FS
	StaticHandler http.Handler
	Metrics       *telemetry.Metrics
	EnableMetrics bool
	EnablePprof   bool
}

type Server struct {
	svc           *service.Service
	auth          *security.Authenticator
	webFS         fs.FS
	staticHandler http.Handler
	metrics       *telemetry.Metrics
	enablePprof   bool
	router        http.Handler
}

func NewRouter(svc *service.Service, opts ...RouterOptions) http.Handler {
	var opt RouterOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	s := &Server{
		svc:           svc,
		auth:          opt.Auth,
		webFS:         opt.WebFS,
		staticHandler: opt.StaticHandler,
		metrics:       opt.Metrics,
		enablePprof:   opt.EnablePprof,
	}

	mux := http.NewServeMux()
	withAuth := func(h http.Handler) http.Handler {
		if s.auth != nil && s.auth.Enabled() {
			return s.auth.Middleware(h)
		}
		return h
	}
	withAuthFunc := func(fn http.HandlerFunc) http.Handler {
		return withAuth(fn)
	}

	mux.HandleFunc("GET /healthz", s.handleHealth)
	if opt.EnableMetrics && s.metrics != nil {
		mux.HandleFunc("GET /metrics", s.metrics.Handler())
	}
	if opt.EnablePprof {
		telemetry.MountPprof(mux, withAuth)
	}

	mux.HandleFunc("GET /api/v1/auth/me", s.handleAuthMe)
	mux.HandleFunc("POST /api/v1/auth/login", s.handleAuthLogin)
	mux.HandleFunc("POST /api/v1/auth/logout", s.handleAuthLogout)

	mux.Handle("POST /api/v1/cron/preview", withAuthFunc(s.handleCronPreview))

	mux.Handle("POST /api/v1/jobs", withAuthFunc(s.handleCreateJob))
	mux.Handle("GET /api/v1/jobs", withAuthFunc(s.handleListJobs))
	mux.Handle("GET /api/v1/jobs/{id}", withAuthFunc(s.handleGetJob))
	mux.Handle("PUT /api/v1/jobs/{id}", withAuthFunc(s.handleUpdateJob))
	mux.Handle("DELETE /api/v1/jobs/{id}", withAuthFunc(s.handleDeleteJob))
	mux.Handle("POST /api/v1/jobs/{id}/trigger", withAuthFunc(s.handleTriggerJob))
	mux.Handle("GET /api/v1/jobs/{id}/runs", withAuthFunc(s.handleListJobRuns))
	mux.Handle("GET /api/v1/jobs/{id}/dag", withAuthFunc(s.handleGetJobDAG))

	mux.Handle("GET /api/v1/runs", withAuthFunc(s.handleListRecentRuns))
	mux.Handle("GET /api/v1/runs/{id}", withAuthFunc(s.handleGetRun))
	mux.Handle("POST /api/v1/runs/{id}/cancel", withAuthFunc(s.handleCancelRun))
	mux.Handle("GET /api/v1/runs/{id}/logs", withAuthFunc(s.handleListRunLogs))
	mux.Handle("GET /api/v1/runs/{id}/logs/stream", withAuthFunc(s.handleStreamRunLogs))

	mux.Handle("GET /api/v1/secrets", withAuthFunc(s.handleListSecrets))
	mux.Handle("POST /api/v1/secrets", withAuthFunc(s.handleUpsertSecret))
	mux.Handle("DELETE /api/v1/secrets/{id}", withAuthFunc(s.handleDeleteSecret))

	mux.Handle("GET /api/v1/alert-channels", withAuthFunc(s.handleListAlertChannels))
	mux.Handle("POST /api/v1/alert-channels", withAuthFunc(s.handleCreateAlertChannel))
	mux.Handle("DELETE /api/v1/alert-channels/{id}", withAuthFunc(s.handleDeleteAlertChannel))
	mux.Handle("POST /api/v1/alert-channels/{id}/test", withAuthFunc(s.handleTestAlertChannel))
	mux.Handle("GET /api/v1/alert-events", withAuthFunc(s.handleListAlertEvents))

	mux.Handle("GET /api/v1/agents", withAuthFunc(s.handleListAgents))
	mux.Handle("GET /api/v1/metrics/summary", withAuthFunc(s.handleMetricsSummary))

	mux.HandleFunc("/", s.handleFallback)

	var handler http.Handler = mux
	handler = telemetry.HTTPMiddleware(s.metrics)(handler)
	handler = recovererMiddleware(handler)
	handler = realIPMiddleware(handler)
	handler = requestIDMiddleware(handler)

	s.router = handler
	return handler
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.svc.Health(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "unhealthy",
			"error":  err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                "ok",
		"shell_enabled":         s.svc.ShellEnabled(),
		"auth_enabled":          s.auth != nil && s.auth.Enabled(),
		"secret_key_configured": s.svc.SecretKeyConfigured(),
		"logbus":                s.svc.LogBusMode(),
		"grpc_addr":             s.svc.GRPCAddr(),
		"metrics_enabled":       s.svc.MetricsEnabled(),
		"pprof_enabled":         s.svc.PprofEnabled(),
	})
}

func (s *Server) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	authEnabled := s.auth != nil && s.auth.Enabled()
	authenticated := !authEnabled || s.auth.AuthenticateRequest(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"auth_enabled":          authEnabled,
		"authenticated":         authenticated,
		"shell_enabled":         s.svc.ShellEnabled(),
		"secret_key_configured": s.svc.SecretKeyConfigured(),
		"logbus":                s.svc.LogBusMode(),
		"grpc_addr":             s.svc.GRPCAddr(),
		"metrics_enabled":       s.svc.MetricsEnabled(),
		"pprof_enabled":         s.svc.PprofEnabled(),
	})
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	if s.auth == nil || !s.auth.Enabled() {
		writeJSON(w, http.StatusOK, map[string]any{"authenticated": true})
		return
	}
	var body struct {
		Credential string `json:"credential"`
		Password   string `json:"password"`
		Token      string `json:"token"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	cred := strings.TrimSpace(body.Credential)
	if cred == "" {
		cred = strings.TrimSpace(body.Password)
	}
	if cred == "" {
		cred = strings.TrimSpace(body.Token)
	}
	if !s.auth.VerifyLogin(cred) {
		writeError(w, http.StatusUnauthorized, "invalid credentials")
		return
	}
	token, exp, err := s.auth.IssueSessionToken("admin", time.Now().UTC())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to issue session")
		return
	}
	s.auth.SetSessionCookie(w, r, token, exp)
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"token":         token,
		"expires_at":    exp,
	})
}

func (s *Server) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	if s.auth != nil {
		s.auth.ClearSessionCookie(w, r)
	}
	writeJSON(w, http.StatusOK, map[string]any{"authenticated": false})
}

func (s *Server) handleCronPreview(w http.ResponseWriter, r *http.Request) {
	var in service.CronPreviewInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	res, err := s.svc.PreviewCron(in)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var in service.CreateJobInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}

	job, err := s.svc.CreateJob(r.Context(), in)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var in service.CreateJobInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	job, err := s.svc.UpdateJob(r.Context(), id, in)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	kind := r.URL.Query().Get("kind")
	var enabledPtr *bool
	if rawEnabled := strings.TrimSpace(r.URL.Query().Get("enabled")); rawEnabled != "" {
		parsed, err := strconv.ParseBool(rawEnabled)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid enabled filter %q", rawEnabled))
			return
		}
		enabledPtr = &parsed
	}

	jobs, err := s.svc.ListJobsFiltered(r.Context(), service.JobFilter{
		Query:   q,
		Kind:    kind,
		Enabled: enabledPtr,
	})
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if jobs == nil {
		jobs = []model.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": jobs})
}

func (s *Server) handleGetJobDAG(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	dag, err := s.svc.GetJobDAG(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, dag)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	job, err := s.svc.GetJob(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.svc.DeleteJob(r.Context(), id); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleTriggerJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	run, err := s.svc.TriggerJob(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, run)
}

func (s *Server) handleListJobRuns(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	runs, err := s.svc.ListJobRuns(r.Context(), id, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if runs == nil {
		runs = []model.JobRun{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": runs})
}

func (s *Server) handleListRecentRuns(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	runs, err := s.svc.ListRecentRuns(r.Context(), limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if runs == nil {
		runs = []model.JobRun{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": runs})
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	run, err := s.svc.GetRun(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.svc.CancelRun(r.Context(), id); err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "canceling"})
}

func (s *Server) handleListRunLogs(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	logs, err := s.svc.ListRunLogs(r.Context(), id, afterSeq, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if logs == nil {
		logs = []model.RunLog{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": logs})
}

func (s *Server) handleStreamRunLogs(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	run, err := s.svc.GetRun(r.Context(), id)
	if err != nil {
		writeServiceError(w, err)
		return
	}

	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	memReplay, ch, unsub := s.svc.SubscribeRunLogs(id, afterSeq)
	defer unsub()

	lastSeq := afterSeq
	sendLog := func(entry model.RunLog) bool {
		if entry.Seq <= lastSeq {
			return true
		}
		payload, err := json.Marshal(entry)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "id: %d\nevent: log\ndata: %s\n\n", entry.Seq, payload); err != nil {
			return false
		}
		lastSeq = entry.Seq
		flusher.Flush()
		return true
	}

	persisted, err := s.svc.ListRunLogs(r.Context(), id, afterSeq, 1000)
	if err == nil {
		for _, entry := range persisted {
			if !sendLog(entry) {
				return
			}
		}
	}
	for _, entry := range memReplay {
		if !sendLog(entry) {
			return
		}
	}

	if run.Status.IsTerminal() {
		_, _ = fmt.Fprintf(w, "event: done\ndata: {\"status\":%q}\n\n", run.Status)
		flusher.Flush()
		return
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case entry, open := <-ch:
			if !open {
				_, _ = fmt.Fprint(w, "event: done\ndata: {}\n\n")
				flusher.Flush()
				return
			}
			if !sendLog(entry) {
				return
			}
		}
	}
}

// --- M2 Secrets & Alerts Handlers ---

func (s *Server) handleListSecrets(w http.ResponseWriter, r *http.Request) {
	items, err := s.svc.ListSecrets(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if items == nil {
		items = []model.Secret{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleUpsertSecret(w http.ResponseWriter, r *http.Request) {
	var in service.UpsertSecretInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256*1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	sec, err := s.svc.UpsertSecret(r.Context(), in)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sec)
}

func (s *Server) handleDeleteSecret(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.svc.DeleteSecret(r.Context(), id); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListAlertChannels(w http.ResponseWriter, r *http.Request) {
	items, err := s.svc.ListAlertChannels(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if items == nil {
		items = []model.AlertChannel{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateAlertChannel(w http.ResponseWriter, r *http.Request) {
	var in service.CreateAlertChannelInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256*1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	ch, err := s.svc.CreateAlertChannel(r.Context(), in)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, ch)
}

func (s *Server) handleDeleteAlertChannel(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.svc.DeleteAlertChannel(r.Context(), id); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleTestAlertChannel(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ev, err := s.svc.TestAlertChannel(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": err.Error(),
			"event": ev,
		})
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleListAlertEvents(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.svc.ListAlertEvents(r.Context(), limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if items == nil {
		items = []model.AlertEvent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// --- M3 Agents & Metrics Handlers ---

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	items, err := s.svc.ListAgents(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if items == nil {
		items = []model.Agent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleMetricsSummary(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.svc.MetricsSnapshot())
}

func (s *Server) handleFallback(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	if !s.enablePprof && (r.URL.Path == "/debug/pprof" || strings.HasPrefix(r.URL.Path, "/debug/pprof/")) {
		writeError(w, http.StatusNotFound, "pprof disabled")
		return
	}
	if s.staticHandler != nil {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.staticHandler.ServeHTTP(w, r)
		return
	}
	if s.webFS != nil {
		s.handleSPA(w, r)
		return
	}
	writeError(w, http.StatusNotFound, "not found")
}

func (s *Server) handleSPA(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	cleaned := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if cleaned == "" {
		cleaned = "index.html"
	}
	if f, err := s.webFS.Open(cleaned); err == nil {
		info, statErr := f.Stat()
		_ = f.Close()
		if statErr == nil && !info.IsDir() {
			http.FileServer(http.FS(s.webFS)).ServeHTTP(w, r)
			return
		}
	}

	indexFile, err := s.webFS.Open("index.html")
	if err != nil {
		writeError(w, http.StatusNotFound, "console assets not built")
		return
	}
	defer indexFile.Close()
	data, err := io.ReadAll(indexFile)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "read index.html failed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func parseUUIDParam(r *http.Request, name string) (uuid.UUID, error) {
	raw := r.PathValue(name)
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid uuid %q", raw)
	}
	return id, nil
}

type trackingResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *trackingResponseWriter) WriteHeader(code int) {
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *trackingResponseWriter) Write(p []byte) (int, error) {
	w.wroteHeader = true
	return w.ResponseWriter.Write(p)
}

func (w *trackingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *trackingResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if reqID == "" {
			var buf [8]byte
			_, _ = rand.Read(buf[:])
			reqID = hex.EncodeToString(buf[:])
		}
		w.Header().Set("X-Request-ID", reqID)
		ctx := context.WithValue(r.Context(), requestIDKey{}, reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func realIPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			first, _, _ := strings.Cut(xff, ",")
			if ip := net.ParseIP(strings.TrimSpace(first)); ip != nil {
				r.RemoteAddr = ip.String()
			}
		} else if xrip := strings.TrimSpace(r.Header.Get("X-Real-IP")); xrip != "" {
			if ip := net.ParseIP(xrip); ip != nil {
				r.RemoteAddr = ip.String()
			}
		}
		next.ServeHTTP(w, r)
	})
}

func recovererMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tw := &trackingResponseWriter{ResponseWriter: w}
		defer func() {
			if rec := recover(); rec != nil {
				if !tw.wroteHeader {
					writeError(tw, http.StatusInternalServerError, "internal server error")
				}
			}
		}()
		next.ServeHTTP(tw, r)
	})
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, executor.ErrShellDisabled), errors.Is(err, executor.ErrSSRFBlocked):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, security.ErrSecretKeyNotConfigured):
		writeError(w, http.StatusPreconditionFailed, err.Error())
	default:
		writeError(w, http.StatusBadRequest, err.Error())
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
