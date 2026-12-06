package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
)

type RouterOptions struct {
	Auth          *security.Authenticator
	WebFS         fs.FS
	Metrics       *telemetry.Metrics
	EnableMetrics bool
	EnablePprof   bool
}

type Server struct {
	svc     *service.Service
	auth    *security.Authenticator
	webFS   fs.FS
	metrics *telemetry.Metrics
	router  chi.Router
}

func NewRouter(svc *service.Service, opts ...RouterOptions) http.Handler {
	var opt RouterOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	s := &Server{
		svc:     svc,
		auth:    opt.Auth,
		webFS:   opt.WebFS,
		metrics: opt.Metrics,
	}
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(telemetry.HTTPMiddleware(s.metrics))

	r.Get("/healthz", s.handleHealth)
	if opt.EnableMetrics && s.metrics != nil {
		r.Get("/metrics", s.metrics.Handler())
	}
	if opt.EnablePprof {
		r.Group(func(r chi.Router) {
			if s.auth != nil && s.auth.Enabled() {
				r.Use(s.auth.Middleware)
			}
			telemetry.MountPprof(r)
		})
	}

	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/auth/me", s.handleAuthMe)
		r.Post("/auth/login", s.handleAuthLogin)
		r.Post("/auth/logout", s.handleAuthLogout)

		r.Group(func(r chi.Router) {
			if s.auth != nil && s.auth.Enabled() {
				r.Use(s.auth.Middleware)
			}

			r.Post("/cron/preview", s.handleCronPreview)

			r.Post("/jobs", s.handleCreateJob)
			r.Get("/jobs", s.handleListJobs)
			r.Get("/jobs/{id}", s.handleGetJob)
			r.Put("/jobs/{id}", s.handleUpdateJob)
			r.Delete("/jobs/{id}", s.handleDeleteJob)
			r.Post("/jobs/{id}/trigger", s.handleTriggerJob)
			r.Get("/jobs/{id}/runs", s.handleListJobRuns)

			r.Get("/runs", s.handleListRecentRuns)
			r.Get("/runs/{id}", s.handleGetRun)
			r.Post("/runs/{id}/cancel", s.handleCancelRun)
			r.Get("/runs/{id}/logs", s.handleListRunLogs)
			r.Get("/runs/{id}/logs/stream", s.handleStreamRunLogs)

			r.Get("/secrets", s.handleListSecrets)
			r.Post("/secrets", s.handleUpsertSecret)
			r.Delete("/secrets/{id}", s.handleDeleteSecret)

			r.Get("/alert-channels", s.handleListAlertChannels)
			r.Post("/alert-channels", s.handleCreateAlertChannel)
			r.Delete("/alert-channels/{id}", s.handleDeleteAlertChannel)
			r.Post("/alert-channels/{id}/test", s.handleTestAlertChannel)
			r.Get("/alert-events", s.handleListAlertEvents)

			r.Get("/agents", s.handleListAgents)
			r.Get("/metrics/summary", s.handleMetricsSummary)
		})
	})

	if s.webFS != nil {
		r.NotFound(s.handleSPA)
	}

	s.router = r
	return r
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
	jobs, err := s.svc.ListJobs(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if jobs == nil {
		jobs = []model.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": jobs})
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
	raw := chi.URLParam(r, name)
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid uuid %q", raw)
	}
	return id, nil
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
