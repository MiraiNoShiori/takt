package telemetry

import (
	"net/http"
	"net/http/pprof"
)

// MountPprof registers Go runtime profiling endpoints under /debug/pprof on a stdlib ServeMux.
// Callers should only invoke this when TAKT_ENABLE_PPROF=true and wrap with auth middleware when enabled.
func MountPprof(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	if wrap == nil {
		wrap = func(h http.Handler) http.Handler { return h }
	}
	mux.Handle("GET /debug/pprof/{$}", wrap(http.HandlerFunc(pprof.Index)))
	mux.Handle("GET /debug/pprof/cmdline", wrap(http.HandlerFunc(pprof.Cmdline)))
	mux.Handle("GET /debug/pprof/profile", wrap(http.HandlerFunc(pprof.Profile)))
	mux.Handle("GET /debug/pprof/symbol", wrap(http.HandlerFunc(pprof.Symbol)))
	mux.Handle("POST /debug/pprof/symbol", wrap(http.HandlerFunc(pprof.Symbol)))
	mux.Handle("GET /debug/pprof/trace", wrap(http.HandlerFunc(pprof.Trace)))
	mux.Handle("GET /debug/pprof/{name}", wrap(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		pprof.Handler(req.PathValue("name")).ServeHTTP(w, req)
	})))
}
