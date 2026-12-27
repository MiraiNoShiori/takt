package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/executor"
	"github.com/MiraiNoShiori/takt/internal/logbus"
	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/security"
	"github.com/MiraiNoShiori/takt/internal/service"
	"github.com/MiraiNoShiori/takt/web"
	"github.com/google/uuid"
)

func TestChallenger_DAGDiamondCycleMissingUUIDAndServeMuxEdgeCases(t *testing.T) {
	store := newMemServiceStore()
	broker := logbus.NewMemoryBroker(16, 16)
	disp := executor.NewDispatcher(false, true, 4096)
	auth := security.NewAuthenticator("real-bearer-token", "admin-pass", "master-key", time.Hour)
	svc := service.New(store, disp, broker, nil, service.Options{PprofEnabled: true})

	handler := NewRouter(svc, RouterOptions{
		Auth:          auth,
		StaticHandler: web.StaticHandler(),
		EnablePprof:   true,
	})

	authedReq := func(method, target, body string) *http.Request {
		var r *http.Request
		if body != "" {
			r = httptest.NewRequest(method, target, bytes.NewBufferString(body))
		} else {
			r = httptest.NewRequest(method, target, nil)
		}
		r.Header.Set("Authorization", "Bearer real-bearer-token")
		return r
	}

	// 1. Wrong Bearer token formats rejected with 401 JSON.
	for _, badAuth := range []string{
		"",
		"Bearer wrong-token",
		"Bearer ",
		"Basic cmVhbC1iZWFyZXItdG9rZW4=",
		"Token real-bearer-token",
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
		if badAuth != "" {
			req.Header.Set("Authorization", badAuth)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("auth %q: expected 401 JSON, got %d ct=%q", badAuth, rec.Code, rec.Header().Get("Content-Type"))
		}
	}

	// 2. Diamond DAG (A->B, A->C, B+C->D) must be accepted cleanly without false cycle error.
	createJob := func(payload string) model.Job {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, authedReq(http.MethodPost, "/api/v1/jobs", payload))
		if rec.Code != http.StatusCreated {
			t.Fatalf("create job failed: %d %s", rec.Code, rec.Body.String())
		}
		var j model.Job
		_ = json.Unmarshal(rec.Body.Bytes(), &j)
		return j
	}

	jobA := createJob(`{"name":"diamond-a","kind":"http_probe","schedule":"@hourly","spec":{"url":"https://example.com/a"}}`)
	jobB := createJob(`{"name":"diamond-b","kind":"http_probe","schedule":"@hourly","depends_on":["` + jobA.ID.String() + `"],"spec":{"url":"https://example.com/b"}}`)
	jobC := createJob(`{"name":"diamond-c","kind":"http_probe","schedule":"@hourly","depends_on":["` + jobA.ID.String() + `"],"spec":{"url":"https://example.com/c"}}`)
	jobD := createJob(`{"name":"diamond-d","kind":"http_probe","schedule":"@hourly","depends_on":["` + jobB.ID.String() + `","` + jobC.ID.String() + `"],"spec":{"url":"https://example.com/d"}}`)

	// Verify GET /api/v1/jobs/{id}/dag for diamond root A and sink D.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, authedReq(http.MethodGet, "/api/v1/jobs/"+jobD.ID.String()+"/dag", ""))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET diamond D dag failed: %d %s", rec.Code, rec.Body.String())
	}
	var dagD service.JobDAG
	_ = json.Unmarshal(rec.Body.Bytes(), &dagD)
	if len(dagD.Upstream) != 2 || len(dagD.Downstream) != 0 {
		t.Fatalf("expected D upstream=2 downstream=0, got up=%d down=%d", len(dagD.Upstream), len(dagD.Downstream))
	}

	// 3. Reject 3-hop cycle A -> D (since D depends on B/C which depend on A), nil UUID, and missing UUID.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, authedReq(http.MethodPut, "/api/v1/jobs/"+jobA.ID.String(), `{
		"name":"diamond-a","kind":"http_probe","schedule":"@hourly",
		"depends_on":["`+jobD.ID.String()+`"],
		"spec":{"url":"https://example.com/a"}
	}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on 3-hop cycle A->D->B->A, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, authedReq(http.MethodPost, "/api/v1/jobs", `{
		"name":"nil-dep","kind":"http_probe","schedule":"@hourly",
		"depends_on":["`+uuid.Nil.String()+`"],
		"spec":{"url":"https://example.com/x"}
	}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on nil UUID depends_on, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, authedReq(http.MethodPost, "/api/v1/jobs", `{
		"name":"missing-dep","kind":"http_probe","schedule":"@hourly",
		"depends_on":["`+uuid.New().String()+`"],
		"spec":{"url":"https://example.com/x"}
	}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on missing UUID depends_on, got %d: %s", rec.Code, rec.Body.String())
	}

	// 4. ServeMux / StaticHandler edge cases through NewRouter:
	// 4a. /api/unknown and /api/v1/unknown return JSON 404 (not HTML).
	for _, apiPath := range []string{"/api/unknown", "/api/v1/unknown", "/api/v1/jobs/not-a-uuid/extra"} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, apiPath, nil))
		ct := rec.Header().Get("Content-Type")
		if rec.Code != http.StatusNotFound || !strings.Contains(ct, "application/json") || strings.Contains(rec.Body.String(), "<html") {
			t.Fatalf("%s: expected 404 JSON, got status=%d ct=%q body=%s", apiPath, rec.Code, ct, rec.Body.String())
		}
	}

	// 4b. Path traversal /assets/../../etc/passwd must never expose filesystem contents.
	for _, travPath := range []string{"/assets/../../etc/passwd", "/assets/%2e%2e/%2e%2e/etc/passwd", "/../../etc/passwd"} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, travPath, nil))
		if rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), "root:") {
			t.Fatalf("path traversal %s leaked passwd contents", travPath)
		}
		if rec.Code != http.StatusMovedPermanently && rec.Code != http.StatusTemporaryRedirect && rec.Code != http.StatusOK && rec.Code != http.StatusNotFound {
			t.Fatalf("unexpected status for traversal %s: %d", travPath, rec.Code)
		}
	}

	// 4c. HEAD / returns 200 with empty body and Content-Type text/html.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 || !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("HEAD /: status=%d bodyLen=%d ct=%q", rec.Code, rec.Body.Len(), rec.Header().Get("Content-Type"))
	}

	// 4d. Weak multi-value If-None-Match on / returns 304.
	recGet := httptest.NewRecorder()
	reqGet := httptest.NewRequest(http.MethodGet, "/", nil)
	reqGet.Header.Set("Accept-Encoding", "gzip")
	handler.ServeHTTP(recGet, reqGet)
	etag := recGet.Header().Get("ETag")
	if etag == "" {
		t.Fatal("expected ETag on GET /")
	}

	rec304 := httptest.NewRecorder()
	req304 := httptest.NewRequest(http.MethodGet, "/", nil)
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", `"other-1", W/`+etag+`, "other-2"`)
	handler.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("expected 304 empty body for weak multi-value If-None-Match, got status=%d len=%d", rec304.Code, rec304.Body.Len())
	}
}
