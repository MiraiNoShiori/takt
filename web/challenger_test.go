package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestChallenger_StaticHandlerTraversalQZeroAndMethods(t *testing.T) {
	rawHTML := "<!doctype html><html><body>takt-spa</body></html>"
	rawJS := strings.Repeat("export const v = 1;\n", 16)
	mockFS := fstest.MapFS{
		"dist/index.html":          {Data: []byte(rawHTML)},
		"dist/assets/chunk-123.js": {Data: []byte(rawJS)},
	}
	h := newStaticHandler(mockFS, "dist")

	// 1. Path traversal directly against StaticHandler never leaks files and never panics.
	for _, p := range []string{"/assets/../../etc/passwd", "/assets/%2e%2e/%2e%2e/etc/passwd", "/..%5c..%5cWindows/win.ini"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if strings.Contains(rec.Body.String(), "root:") || strings.Contains(rec.Body.String(), "[fonts]") {
			t.Fatalf("traversal %q leaked unexpected content", p)
		}
		if rec.Code != http.StatusOK && rec.Code != http.StatusNotFound {
			t.Fatalf("traversal %q unexpected status %d", p, rec.Code)
		}
	}

	// 2. Accept-Encoding: gzip;q=0 must NOT send Content-Encoding: gzip.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/assets/chunk-123.js", nil)
	req.Header.Set("Accept-Encoding", "gzip;q=0, identity;q=1")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "" {
		t.Fatalf("gzip;q=0 should serve uncompressed, got status=%d encoding=%q", rec.Code, rec.Header().Get("Content-Encoding"))
	}
	if rec.Body.String() != rawJS {
		t.Fatalf("gzip;q=0 body mismatch")
	}

	// 3. HEAD / suppresses body while preserving Content-Length and ETag.
	headRec := httptest.NewRecorder()
	headReq := httptest.NewRequest(http.MethodHead, "/", nil)
	headReq.Header.Set("Accept-Encoding", "gzip")
	h.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 || headRec.Header().Get("ETag") == "" || headRec.Header().Get("Content-Length") == "" {
		t.Fatalf("HEAD / unexpected headers/body: status=%d len=%d etag=%q cl=%q",
			headRec.Code, headRec.Body.Len(), headRec.Header().Get("ETag"), headRec.Header().Get("Content-Length"))
	}

	// 4. Weak multi-value If-None-Match matches raw and gzipped ETags appropriately.
	rawRec := httptest.NewRecorder()
	h.ServeHTTP(rawRec, httptest.NewRequest(http.MethodGet, "/assets/chunk-123.js", nil))
	rawETag := rawRec.Header().Get("ETag")

	inmRec := httptest.NewRecorder()
	inmReq := httptest.NewRequest(http.MethodGet, "/assets/chunk-123.js", nil)
	inmReq.Header.Set("If-None-Match", `"stale-a", W/`+rawETag+`, "stale-b"`)
	h.ServeHTTP(inmRec, inmReq)
	if inmRec.Code != http.StatusNotModified || inmRec.Body.Len() != 0 {
		t.Fatalf("weak multi-value If-None-Match expected 304, got %d len=%d", inmRec.Code, inmRec.Body.Len())
	}

	// 5. Non-GET/HEAD returns 405 Method Not Allowed.
	postRec := httptest.NewRecorder()
	h.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/", nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST /, got %d", postRec.Code)
	}
}
