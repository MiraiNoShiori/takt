package web

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestStaticHandlerServingAndNegotiation(t *testing.T) {
	rawJS := strings.Repeat("console.log('takt-static-handler-test');\n", 16)
	rawHTML := "<!doctype html><html><body><div id=\"root\"></div></body></html>"
	mockFS := fstest.MapFS{
		"dist/index.html":            {Data: []byte(rawHTML)},
		"dist/assets/index-test.js":  {Data: []byte(rawJS)},
		"dist/assets/index-test.css": {Data: []byte(strings.Repeat("body{color:#111}", 16))},
		"dist/logo.svg":              {Data: []byte(strings.Repeat("<svg></svg>", 8))},
		"dist/manifest.json":         {Data: []byte(strings.Repeat(`{"name":"takt"}`, 6))},
	}

	h := newStaticHandler(mockFS, "dist")

	t.Run("root serves index.html with no-cache", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
			t.Fatalf("unexpected Content-Type: %q", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
			t.Fatalf("unexpected Cache-Control: %q", got)
		}
		if got := rec.Header().Get("Vary"); got != "Accept-Encoding" {
			t.Fatalf("unexpected Vary: %q", got)
		}
		if rec.Body.String() != rawHTML {
			t.Fatalf("unexpected body: %q", rec.Body.String())
		}
	})

	t.Run("js asset serves explicit MIME, immutable cache, and pre-gzipped payload", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/assets/index-test.js", nil)
		req.Header.Set("Accept-Encoding", "gzip, deflate, br")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "application/javascript; charset=utf-8" {
			t.Fatalf("unexpected MIME: %q", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
			t.Fatalf("unexpected Cache-Control: %q", got)
		}
		if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
			t.Fatalf("expected gzip Content-Encoding, got %q", got)
		}
		gzipETag := rec.Header().Get("ETag")
		if !strings.HasSuffix(gzipETag, `-gzip"`) {
			t.Fatalf("expected -gzip ETag, got %q", gzipETag)
		}

		zr, err := gzip.NewReader(rec.Body)
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		defer zr.Close()
		decompressed, err := io.ReadAll(zr)
		if err != nil {
			t.Fatalf("read gzip: %v", err)
		}
		if string(decompressed) != rawJS {
			t.Fatalf("decompressed JS mismatch")
		}

		// Raw request gets distinct -raw ETag.
		rawReq := httptest.NewRequest(http.MethodGet, "/assets/index-test.js", nil)
		rawRec := httptest.NewRecorder()
		h.ServeHTTP(rawRec, rawReq)
		rawETag := rawRec.Header().Get("ETag")
		if !strings.HasSuffix(rawETag, `-raw"`) || rawETag == gzipETag {
			t.Fatalf("expected distinct -raw ETag, got %q vs %q", rawETag, gzipETag)
		}
		if rawRec.Header().Get("Content-Encoding") != "" {
			t.Fatalf("expected empty Content-Encoding for raw request")
		}

		// Multi-value weak If-None-Match triggers 304 Not Modified.
		req304 := httptest.NewRequest(http.MethodGet, "/assets/index-test.js", nil)
		req304.Header.Set("Accept-Encoding", "gzip")
		req304.Header.Set("If-None-Match", `"other-tag", W/`+gzipETag)
		rec304 := httptest.NewRecorder()
		h.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("expected 304, got %d", rec304.Code)
		}
		if rec304.Body.Len() != 0 {
			t.Fatalf("expected empty body on 304")
		}
	})

	t.Run("HEAD suppresses body and SPA route falls back to index.html", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, "/runs/123", nil)
		req.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
			t.Fatalf("unexpected Content-Type: %q", got)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("expected empty body for HEAD, got %d bytes", rec.Body.Len())
		}
	})

	t.Run("missing asset returns 404 instead of index.html", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/assets/does-not-exist.js", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for missing /assets/*, got %d", rec.Code)
		}
	})

	t.Run("svg and json MIME types", func(t *testing.T) {
		for path, wantCT := range map[string]string{
			"/logo.svg":      "image/svg+xml",
			"/manifest.json": "application/json; charset=utf-8",
		} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if got := rec.Header().Get("Content-Type"); got != wantCT {
				t.Fatalf("%s: expected %q, got %q", path, wantCT, got)
			}
		}
	})
}
