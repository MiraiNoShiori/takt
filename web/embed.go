package web

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
)

//go:embed all:dist
var distAssets embed.FS

// DistFS returns the embedded production frontend assets rooted at dist/.
func DistFS() (fs.FS, error) {
	return fs.Sub(distAssets, "dist")
}

type embeddedAsset struct {
	contentType  string
	cacheControl string
	raw          []byte
	gzipped      []byte
	rawETag      string
	gzipETag     string
	compressible bool
}

var explicitMIMETypes = map[string]string{
	".html":  "text/html; charset=utf-8",
	".js":    "application/javascript; charset=utf-8",
	".mjs":   "application/javascript; charset=utf-8",
	".css":   "text/css; charset=utf-8",
	".svg":   "image/svg+xml",
	".json":  "application/json; charset=utf-8",
	".png":   "image/png",
	".jpg":   "image/jpeg",
	".jpeg":  "image/jpeg",
	".webp":  "image/webp",
	".ico":   "image/x-icon",
	".woff2": "font/woff2",
	".txt":   "text/plain; charset=utf-8",
}

var compressibleExts = map[string]bool{
	".html": true,
	".js":   true,
	".mjs":  true,
	".css":  true,
	".svg":  true,
	".json": true,
}

var (
	staticHandlerOnce sync.Once
	staticHandlerInst http.Handler
)

// StaticHandler returns an http.Handler serving embedded dist/ assets with
// pre-compressed gzip payloads, explicit MIME types, ETag/304 negotiation,
// and SPA index.html fallback.
func StaticHandler() http.Handler {
	staticHandlerOnce.Do(func() {
		staticHandlerInst = newStaticHandler(distAssets, "dist")
	})
	return staticHandlerInst
}

func newStaticHandler(root fs.FS, prefix string) http.Handler {
	sub, err := fs.Sub(root, prefix)
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "console assets unavailable", http.StatusNotFound)
		})
	}

	assets := make(map[string]*embeddedAsset)
	_ = fs.WalkDir(sub, ".", func(relPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || d.Name() == ".gitkeep" {
			return nil
		}
		data, readErr := fs.ReadFile(sub, relPath)
		if readErr != nil {
			return nil
		}

		ext := strings.ToLower(path.Ext(relPath))
		ct := explicitMIMETypes[ext]
		if ct == "" {
			ct = mime.TypeByExtension(ext)
		}
		if ct == "" {
			ct = "application/octet-stream"
		}

		cacheControl := "public, max-age=3600"
		if relPath == "index.html" || ext == ".html" {
			cacheControl = "no-cache"
		} else if strings.HasPrefix(relPath, "assets/") {
			cacheControl = "public, max-age=31536000, immutable"
		}

		sum := sha256.Sum256(data)
		tagBase := hex.EncodeToString(sum[:8])
		asset := &embeddedAsset{
			contentType:  ct,
			cacheControl: cacheControl,
			raw:          data,
			rawETag:      `"` + tagBase + `-raw"`,
		}

		if compressibleExts[ext] {
			var buf bytes.Buffer
			gz, gzErr := gzip.NewWriterLevel(&buf, gzip.BestCompression)
			if gzErr == nil {
				_, wErr := gz.Write(data)
				cErr := gz.Close()
				if wErr == nil && cErr == nil && buf.Len() < len(data) {
					asset.gzipped = buf.Bytes()
					asset.gzipETag = `"` + tagBase + `-gzip"`
					asset.compressible = true
				}
			}
		}

		assets[relPath] = asset
		return nil
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		cleaned := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
		if cleaned == "" || cleaned == "." {
			cleaned = "index.html"
		}

		asset, ok := assets[cleaned]
		if !ok {
			if strings.HasPrefix(cleaned, "assets/") {
				http.NotFound(w, r)
				return
			}
			asset, ok = assets["index.html"]
			if !ok {
				http.Error(w, "console assets not built", http.StatusNotFound)
				return
			}
		}

		serveEmbeddedAsset(w, r, asset)
	})
}

func serveEmbeddedAsset(w http.ResponseWriter, r *http.Request, asset *embeddedAsset) {
	useGzip := asset.compressible && acceptsGzip(r.Header.Get("Accept-Encoding"))
	payload := asset.raw
	etag := asset.rawETag
	if useGzip {
		payload = asset.gzipped
		etag = asset.gzipETag
	}

	h := w.Header()
	h.Set("Content-Type", asset.contentType)
	h.Set("Cache-Control", asset.cacheControl)
	h.Set("Vary", "Accept-Encoding")
	h.Set("ETag", etag)
	if useGzip {
		h.Set("Content-Encoding", "gzip")
	}

	if ifNoneMatchSatisfied(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	h.Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(payload)
}

func acceptsGzip(header string) bool {
	if header == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segments := strings.Split(part, ";")
		coding := strings.ToLower(strings.TrimSpace(segments[0]))
		if coding != "gzip" && coding != "*" {
			continue
		}
		q := 1.0
		for _, param := range segments[1:] {
			param = strings.TrimSpace(param)
			if strings.HasPrefix(strings.ToLower(param), "q=") {
				if parsed, err := strconv.ParseFloat(strings.TrimSpace(param[2:]), 64); err == nil {
					q = parsed
				}
			}
		}
		if q > 0 {
			return true
		}
	}
	return false
}

func ifNoneMatchSatisfied(header, currentETag string) bool {
	if header == "" {
		return false
	}
	normCurrent := normalizeETag(currentETag)
	for _, candidate := range strings.Split(header, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		if candidate == "*" || normalizeETag(candidate) == normCurrent {
			return true
		}
	}
	return false
}

func normalizeETag(tag string) string {
	tag = strings.TrimSpace(tag)
	if strings.HasPrefix(tag, "W/") {
		tag = strings.TrimSpace(tag[2:])
	}
	return tag
}
