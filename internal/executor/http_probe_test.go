package executor

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/MiraiNoShiori/takt/internal/model"
)

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{
		"0.0.0.0",
		"127.0.0.1",
		"127.255.255.254",
		"10.0.0.1",
		"172.16.0.1",
		"172.31.255.255",
		"192.168.1.1",
		"169.254.169.254", // Cloud metadata endpoint
		"100.64.0.1",      // CGNAT
		"198.18.0.1",      // Benchmarking
		"224.0.0.1",       // Multicast
		"::",
		"::1",
		"fc00::1",
		"fd12:3456::1",
		"fe80::1",
		"::ffff:127.0.0.1",
		"::ffff:169.254.169.254",
	}
	for _, raw := range blocked {
		addr := netip.MustParseAddr(raw)
		if !IsBlockedIP(addr) {
			t.Errorf("expected IP %s to be blocked by SSRF guard", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"2606:4700:4700::1111",
	}
	for _, raw := range allowed {
		addr := netip.MustParseAddr(raw)
		if IsBlockedIP(addr) {
			t.Errorf("expected public IP %s to be allowed", raw)
		}
	}
}

func TestValidateProbeURL_BlocksSSRF(t *testing.T) {
	badURLs := []string{
		"http://localhost:8080/health",
		"http://sub.localhost/test",
		"http://127.0.0.1:8080/admin",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5/internal",
		"http://[::1]:8080/",
		"file:///etc/passwd",
		"gopher://127.0.0.1:6379/_INFO",
	}
	for _, u := range badURLs {
		_, err := ValidateProbeURL(u, false)
		if !errors.Is(err, ErrSSRFBlocked) {
			t.Errorf("expected ErrSSRFBlocked for %q, got %v", u, err)
		}
	}
}

type fakeResolver struct {
	ips []net.IPAddr
}

func (f fakeResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	return f.ips, nil
}

func TestSafeDialContext_BlocksDualRecordDNSRebinding(t *testing.T) {
	resolver := fakeResolver{
		ips: []net.IPAddr{
			{IP: net.ParseIP("93.184.216.34")},
			{IP: net.ParseIP("127.0.0.1")},
		},
	}
	_, err := safeDialContext(context.Background(), &net.Dialer{}, resolver, false, "tcp", "rebind.example.com:80")
	if !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("expected ErrSSRFBlocked when DNS returns any private IP, got %v", err)
	}
}

func TestHTTPProbe_BlocksLoopbackByDefault(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secret-internal"))
	}))
	defer srv.Close()

	exec := NewHTTPProbeExecutor(false, 4096)
	res := exec.Execute(context.Background(), model.HTTPProbeSpec{URL: srv.URL}, func(model.LogStream, string) {})
	if res.Status != model.RunFailed {
		t.Fatalf("expected RunFailed for loopback SSRF target, got %s", res.Status)
	}
	if res.ErrorMessage == "" {
		t.Fatal("expected non-empty error message")
	}
}

func TestHTTPProbe_RedirectToLoopbackBlocked(t *testing.T) {
	client := NewSafeHTTPClient(false)
	targetReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/secret", nil)
	prevReq, _ := http.NewRequest(http.MethodGet, "https://example.com/start", nil)

	err := client.CheckRedirect(targetReq, []*http.Request{prevReq})
	if !errors.Is(err, ErrSSRFBlocked) {
		t.Fatalf("expected redirect to loopback to return ErrSSRFBlocked, got %v", err)
	}
}

func TestHTTPProbe_StatusBodyAndTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"healthy"}`))
		case "/slow":
			time.Sleep(500 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	exec := NewHTTPProbeExecutor(true, 4096)

	res := exec.Execute(context.Background(), model.HTTPProbeSpec{
		URL:            srv.URL + "/ok",
		ExpectedStatus: http.StatusOK,
		BodyContains:   "healthy",
	}, func(model.LogStream, string) {})
	if res.Status != model.RunSucceeded {
		t.Fatalf("expected RunSucceeded, got %s (%s)", res.Status, res.ErrorMessage)
	}

	res = exec.Execute(context.Background(), model.HTTPProbeSpec{
		URL:            srv.URL + "/ok",
		ExpectedStatus: http.StatusOK,
		BodyContains:   "missing-token",
	}, func(model.LogStream, string) {})
	if res.Status != model.RunFailed {
		t.Fatalf("expected RunFailed on body mismatch, got %s", res.Status)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	res = exec.Execute(ctx, model.HTTPProbeSpec{URL: srv.URL + "/slow"}, func(model.LogStream, string) {})
	if res.Status != model.RunTimedOut {
		t.Fatalf("expected RunTimedOut, got %s (%s)", res.Status, res.ErrorMessage)
	}
}
