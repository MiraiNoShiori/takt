package security

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCryptoBox_RoundTripAndTamperDetection(t *testing.T) {
	unconfigured, err := NewCryptoBox("")
	if err != nil {
		t.Fatalf("NewCryptoBox empty failed: %v", err)
	}
	if unconfigured.Configured() {
		t.Fatalf("expected unconfigured box")
	}
	if _, err := unconfigured.Encrypt("secret"); err != ErrSecretKeyNotConfigured {
		t.Fatalf("expected ErrSecretKeyNotConfigured, got %v", err)
	}

	box, err := NewCryptoBox("test-master-passphrase-123")
	if err != nil {
		t.Fatalf("NewCryptoBox failed: %v", err)
	}
	c1, err := box.Encrypt("super-secret-token")
	if err != nil {
		t.Fatalf("Encrypt failed: %v", err)
	}
	c2, err := box.Encrypt("super-secret-token")
	if err != nil {
		t.Fatalf("second Encrypt failed: %v", err)
	}
	if c1 == c2 {
		t.Fatalf("expected random nonce to produce distinct ciphertexts")
	}
	if strings.Contains(c1, "super-secret-token") {
		t.Fatalf("ciphertext leaked plaintext")
	}

	plain, err := box.Decrypt(c1)
	if err != nil {
		t.Fatalf("Decrypt failed: %v", err)
	}
	if plain != "super-secret-token" {
		t.Fatalf("got %q, want super-secret-token", plain)
	}

	// Tamper with ciphertext.
	tampered := c1[:len(c1)-2] + "AA"
	if _, err := box.Decrypt(tampered); err == nil {
		t.Fatalf("expected tampered ciphertext to fail authentication")
	}

	// Different key must fail decryption.
	otherBox, _ := NewCryptoBox("other-master-key")
	if _, err := otherBox.Decrypt(c1); err == nil {
		t.Fatalf("expected wrong key to fail decryption")
	}
}

func TestSecretRefsAndRedactor(t *testing.T) {
	refs := ExtractSecretRefs(
		"curl -H 'Authorization: Bearer ${{secrets.API_TOKEN}}' https://example.com/${{ secrets.TENANT_ID }}",
		"echo ${{secrets.API_TOKEN}}",
	)
	want := []string{"API_TOKEN", "TENANT_ID"}
	if !reflect.DeepEqual(refs, want) {
		t.Fatalf("ExtractSecretRefs got %v, want %v", refs, want)
	}

	expanded, err := ExpandSecretRefs("Bearer ${{secrets.API_TOKEN}} / ${{secrets.TENANT_ID}}", map[string]string{
		"API_TOKEN": "tok_live_9876543210",
		"TENANT_ID": "org_alpha",
	})
	if err != nil {
		t.Fatalf("ExpandSecretRefs failed: %v", err)
	}
	if expanded != "Bearer tok_live_9876543210 / org_alpha" {
		t.Fatalf("unexpected expanded string: %q", expanded)
	}

	if _, err := ExpandSecretRefs("Bearer ${{secrets.MISSING_KEY}}", map[string]string{}); err == nil {
		t.Fatalf("expected error for missing secret")
	}

	redactor := NewRedactor([]string{"tok_live", "tok_live_9876543210", "abc"})
	out := redactor.Redact("auth=tok_live_9876543210 short=abc partial=tok_live")
	if strings.Contains(out, "tok_live") || strings.Contains(out, "9876543210") {
		t.Fatalf("secret leaked after redaction: %q", out)
	}
	if out != "auth=[REDACTED] short=abc partial=[REDACTED]" {
		t.Fatalf("unexpected redacted output: %q", out)
	}
}

func TestAuthenticator_BearerAndSessionCookie(t *testing.T) {
	auth := NewAuthenticator("static-api-token", "admin-pass-42", "signing-secret", time.Hour)
	if !auth.Enabled() {
		t.Fatalf("expected auth enabled")
	}
	if !auth.VerifyLogin("admin-pass-42") || !auth.VerifyLogin("static-api-token") {
		t.Fatalf("expected valid login credentials to pass")
	}
	if auth.VerifyLogin("wrong") {
		t.Fatalf("expected wrong credential to fail")
	}

	now := time.Now().UTC()
	jwtToken, _, err := auth.IssueSessionToken("admin", now)
	if err != nil {
		t.Fatalf("IssueSessionToken failed: %v", err)
	}
	if !auth.VerifyToken(jwtToken, now.Add(5*time.Minute)) {
		t.Fatalf("expected valid session token")
	}
	if auth.VerifyToken(jwtToken, now.Add(2*time.Hour)) {
		t.Fatalf("expected expired session token to fail")
	}
	if auth.VerifyToken(jwtToken+"x", now) {
		t.Fatalf("expected tampered session token to fail")
	}

	handler := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Unauthenticated request rejected.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Bearer static token accepted.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
	req.Header.Set("Authorization", "Bearer static-api-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with bearer token, got %d", rec.Code)
	}

	// Session cookie accepted (supports browser EventSource SSE).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/runs/1/logs/stream", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookieName, Value: jwtToken})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with session cookie, got %d", rec.Code)
	}
}
