package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const SessionCookieName = "takt_session"

var (
	ErrUnauthorized = errors.New("unauthorized")
)

// Authenticator validates API Bearer tokens and HMAC-SHA256 signed session tokens.
type Authenticator struct {
	apiToken      string
	adminPassword string
	signingKey    []byte
	sessionTTL    time.Duration
}

type sessionClaims struct {
	Sub string `json:"sub"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

// NewAuthenticator creates an Authenticator.
// Authentication is active only when apiToken or adminPassword is non-empty.
// signingSecret should be derived from TAKT_SECRET_KEY / TAKT_AUTH_TOKEN / TAKT_ADMIN_PASSWORD.
func NewAuthenticator(apiToken, adminPassword, signingSecret string, sessionTTL time.Duration) *Authenticator {
	apiToken = strings.TrimSpace(apiToken)
	adminPassword = strings.TrimSpace(adminPassword)
	if sessionTTL <= 0 {
		sessionTTL = 24 * time.Hour
	}

	var key []byte
	seed := strings.TrimSpace(signingSecret)
	if seed == "" {
		seed = apiToken + "|" + adminPassword
	}
	if seed != "|" && seed != "" {
		sum := sha256.Sum256([]byte("takt-session-v1:" + seed))
		key = sum[:]
	} else {
		key = make([]byte, 32)
		_, _ = rand.Read(key)
	}

	return &Authenticator{
		apiToken:      apiToken,
		adminPassword: adminPassword,
		signingKey:    key,
		sessionTTL:    sessionTTL,
	}
}

func (a *Authenticator) Enabled() bool {
	if a == nil {
		return false
	}
	return a.apiToken != "" || a.adminPassword != ""
}

// VerifyLogin checks a user-supplied password or API token for console login.
func (a *Authenticator) VerifyLogin(credential string) bool {
	if !a.Enabled() {
		return true
	}
	credential = strings.TrimSpace(credential)
	if credential == "" {
		return false
	}
	if a.adminPassword != "" && constantTimeEquals(credential, a.adminPassword) {
		return true
	}
	if a.apiToken != "" && constantTimeEquals(credential, a.apiToken) {
		return true
	}
	return false
}

// IssueSessionToken creates an HMAC-SHA256 signed token with JWT-compatible compact framing.
func (a *Authenticator) IssueSessionToken(subject string, now time.Time) (string, time.Time, error) {
	if subject == "" {
		subject = "admin"
	}
	exp := now.UTC().Add(a.sessionTTL)
	headerJSON := `{"alg":"HS256","typ":"JWT"}`
	payloadBytes, err := json.Marshal(sessionClaims{
		Sub: subject,
		Iat: now.UTC().Unix(),
		Exp: exp.Unix(),
	})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("marshal session claims: %w", err)
	}

	headerEnc := base64.RawURLEncoding.EncodeToString([]byte(headerJSON))
	payloadEnc := base64.RawURLEncoding.EncodeToString(payloadBytes)
	signingInput := headerEnc + "." + payloadEnc
	sig := a.sign(signingInput)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), exp, nil
}

// VerifyToken checks either the static API token or a signed session token.
func (a *Authenticator) VerifyToken(token string, now time.Time) bool {
	if !a.Enabled() {
		return true
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return false
	}
	if a.apiToken != "" && constantTimeEquals(token, a.apiToken) {
		return true
	}
	return a.verifySessionToken(token, now)
}

func (a *Authenticator) verifySessionToken(token string, now time.Time) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	signingInput := parts[0] + "." + parts[1]
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	expected := a.sign(signingInput)
	if !hmac.Equal(sig, expected) {
		return false
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims sessionClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return false
	}
	if claims.Exp <= now.UTC().Unix() {
		return false
	}
	return true
}

func (a *Authenticator) sign(signingInput string) []byte {
	mac := hmac.New(sha256.New, a.signingKey)
	_, _ = mac.Write([]byte(signingInput))
	return mac.Sum(nil)
}

// AuthenticateRequest inspects Authorization: Bearer <token> and the HttpOnly session cookie.
func (a *Authenticator) AuthenticateRequest(r *http.Request) bool {
	if !a.Enabled() {
		return true
	}
	now := time.Now().UTC()
	if authHeader := strings.TrimSpace(r.Header.Get("Authorization")); authHeader != "" {
		if strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
			token := strings.TrimSpace(authHeader[7:])
			if a.VerifyToken(token, now) {
				return true
			}
		}
	}
	if cookie, err := r.Cookie(SessionCookieName); err == nil && cookie.Value != "" {
		if a.verifySessionToken(cookie.Value, now) {
			return true
		}
	}
	return false
}

// SetSessionCookie writes the HttpOnly session cookie to the response.
func (a *Authenticator) SetSessionCookie(w http.ResponseWriter, r *http.Request, token string, expires time.Time) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    token,
		Path:     "/",
		Expires:  expires,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https"),
	})
}

// ClearSessionCookie clears the session cookie on logout.
func (a *Authenticator) ClearSessionCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https"),
	})
}

// Middleware rejects unauthenticated requests with 401 JSON when auth is enabled.
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.AuthenticateRequest(r) {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"authentication required"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func constantTimeEquals(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
