package executor

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var blockedPrefixes = mustParsePrefixes([]string{
	"0.0.0.0/8",       // RFC 1122 "this network"
	"10.0.0.0/8",      // RFC 1918 private
	"100.64.0.0/10",   // RFC 6598 CGNAT
	"127.0.0.0/8",     // RFC 1122 loopback
	"169.254.0.0/16",  // RFC 3927 link-local & cloud metadata (169.254.169.254)
	"172.16.0.0/12",   // RFC 1918 private
	"192.0.0.0/24",    // IETF protocol assignments
	"192.0.2.0/24",    // TEST-NET-1
	"192.168.0.0/16",  // RFC 1918 private
	"198.18.0.0/15",   // Benchmarking
	"198.51.100.0/24", // TEST-NET-2
	"203.0.113.0/24",  // TEST-NET-3
	"224.0.0.0/4",     // Multicast
	"240.0.0.0/4",     // Reserved / broadcast
	"::/128",          // IPv6 unspecified
	"::1/128",         // IPv6 loopback
	"100::/64",        // Discard-only
	"2001:db8::/32",   // Documentation
	"fc00::/7",        // IPv6 ULA private
	"fe80::/10",       // IPv6 link-local
	"ff00::/8",        // IPv6 multicast
	"64:ff9b::/96",    // NAT64 well-known prefix
	"64:ff9b:1::/48",  // NAT64 local-use prefix
})

func mustParsePrefixes(cidrs []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(cidrs))
	for _, raw := range cidrs {
		out = append(out, netip.MustParsePrefix(raw))
	}
	return out
}

// ValidateProbeURL ensures the URL uses http/https, has a host, and (when allowPrivate is false)
// rejects obvious local hostnames or blocked literal IPs before making any network call.
func ValidateProbeURL(rawURL string, allowPrivate bool) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("invalid url: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported scheme %q (only http/https allowed)", ErrSSRFBlocked, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("url must include a host")
	}

	if !allowPrivate {
		lowerHost := strings.ToLower(strings.TrimSuffix(host, "."))
		if lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") {
			return nil, fmt.Errorf("%w: localhost target %q is not allowed", ErrSSRFBlocked, host)
		}
		if addr, err := netip.ParseAddr(host); err == nil {
			if IsBlockedIP(addr) {
				return nil, fmt.Errorf("%w: ip %s is in a blocked range", ErrSSRFBlocked, addr)
			}
		}
	}
	return u, nil
}

// IsBlockedIP reports whether addr falls into any private, loopback, link-local, metadata, or reserved range.
func IsBlockedIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.Unmap()
	if addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return true
	}
	for _, prefix := range blockedPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// NewSafeHTTPClient builds an HTTP client that resolves DNS and validates every resolved IP
// right before dialing (preventing DNS rebinding) and validates every redirect hop.
func NewSafeHTTPClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	transport := &http.Transport{
		Proxy: nil, // Ignore ambient HTTP_PROXY to prevent bypassing SSRF checks.
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return safeDialContext(ctx, dialer, net.DefaultResolver, allowPrivate, network, addr)
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("stopped after 5 redirects")
			}
			if _, err := ValidateProbeURL(req.URL.String(), allowPrivate); err != nil {
				return err
			}
			return nil
		},
	}
}

type ipResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

func safeDialContext(
	ctx context.Context,
	dialer *net.Dialer,
	resolver ipResolver,
	allowPrivate bool,
	network, addr string,
) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("invalid target address %q: %w", addr, err)
	}

	if allowPrivate {
		return dialer.DialContext(ctx, network, addr)
	}

	if ipAddr, err := netip.ParseAddr(host); err == nil {
		if IsBlockedIP(ipAddr) {
			return nil, fmt.Errorf("%w: ip %s is not allowed", ErrSSRFBlocked, ipAddr)
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.Unmap().String(), port))
	}

	resolved, err := resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve host %q: %w", host, err)
	}
	if len(resolved) == 0 {
		return nil, fmt.Errorf("no IP addresses resolved for %q", host)
	}

	// Validate ALL resolved A/AAAA records before connecting to block dual-record SSRF tricks.
	validIPs := make([]netip.Addr, 0, len(resolved))
	for _, r := range resolved {
		parsed, ok := netip.AddrFromSlice(r.IP)
		if !ok || IsBlockedIP(parsed) {
			return nil, fmt.Errorf("%w: host %q resolved to blocked ip %s", ErrSSRFBlocked, host, r.IP.String())
		}
		validIPs = append(validIPs, parsed.Unmap())
	}

	var lastErr error
	for _, ip := range validIPs {
		conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}
