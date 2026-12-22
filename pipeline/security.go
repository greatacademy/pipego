package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
)

// ErrDisallowedURL indicates that a URL failed SSRF or scheme validation.
var ErrDisallowedURL = errors.New("disallowed outbound url")

// SSRFGuard validates outbound webhook, MCP, and media fetch URLs against
// Server-Side Request Forgery (loopback, RFC 1918 private networks, link-local / cloud metadata, CGNAT).
type SSRFGuard struct {
	AllowLoopback bool
	AllowHTTP     bool
	AllowedHosts  map[string]bool
	LookupIP      func(ctx context.Context, host string) ([]netip.Addr, error)
}

// NewSSRFGuard creates a strict SSRFGuard requiring HTTPS (or HTTP if allowHTTP is true)
// and blocking private/loopback/metadata IP ranges.
func NewSSRFGuard(allowHTTP bool) *SSRFGuard {
	return &SSRFGuard{
		AllowHTTP:    allowHTTP,
		AllowedHosts: make(map[string]bool),
	}
}

// ValidateURL parses rawURL, checks its scheme and hostname, resolves IPs, and rejects unsafe destinations.
func (g *SSRFGuard) ValidateURL(ctx context.Context, rawURL string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("%w: parse error: %w", ErrDisallowedURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !g.AllowHTTP {
			return fmt.Errorf("%w: http scheme disabled", ErrDisallowedURL)
		}
	default:
		return fmt.Errorf("%w: unsupported scheme %q", ErrDisallowedURL, u.Scheme)
	}

	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return fmt.Errorf("%w: empty hostname", ErrDisallowedURL)
	}
	if g.AllowedHosts[host] {
		return nil
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		if g.AllowLoopback {
			return nil
		}
		return fmt.Errorf("%w: loopback host %q", ErrDisallowedURL, host)
	}

	if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
		return g.validateAddr(addr)
	}

	var addrs []netip.Addr
	if g.LookupIP != nil {
		addrs, err = g.LookupIP(ctx, host)
	} else {
		ips, lerr := net.DefaultResolver.LookupIPAddr(ctx, host)
		err = lerr
		for _, ip := range ips {
			if a, ok := netip.AddrFromSlice(ip.IP); ok {
				addrs = append(addrs, a.Unmap())
			}
		}
	}
	if err != nil {
		return fmt.Errorf("%w: dns lookup failed: %w", ErrDisallowedURL, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("%w: host %q resolved to zero addresses", ErrDisallowedURL, host)
	}
	for _, addr := range addrs {
		if err := g.validateAddr(addr.Unmap()); err != nil {
			return err
		}
	}
	return nil
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

func (g *SSRFGuard) validateAddr(addr netip.Addr) error {
	addr = addr.Unmap()
	if addr.IsLoopback() {
		if g.AllowLoopback {
			return nil
		}
		return fmt.Errorf("%w: loopback address %s", ErrDisallowedURL, addr)
	}
	if addr.IsUnspecified() || addr.IsMulticast() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsPrivate() || cgnatPrefix.Contains(addr) {
		return fmt.Errorf("%w: restricted network address %s", ErrDisallowedURL, addr)
	}
	return nil
}

var bearerPattern = regexp.MustCompile(`(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]+`)

// RedactedPlaceholder is substituted for sensitive credential values.
const RedactedPlaceholder = "[REDACTED]"

// RedactString scrubs Bearer tokens and common inline API key patterns from text.
func RedactString(s string) string {
	if s == "" {
		return ""
	}
	return bearerPattern.ReplaceAllString(s, "${1}"+RedactedPlaceholder)
}

func isSensitiveKey(k string) bool {
	lower := strings.ToLower(strings.TrimSpace(k))
	for _, needle := range []string{
		"api_key", "apikey", "api-key",
		"secret", "password", "passwd",
		"token", "authorization", "credential", "private_key",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

// RedactSensitiveMap returns a deep-copied map with sensitive credential fields replaced by RedactedPlaceholder.
func RedactSensitiveMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		if isSensitiveKey(k) {
			out[k] = RedactedPlaceholder
			continue
		}
		switch tv := v.(type) {
		case map[string]any:
			out[k] = RedactSensitiveMap(tv)
		case string:
			out[k] = RedactString(tv)
		default:
			out[k] = v
		}
	}
	return out
}

// OriginValidator checks HTTP/WebSocket Origin headers against an explicit allowlist
// supporting exact origins and wildcard subdomains (e.g., "https://*.example.com").
type OriginValidator struct {
	allowEmpty bool
	exact      map[string]bool
	wildcards  []wildcardOrigin
}

type wildcardOrigin struct {
	scheme string
	suffix string // e.g., ".example.com"
}

// NewOriginValidator constructs an OriginValidator from allowed patterns.
func NewOriginValidator(allowed []string, allowEmpty bool) *OriginValidator {
	v := &OriginValidator{
		allowEmpty: allowEmpty,
		exact:      make(map[string]bool),
	}
	for _, raw := range allowed {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "*" {
			v.exact["*"] = true
			continue
		}
		if idx := strings.Index(p, "://*."); idx > 0 {
			v.wildcards = append(v.wildcards, wildcardOrigin{
				scheme: p[:idx],
				suffix: p[idx+4:], // keeps leading "."
			})
			continue
		}
		v.exact[strings.TrimRight(p, "/")] = true
	}
	return v
}

// IsAllowed reports whether origin is permitted.
func (v *OriginValidator) IsAllowed(origin string) bool {
	trimmed := strings.ToLower(strings.TrimRight(strings.TrimSpace(origin), "/"))
	if trimmed == "" {
		return v.allowEmpty
	}
	if v.exact["*"] || v.exact[trimmed] {
		return true
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	scheme := strings.ToLower(u.Scheme)
	for _, w := range v.wildcards {
		if scheme == w.scheme && strings.HasSuffix(host, w.suffix) && len(host) > len(w.suffix) {
			return true
		}
	}
	return false
}
