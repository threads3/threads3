// Package netguard is the shared SSRF guard for outbound HTTP: an
// http.Client whose every connection (each redirect hop included) is
// checked at dial time and refuses loopback/private/link-local/CGNAT/
// multicast/unspecified and IPv4-mapped equivalents unless AllowPrivate.
package netguard

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// Options configures Client.
type Options struct {
	// AllowPrivate lifts the private/reserved-address refusal (dev/tests).
	AllowPrivate bool
	// Timeout bounds the whole request; 0 → 20 s.
	Timeout time.Duration
	// MaxRedirects bounds redirect hops; 0 → 3.
	MaxRedirects int
	// SameOrigin additionally refuses redirects to a different host.
	SameOrigin bool
	// Egress additionally enforces a method/host/port allowlist for every
	// request, including redirect hops.
	Egress *EgressPolicy
}

// EgressRule allows outbound HTTP(S) to Host (exact lower-case host or
// a subdomain of "*.suffix"; the wildcard does not include the apex) on the
// listed ports using the listed methods. Empty ports mean 80 and 443;
// empty methods mean any method.
type EgressRule struct {
	Host    string   `json:"host"`
	Ports   []int    `json:"ports,omitempty"`
	Methods []string `json:"methods,omitempty"`
}

// EgressPolicy is an outbound allowlist. A nil policy means no declaration
// (backward-compatible unrestricted use); a non-nil policy with no rules
// denies every URL.
type EgressPolicy struct {
	Rules []EgressRule `json:"rules,omitempty"`
}

// Allows reports whether method on u is allowed by the policy. Only http
// and https URLs can be allowed.
func (p *EgressPolicy) Allows(method string, u *url.URL) bool {
	if p == nil {
		return true
	}
	if u == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return false
	}
	method = strings.ToUpper(method)
	if method == "" {
		method = http.MethodGet
	}
	port := 0
	if raw := u.Port(); raw != "" {
		fmt.Sscanf(raw, "%d", &port)
	} else if u.Scheme == "https" {
		port = 443
	} else {
		port = 80
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	for _, rule := range p.Rules {
		if !hostMatches(rule.Host, host) || !methodAllowed(rule.Methods, method) || !portAllowed(rule.Ports, port) {
			continue
		}
		return true
	}
	return false
}

func hostMatches(pattern, host string) bool {
	pattern = strings.ToLower(strings.TrimSpace(strings.TrimSuffix(pattern, ".")))
	if strings.HasPrefix(pattern, "*.") {
		suffix := strings.TrimPrefix(pattern, "*.")
		return strings.HasSuffix(host, "."+suffix)
	}
	return pattern == host
}

func methodAllowed(methods []string, method string) bool {
	if len(methods) == 0 {
		return true
	}
	for _, m := range methods {
		if strings.EqualFold(m, method) {
			return true
		}
	}
	return false
}

func portAllowed(ports []int, port int) bool {
	if len(ports) == 0 {
		return port == 80 || port == 443
	}
	for _, p := range ports {
		if p == port {
			return true
		}
	}
	return false
}

type egressTransport struct {
	base   http.RoundTripper
	policy *EgressPolicy
}

func (t egressTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.policy != nil && !t.policy.Allows(r.Method, r.URL) {
		return nil, fmt.Errorf("egress policy denies %s %s request", r.Method, r.URL.Scheme)
	}
	return t.base.RoundTrip(r)
}

var (
	cgnat    = netip.MustParsePrefix("100.64.0.0/10")
	ietf     = netip.MustParsePrefix("192.0.0.0/24")
	benchnet = netip.MustParsePrefix("198.18.0.0/15")
	reserved = netip.MustParsePrefix("240.0.0.0/4") // includes 255.255.255.255
	teredo   = netip.MustParsePrefix("2001::/32")
	discard  = netip.MustParsePrefix("100::/64")
	siteLoc  = netip.MustParsePrefix("fec0::/10")
)

// Blocked reports whether connecting to ip is refused by the SSRF guard:
// loopback/private/link-local/interface-local + all multicast,
// unspecified, 0.0.0.0/8, 100.64/10 CGNAT, 192.0.0.0/24, 198.18/15,
// 240/4, Teredo, the discard prefix and deprecated site-local — also in
// IPv4-mapped, IPv4-compatible, NAT64 and 6to4 forms.
func Blocked(ip netip.Addr) bool {
	ip = ip.Unmap()
	if ip.Is6() {
		b := ip.As16()
		switch {
		case b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xff && b[3] == 0x9b && allZero(b[4:12]): // NAT64
			return Blocked(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
		case b[0] == 0x20 && b[1] == 0x02: // 6to4
			return Blocked(netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]}))
		case allZero(b[:12]) && !ip.IsUnspecified() && !ip.IsLoopback(): // IPv4-compatible ::a.b.c.d
			return Blocked(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
		}
		if teredo.Contains(ip) || discard.Contains(ip) || siteLoc.Contains(ip) {
			return true
		}
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	if ip.Is4() {
		b := ip.As4()
		if b[0] == 0 || cgnat.Contains(ip) || ietf.Contains(ip) || benchnet.Contains(ip) || reserved.Contains(ip) {
			return true
		}
	}
	return false
}

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// GuardControl returns the dialer Control func refusing blocked hosts.
func GuardControl(allowPrivate bool) func(network, address string, _ syscall.RawConn) error {
	return func(network, address string, _ syscall.RawConn) error {
		if allowPrivate {
			return nil
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("blocked: bad address %q", address)
		}
		ip, err := netip.ParseAddr(host)
		if err != nil || Blocked(ip) {
			return fmt.Errorf("blocked: %s is a private or reserved address", host)
		}
		return nil
	}
}

// Client is an http.Client with the SSRF guard at connect time (every
// redirect hop too), no proxy, bounded redirects, http/https only.
func Client(opts Options) *http.Client {
	if opts.Timeout <= 0 {
		opts.Timeout = 20 * time.Second
	}
	if opts.MaxRedirects <= 0 {
		opts.MaxRedirects = 3
	}
	var transport http.RoundTripper = &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, Control: GuardControl(opts.AllowPrivate)}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: opts.Timeout,
		DisableKeepAlives:     true,
	}
	if opts.Egress != nil {
		transport = egressTransport{base: transport, policy: opts.Egress}
	}
	return &http.Client{
		Timeout:   opts.Timeout,
		Transport: transport,
		CheckRedirect: func(r *http.Request, via []*http.Request) error {
			if len(via) > opts.MaxRedirects {
				return fmt.Errorf("stopped after %d redirects", opts.MaxRedirects)
			}
			if r.URL.Scheme != "http" && r.URL.Scheme != "https" {
				return fmt.Errorf("redirect to a non-http URL refused")
			}
			if opts.SameOrigin && len(via) > 0 &&
				!sameOrigin(via[0].URL, r.URL) {
				return fmt.Errorf("redirect to a different origin refused")
			}
			return nil
		},
	}
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) &&
		strings.EqualFold(a.Hostname(), b.Hostname()) &&
		effectivePort(a) == effectivePort(b)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	if strings.EqualFold(u.Scheme, "http") {
		return "80"
	}
	return ""
}
