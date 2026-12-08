// Package safeurl guards outbound HTTP targets whose value comes from
// configuration or from another service's registration. Without it, a caller
// that can store a URL — a cluster's Doris FE address, an instance's
// metrics_url — can make this process issue requests into the network it runs
// in: the cloud metadata endpoint, a loopback admin port, an internal service.
//
// Two layers are provided and both matter:
//
//   - Check validates a URL before it is stored or used. It rejects non-HTTP
//     schemes, literal blocked addresses and names that resolve to one.
//   - DialControl is the net.Dialer.Control hook. It sees the address the
//     dialer is about to connect to, after DNS, so it is what stops DNS
//     rebinding and the integer/octal IPv4 spellings netip.ParseAddr rejects.
//
// A hostname that does not resolve at check time passes Check; only the dial
// guard can catch it later, so a caller that supplies its own http.Client
// loses the second layer.
package safeurl

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// lookupTimeout bounds the DNS resolution Check performs. A name that cannot
// be resolved is not rejected: the target may only be reachable later, and the
// dial guard still applies.
const lookupTimeout = 2 * time.Second

// Policy decides which targets a process may reach.
type Policy struct {
	// AllowedHosts exempts a target from every check, which is how a loopback or
	// link-local service is opted back in. Entries are matched
	// case-insensitively and may be a hostname ("doris-fe"), a wildcard suffix
	// ("*.doris.internal"), an IP ("10.0.0.5") or a CIDR ("10.0.0.0/8").
	AllowedHosts []string
	// AllowPrivate permits RFC 1918 / RFC 4193 unicast targets. Loopback,
	// link-local, unspecified, multicast and reserved ranges stay blocked
	// regardless; those are the addresses that reach the host itself or the
	// infrastructure it runs on.
	AllowPrivate bool
}

// Check reports whether raw is an HTTP(S) URL this policy allows.
func (p Policy) Check(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("url is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid url: %w", err)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
	default:
		return fmt.Errorf("unsupported url scheme %q: only http and https are allowed", parsed.Scheme)
	}
	host := parsed.Hostname()
	if host == "" {
		return errors.New("url host is required")
	}
	if p.hostAllowed(host) {
		return nil
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if reason, blocked := p.blockedAddr(ip.Unmap()); blocked {
			return fmt.Errorf("url host %s is not allowed: %s", host, reason)
		}
		return nil
	}
	if isLoopbackName(host) {
		return fmt.Errorf("url host %q is not allowed: loopback name", host)
	}
	ctx, cancel := context.WithTimeout(context.Background(), lookupTimeout)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		// Unresolvable now does not mean unreachable later; the dial guard is
		// the layer that decides at connection time.
		return nil
	}
	for _, ip := range addrs {
		if reason, blocked := p.blockedAddr(ip.Unmap()); blocked {
			return fmt.Errorf("url host %q resolves to %s, which is not allowed: %s", host, ip, reason)
		}
	}
	return nil
}

// DialControl is a net.Dialer.Control hook enforcing the policy on the address
// the dialer resolved.
func (p Policy) DialControl(network, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("refusing to dial %q: %w", address, err)
	}
	if p.hostAllowed(host) {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("refusing to dial %q: not an IP address", address)
	}
	if reason, blocked := p.blockedAddr(ip.Unmap()); blocked {
		return fmt.Errorf("refusing to dial %s: %s", address, reason)
	}
	return nil
}

// Client returns an HTTP client whose dialer enforces the policy.
func (p Policy) Client(timeout time.Duration) *http.Client {
	return p.WrapClient(&http.Client{Timeout: timeout})
}

// WrapClient returns a copy of client whose transport dials through the policy.
// The caller's client is left untouched; a client with a custom DialContext
// keeps it only if it has no Transport, because a transport-level guard cannot
// be attached to a dialer the caller owns.
func (p Policy) WrapClient(client *http.Client) *http.Client {
	if client == nil {
		client = &http.Client{}
	}
	wrapped := *client
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	transport, ok := base.(*http.Transport)
	if !ok {
		// A RoundTripper that is not an *http.Transport cannot be guarded at
		// dial time; Check still applies to every URL.
		return &wrapped
	}
	clone := transport.Clone()
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: p.DialControl}
	if transport.DialContext != nil {
		// Preserve a caller-supplied dialer: it may be needed for a proxy or a
		// test server. It resolves names itself, so only literal addresses can
		// be screened here.
		inner := transport.DialContext
		clone.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if err := p.checkLiteral(addr); err != nil {
				return nil, err
			}
			return inner(ctx, network, addr)
		}
	} else {
		clone.DialContext = dialer.DialContext
	}
	wrapped.Transport = clone
	return &wrapped
}

func (p Policy) checkLiteral(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("refusing to dial %q: %w", address, err)
	}
	if p.hostAllowed(host) {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return nil
	}
	if reason, blocked := p.blockedAddr(ip.Unmap()); blocked {
		return fmt.Errorf("refusing to dial %s: %s", address, reason)
	}
	return nil
}

// reserved lists ranges that are neither private nor one of the categories
// netip.Addr already reports, but that must not be reachable through a
// user-supplied URL: "this network", CGNAT, benchmarking, reserved, the IPv6
// discard and documentation prefixes, and the NAT64 prefix that can carry an
// embedded IPv4 target past the IPv4 checks.
var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("64:ff9b::/96"),
}

func (p Policy) blockedAddr(ip netip.Addr) (string, bool) {
	switch {
	case ip.IsUnspecified():
		return "unspecified address", true
	case ip.IsLoopback():
		return "loopback address", true
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return "link-local address", true
	case ip.IsMulticast():
		return "multicast address", true
	case !ip.IsGlobalUnicast():
		return "non-unicast address", true
	}
	for _, prefix := range reserved {
		if prefix.Contains(ip) {
			return "reserved address", true
		}
	}
	if !p.AllowPrivate && ip.IsPrivate() {
		return "private address", true
	}
	return "", false
}

func (p Policy) hostAllowed(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if host == "" {
		return false
	}
	var ip netip.Addr
	if parsed, err := netip.ParseAddr(host); err == nil {
		ip = parsed.Unmap()
	}
	for _, entry := range p.AllowedHosts {
		entry = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(entry), "."))
		if entry == "" {
			continue
		}
		if entry == host {
			return true
		}
		if suffix, ok := strings.CutPrefix(entry, "*."); ok {
			if host != suffix && strings.HasSuffix(host, "."+suffix) {
				return true
			}
			continue
		}
		if prefix, err := netip.ParsePrefix(entry); err == nil && ip.IsValid() && prefix.Contains(ip) {
			return true
		}
	}
	return false
}

func isLoopbackName(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	return host == "localhost" || strings.HasSuffix(host, ".localhost")
}
