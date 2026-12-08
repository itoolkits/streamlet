package safeurl

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCheckRejectsNonHTTPAndBlockedTargets(t *testing.T) {
	policy := Policy{}
	blocked := []string{
		"",
		"doris-fe:8030",
		"file:///etc/passwd",
		"gopher://127.0.0.1:8030/_",
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1:8030",
		"http://[::1]:8030",
		"http://localhost:8030",
		"http://LOCALHOST.:8030",
		"http://0.0.0.0:8030",
		"http://[::]:8030",
		"http://10.0.0.5:8030",
		"http://192.168.1.10:8030",
		"http://[fd00::1]:8030",
		"http://100.64.0.1:8030",
		"http://224.0.0.1:8030",
		"http://[::ffff:127.0.0.1]:8030",
		"http://",
	}
	for _, raw := range blocked {
		if err := policy.Check(raw); err == nil {
			t.Errorf("Check(%q) = nil, want error", raw)
		}
	}
}

func TestCheckAllowsPublicAndAllowlistedTargets(t *testing.T) {
	policy := Policy{AllowedHosts: []string{"127.0.0.1", "*.doris.internal", "10.20.0.0/16"}}
	allowed := []string{
		"http://203.0.113.10:8030",
		"https://doris.example.com",
		"http://127.0.0.1:8030/api/x",
		"http://fe.doris.internal:8030",
		"http://10.20.3.4:8030",
	}
	for _, raw := range allowed {
		if err := policy.Check(raw); err != nil {
			t.Errorf("Check(%q) = %v, want nil", raw, err)
		}
	}
	// The wildcard must not match a sibling domain. A name that does not resolve
	// passes Check by design — only the dial guard can reject it — so the
	// wildcard cases are asserted through hostAllowed instead.
	for _, host := range []string{"doris.internal", "evil-doris.internal"} {
		if policy.hostAllowed(host) {
			t.Errorf("hostAllowed(%q) = true, want false", host)
		}
	}
	if !policy.hostAllowed("fe.doris.internal") {
		t.Error("hostAllowed(fe.doris.internal) = false, want true")
	}
	if err := policy.Check("http://10.21.0.1:8030"); err == nil {
		t.Error("Check(10.21.0.1) = nil, want error")
	}
}

func TestCheckPrivateTargetsNeedAllowPrivate(t *testing.T) {
	policy := Policy{AllowPrivate: true}
	for _, raw := range []string{"http://10.0.0.5:8030", "http://172.16.4.4:8030", "http://[fd00::1]:8030"} {
		if err := policy.Check(raw); err != nil {
			t.Errorf("Check(%q) = %v, want nil", raw, err)
		}
	}
	// Loopback and link-local stay blocked even when private ranges are open.
	for _, raw := range []string{"http://127.0.0.1:8030", "http://169.254.169.254/"} {
		if err := policy.Check(raw); err == nil {
			t.Errorf("Check(%q) = nil, want error", raw)
		}
	}
}

func TestDialControlSeesTheResolvedAddress(t *testing.T) {
	policy := Policy{}
	for _, address := range []string{"127.0.0.1:8030", "169.254.169.254:80", "[::1]:8030", "10.0.0.5:8030", "0.0.0.0:80"} {
		if err := policy.DialControl("tcp", address, nil); err == nil {
			t.Errorf("DialControl(%q) = nil, want error", address)
		}
	}
	open := Policy{AllowPrivate: true, AllowedHosts: []string{"127.0.0.1"}}
	for _, address := range []string{"127.0.0.1:8030", "10.0.0.5:8030", "203.0.113.10:443"} {
		if err := open.DialControl("tcp", address, nil); err != nil {
			t.Errorf("DialControl(%q) = %v, want nil", address, err)
		}
	}
	if err := policy.DialControl("tcp", "example.com:80", nil); err == nil {
		t.Error("DialControl on a name = nil, want error: the dialer only passes resolved addresses")
	}
}

func TestClientRefusesBlockedTargetsAtDialTime(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	client := Policy{}.Client(0)
	resp, err := client.Get(server.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatalf("GET %s succeeded, want dial refused", server.URL)
	}
	if !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("GET %s error = %v, want a loopback rejection", server.URL, err)
	}

	allowed := Policy{AllowedHosts: []string{"127.0.0.1", "::1"}}.Client(0)
	resp, err = allowed.Get(server.URL)
	if err != nil {
		t.Fatalf("GET %s with allowlist = %v, want success", server.URL, err)
	}
	defer resp.Body.Close()
}
