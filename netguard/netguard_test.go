package netguard

import (
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"
)

func TestBlockedAddresses(t *testing.T) {
	blocked := []string{"127.0.0.1", "127.9.9.9", "::1", "10.0.0.1", "172.16.5.4", "172.31.255.255", "192.168.1.1", "100.64.0.1", "100.127.255.254",
		"169.254.169.254", "169.254.0.1", "fe80::1", "fc00::1", "fd12:3456::1", "224.0.0.1", "ff02::1", "0.0.0.0", "0.1.2.3", "::",
		"::ffff:127.0.0.1", "::ffff:10.1.1.1", "::ffff:169.254.169.254", "64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "2002:7f00:1::1", "2002:c0a8:101::1",
		"192.0.0.1", "192.0.0.170", "198.18.0.1", "198.19.255.255", "240.0.0.1", "250.1.2.3", "255.255.255.255",
		"::7f00:1", "::a00:1", "::a9fe:a9fe", "::c0a8:101", "2001::1", "2001:0:4136:e378:8000:63bf:3fff:fdd2", "100::1", "100::ffff", "fec0::1", "feff::1"}
	for _, s := range blocked {
		if !Blocked(netip.MustParseAddr(s)) {
			t.Errorf("%s must be blocked", s)
		}
	}
	allowed := []string{"8.8.8.8", "1.1.1.1", "93.184.216.34", "100.63.255.255", "100.128.0.1", "172.15.0.1", "172.32.0.1", "2606:4700:4700::1111", "::ffff:8.8.8.8",
		"64:ff9b::808:808", "2002:808:808::1", "192.0.1.1", "198.17.255.255", "198.20.0.1", "8.8.4.4", "::808:808", "2001:db8::1", "100:0:0:1::1", "2a00:1450::1"}
	for _, s := range allowed {
		if Blocked(netip.MustParseAddr(s)) {
			t.Errorf("%s must be allowed", s)
		}
	}
}

func TestGuardControl(t *testing.T) {
	if err := GuardControl(false)("tcp", "10.0.0.5:80", nil); err == nil {
		t.Fatal("the dial guard must refuse 10.0.0.5")
	}
	if err := GuardControl(false)("tcp", "8.8.8.8:443", nil); err != nil {
		t.Fatalf("public address refused: %v", err)
	}
	if err := GuardControl(false)("tcp", "[::ffff:169.254.169.254]:80", nil); err == nil {
		t.Fatal("mapped metadata address must be refused")
	}
	if err := GuardControl(true)("tcp", "10.0.0.5:80", nil); err != nil {
		t.Fatal("allow-private must lift the guard")
	}
}

func TestSameOrigin(t *testing.T) {
	mustURL := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	cases := []struct {
		a, b string
		want bool
	}{
		{"https://example.com/a", "https://EXAMPLE.COM:443/b", true},
		{"http://example.com:80/a", "http://example.com/b", true},
		{"https://example.com/a", "http://example.com/b", false},       // scheme downgrade
		{"https://example.com/a", "https://example.com:8443/b", false}, // different port
		{"https://example.com/a", "https://other.com/b", false},        // different host
		{"https://[::1]:443/a", "https://[::1]/b", true},
		{"https://[::1]:443/a", "https://[::1]:8443/b", false},
	}
	for _, tc := range cases {
		if got := sameOrigin(mustURL(tc.a), mustURL(tc.b)); got != tc.want {
			t.Errorf("sameOrigin(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestEgressTransportEnforcesRedirectHops(t *testing.T) {
	policy := &EgressPolicy{Rules: []EgressRule{{Host: "example.com", Methods: []string{"GET"}}}}
	c := Client(Options{AllowPrivate: true, Egress: policy})
	rt := c.Transport
	bad, err := http.NewRequest("POST", "https://example.com/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RoundTrip(bad); err == nil || !strings.Contains(err.Error(), "egress policy denies") {
		t.Fatalf("POST was not denied locally: %v", err)
	}
}
