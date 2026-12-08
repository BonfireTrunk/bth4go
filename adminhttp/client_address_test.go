package adminhttp

import (
	"net/netip"
	"strings"
	"testing"
)

func mustAddr(t *testing.T, text string) netip.Addr {
	t.Helper()
	addr, ok := parseLiteralAddr(text)
	if !ok {
		t.Fatalf("parseLiteralAddr(%q) failed", text)
	}
	return addr
}

func TestClientAddressResolution(t *testing.T) {
	t.Parallel()

	proxies, err := parseTrustedProxies([]string{"10.0.0.5", "10.1.0.0/16", "::1"})
	if err != nil {
		t.Fatalf("parseTrustedProxies: %v", err)
	}
	resolve := func(peer string, xff ...string) string {
		return proxies.resolve(mustAddr(t, peer), xff).String()
	}

	t.Run("untrusted peer is the client regardless of X-Forwarded-For", func(t *testing.T) {
		if got := resolve("203.0.113.7"); got != "203.0.113.7" {
			t.Fatalf("got %q, want 203.0.113.7", got)
		}
		if got := resolve("203.0.113.7", "198.51.100.1"); got != "203.0.113.7" {
			t.Fatalf("got %q, want 203.0.113.7", got)
		}
		if got := resolve("10.0.0.6", "198.51.100.1"); got != "10.0.0.6" {
			t.Fatalf("got %q, want 10.0.0.6", got)
		}
	})

	t.Run("behind trusted proxy picks rightmost non-proxy address", func(t *testing.T) {
		cases := []struct {
			peer string
			xff  []string
			want string
		}{
			{"10.0.0.5", []string{"203.0.113.7"}, "203.0.113.7"},
			{"10.0.0.5", []string{"198.51.100.1, 203.0.113.7"}, "203.0.113.7"},
			{"10.0.0.5", []string{"203.0.113.7, 10.1.2.3"}, "203.0.113.7"},
			{"10.0.0.5", []string{"198.51.100.1", "203.0.113.7, 10.1.255.255"}, "203.0.113.7"},
			{"::1", []string{"2001:db8::7"}, "2001:db8::7"},
		}
		for _, tc := range cases {
			if got := resolve(tc.peer, tc.xff...); got != tc.want {
				t.Fatalf("resolve(%q, %v) = %q, want %q", tc.peer, tc.xff, got, tc.want)
			}
		}
	})

	t.Run("client-injected addresses to the left are ignored", func(t *testing.T) {
		if got := resolve("10.0.0.5", "10.0.0.5, 203.0.113.7"); got != "203.0.113.7" {
			t.Fatalf("got %q, want 203.0.113.7", got)
		}
		if got := resolve("10.0.0.5", "127.0.0.1, 203.0.113.7"); got != "203.0.113.7" {
			t.Fatalf("got %q, want 203.0.113.7", got)
		}
	})

	t.Run("forwarded address may carry port or brackets", func(t *testing.T) {
		if got := resolve("10.0.0.5", "203.0.113.7:4711"); got != "203.0.113.7" {
			t.Fatalf("got %q, want 203.0.113.7", got)
		}
		if got := resolve("10.0.0.5", "[2001:db8::7]:4711"); got != "2001:db8::7" {
			t.Fatalf("got %q, want 2001:db8::7", got)
		}
		if got := resolve("10.0.0.5", "[2001:db8::7]"); got != "2001:db8::7" {
			t.Fatalf("got %q, want 2001:db8::7", got)
		}
	})

	t.Run("non-address entry stops walk at reporting proxy", func(t *testing.T) {
		cases := []struct {
			xff  string
			want string
		}{
			{"unknown", "10.0.0.5"},
			{"203.0.113.7, unknown, 10.1.2.3", "10.1.2.3"},
			{"", "10.0.0.5"},
			{"203.0.113.7,", "10.0.0.5"},
		}
		for _, tc := range cases {
			if got := resolve("10.0.0.5", tc.xff); got != tc.want {
				t.Fatalf("resolve(10.0.0.5, %q) = %q, want %q", tc.xff, got, tc.want)
			}
		}
	})

	t.Run("all forwarded entries are proxies returns leftmost proxy", func(t *testing.T) {
		if got := resolve("10.0.0.5", "10.1.0.1, 10.1.0.2"); got != "10.1.0.1" {
			t.Fatalf("got %q, want 10.1.0.1", got)
		}
	})
}

func TestClientAddressRanges(t *testing.T) {
	t.Parallel()

	proxies, err := parseTrustedProxies([]string{"192.168.4.0/22", "2001:db8:aa00::/40", "0.0.0.0/0"})
	if err != nil {
		t.Fatalf("parseTrustedProxies: %v", err)
	}
	narrow, err := parseTrustedProxies([]string{"192.168.4.0/22", "2001:db8:aa00::/40"})
	if err != nil {
		t.Fatalf("parseTrustedProxies narrow: %v", err)
	}
	empty, err := parseTrustedProxies(nil)
	if err != nil {
		t.Fatalf("parseTrustedProxies empty: %v", err)
	}

	if !narrow.trusts(mustAddr(t, "192.168.7.255")) {
		t.Fatal("expected 192.168.7.255 in /22")
	}
	if narrow.trusts(mustAddr(t, "192.168.8.0")) {
		t.Fatal("expected 192.168.8.0 outside /22")
	}
	if narrow.trusts(mustAddr(t, "192.168.3.255")) {
		t.Fatal("expected 192.168.3.255 outside /22")
	}
	if !narrow.trusts(mustAddr(t, "2001:db8:aaff::1")) {
		t.Fatal("expected 2001:db8:aaff::1 in /40")
	}
	if narrow.trusts(mustAddr(t, "2001:db8:ab00::1")) {
		t.Fatal("expected 2001:db8:ab00::1 outside /40")
	}
	if !proxies.trusts(mustAddr(t, "8.8.8.8")) {
		t.Fatal("0.0.0.0/0 must trust all IPv4")
	}
	if proxies.trusts(mustAddr(t, "2001:db8:ffff::1")) {
		t.Fatal("0.0.0.0/0 must not trust IPv6")
	}
	if empty.trusts(mustAddr(t, "127.0.0.1")) {
		t.Fatal("empty trusted list must trust nothing")
	}
}

func TestParseLiteralAddrStrict(t *testing.T) {
	t.Parallel()

	bad := []string{
		"",
		"localhost",
		"example.com",
		"10.0.0",
		"10.0.0.256",
		"10.0.0.1.2",
		"1.2.3.-4",
		"0x7f.0.0.1",
		"abc:def",
		"fe80::1%eth0",
		"::1 ",
		"2001:db8::g",
		strings.Repeat("1", 46),
	}
	for _, s := range bad {
		if addr, ok := parseLiteralAddr(s); ok {
			t.Fatalf("parseLiteralAddr(%q) succeeded with %v, want false", s, addr)
		}
	}
	if got := mustAddr(t, "::ffff:10.1.2.3").String(); got != "10.1.2.3" {
		t.Fatalf("unmapped ::ffff:10.1.2.3 = %q, want 10.1.2.3", got)
	}
}

func TestThrottleKeyIPv4AndIPv6(t *testing.T) {
	t.Parallel()

	if got := throttleKey(mustAddr(t, "203.0.113.7")); got != "203.0.113.7" {
		t.Fatalf("IPv4 throttle key = %q, want 203.0.113.7", got)
	}
	k1 := throttleKey(mustAddr(t, "2001:db8:1:2::1"))
	k2 := throttleKey(mustAddr(t, "2001:db8:1:2:ffff:ffff:ffff:ffff"))
	k3 := throttleKey(mustAddr(t, "2001:db8:1:3::1"))
	if k1 != "20010db800010002/64" || k1 != k2 {
		t.Fatalf("IPv6 /64 keys: k1=%q k2=%q", k1, k2)
	}
	if k3 == k1 {
		t.Fatalf("different IPv6 /64 prefixes collided: %q", k3)
	}
}
