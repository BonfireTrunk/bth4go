package adminhttp

import (
	"encoding/hex"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

const longestIPLiteral = 45

// clientAddress resolves the client IP for login throttling by walking X-Forwarded-For
// right-to-left across configured trusted proxy CIDRs so client-supplied headers are never trusted.
type clientAddress struct {
	trusted []netip.Prefix
}

func parseTrustedProxies(proxies []string) (*clientAddress, error) {
	prefixes := make([]netip.Prefix, 0, len(proxies))
	for i, raw := range proxies {
		p, ok := parseTrustedRange(strings.TrimSpace(raw))
		if !ok {
			return nil, btherr.Configurationf(
				"trusted proxy %d is not an IP address or a range such as 10.0.0.0/8", i+1)
		}
		prefixes = append(prefixes, p)
	}
	return &clientAddress{trusted: prefixes}, nil
}

func parseTrustedRange(text string) (netip.Prefix, bool) {
	if text == "" {
		return netip.Prefix{}, false
	}
	addrStr, lengthStr, hasSlash := strings.Cut(text, "/")
	if !hasSlash {
		addr, ok := parseLiteralAddr(text)
		if !ok {
			return netip.Prefix{}, false
		}
		return netip.PrefixFrom(addr, addr.BitLen()), true
	}
	addr, ok := parseLiteralAddr(addrStr)
	if !ok {
		return netip.Prefix{}, false
	}
	if len(lengthStr) == 0 || len(lengthStr) > 3 {
		return netip.Prefix{}, false
	}
	for i := range len(lengthStr) {
		if lengthStr[i] < '0' || lengthStr[i] > '9' {
			return netip.Prefix{}, false
		}
	}
	bits, err := strconv.Atoi(lengthStr)
	if err != nil || bits > addr.BitLen() {
		return netip.Prefix{}, false
	}
	return netip.PrefixFrom(addr, bits).Masked(), true
}

func (c *clientAddress) trusts(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	for _, p := range c.trusted {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// resolve returns peer when it is not a trusted proxy; otherwise the rightmost forwarded address
// that is not itself a trusted proxy. A non-IP entry ends the walk at the proxy that reported it.
func (c *clientAddress) resolve(peer netip.Addr, forwardedFor []string) netip.Addr {
	if !peer.IsValid() {
		return peer
	}
	peer = peer.Unmap()
	if len(forwardedFor) == 0 || !c.trusts(peer) {
		return peer
	}
	client := peer
	for _, line := range slices.Backward(forwardedFor) {
		entries := strings.Split(line, ",")
		for _, entry := range slices.Backward(entries) {
			addr, ok := parseLiteralAddr(stripPort(strings.TrimSpace(entry)))
			if !ok {
				return client
			}
			client = addr
			if !c.trusts(addr) {
				return client
			}
		}
	}
	return client
}

// throttleKey returns the key used by the login throttle: the full IPv4 address or the /64 prefix
// for IPv6 addresses, since one IPv6 client typically controls an entire /64 subnet.
func throttleKey(addr netip.Addr) string {
	if !addr.IsValid() {
		return "unknown"
	}
	addr = addr.Unmap()
	if addr.Is6() {
		raw := addr.As16()
		return hex.EncodeToString(raw[:8]) + "/64"
	}
	return addr.String()
}

func stripPort(entry string) string {
	if strings.HasPrefix(entry, "[") {
		closeIdx := strings.IndexByte(entry, ']')
		if closeIdx < 0 {
			return entry
		}
		rest := entry[closeIdx+1:]
		if rest == "" {
			return entry[1:closeIdx]
		}
		if strings.HasPrefix(rest, ":") && validPortDigits(rest[1:]) {
			return entry[1:closeIdx]
		}
		return entry
	}
	colon := strings.IndexByte(entry, ':')
	if colon > 0 && colon == strings.LastIndexByte(entry, ':') && validPortDigits(entry[colon+1:]) {
		return entry[:colon]
	}
	return entry
}

func validPortDigits(s string) bool {
	if len(s) == 0 || len(s) > 5 {
		return false
	}
	var n int
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
		n = n*10 + int(c-'0')
	}
	return n >= 1 && n <= 65535
}

// parseLiteralAddr parses an IPv4 or IPv6 literal strictly without DNS lookup or zone suffixes.
// IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) are normalized to IPv4 via Unmap.
func parseLiteralAddr(text string) (netip.Addr, bool) {
	if len(text) == 0 || len(text) > longestIPLiteral {
		return netip.Addr{}, false
	}
	addr, err := netip.ParseAddr(text)
	if err != nil || addr.Zone() != "" {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}
