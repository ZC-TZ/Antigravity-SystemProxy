//go:build windows

package main

import (
	"net/netip"
	"strings"
)

type bypassRules struct {
	local    bool
	patterns []string
	networks []netip.Prefix
	scoped   map[string]*bypassRules
}

func localhostName(h string) bool {
	return h == "localhost" || strings.HasSuffix(h, ".localhost")
}

func loopbackHost(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if localhostName(h) {
		return true
	}
	ip, err := netip.ParseAddr(h)
	return err == nil && ip.Unmap().IsLoopback()
}

// Numeric wildcard prefixes apply to IP literals only. In particular, an
// exception for 10.* must not send 10.example.org directly to the network.
func numericPrefix(s string) (netip.Prefix, bool) {
	if strings.Contains(s, "/") {
		p, e := netip.ParsePrefix(s)
		return p.Masked(), e == nil
	}
	if !strings.HasSuffix(s, ".*") {
		return netip.Prefix{}, false
	}
	prefix, stars := s, 0
	for strings.HasSuffix(prefix, ".*") {
		prefix = strings.TrimSuffix(prefix, ".*")
		stars++
	}
	parts := strings.Count(prefix, ".") + 1
	if parts+stars > 4 || strings.Contains(prefix, ":") {
		return netip.Prefix{}, false
	}
	a, e := netip.ParseAddr(prefix + strings.Repeat(".0", 4-parts))
	if e != nil || !a.Is4() {
		return netip.Prefix{}, false
	}
	return netip.PrefixFrom(a, 8*parts), true
}

func (r *bypassRules) compile(raw string) {
	for item := range strings.SplitSeq(raw, ";") {
		pat := strings.ToLower(strings.TrimSpace(item))
		rule := r
		if scheme, rest, ok := strings.Cut(pat, "://"); ok {
			if scheme != "http" && scheme != "https" {
				continue
			}
			if r.scoped == nil {
				r.scoped = make(map[string]*bypassRules)
			}
			if r.scoped[scheme] == nil {
				r.scoped[scheme] = &bypassRules{}
			}
			rule = r.scoped[scheme]
			pat = rest
		}
		switch pat {
		case "":
		case "<local>":
			rule.local = true
		default:
			if prefix, ok := numericPrefix(pat); ok {
				rule.networks = append(rule.networks, prefix)
			} else if !strings.Contains(pat, "/") {
				rule.patterns = append(rule.patterns, strings.TrimSuffix(pat, "."))
			}
		}
	}
}

func (r *bypassRules) matches(host, scheme string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if localhostName(host) {
		return true
	}
	var addr netip.Addr
	if len(host) > 0 && ((host[0] >= '0' && host[0] <= '9') || strings.Contains(host, ":")) {
		addr, _ = netip.ParseAddr(host)
		if addr.Unmap().IsLoopback() {
			return true
		}
	}
	if r.matchHost(host, addr) {
		return true
	}
	scoped := r.scoped[scheme]
	return scoped != nil && scoped.matchHost(host, addr)
}

func (r *bypassRules) matchHost(host string, addr netip.Addr) bool {
	if r.local && host != "" && !strings.ContainsAny(host, ".:") {
		return true
	}
	if addr.IsValid() {
		addr = addr.WithZone("")
		for _, network := range r.networks {
			if network.Contains(addr) || addr.Is4In6() && network.Contains(addr.Unmap()) {
				return true
			}
		}
	}
	for _, pat := range r.patterns {
		if matchLower(pat, host) {
			return true
		}
	}
	return false
}
