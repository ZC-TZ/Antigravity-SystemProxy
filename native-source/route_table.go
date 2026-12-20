//go:build windows

package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"sync/atomic"
	"time"
)

// Published as one immutable snapshot. Never retain a per-destination cache:
// CONNECT targets can be unbounded, whereas a snapshot has just two URLs.
type routeTable struct {
	signals *routeSignals
	// Only pending local TCP dials observe this cancellation. Established
	// tunnels use the per-destination policy in updateSettings.
	httpDials, httpsDials dialLifetime
	Settings
	bypassRules
	http, https       *url.URL
	httpErr, httpsErr error
}

type dialLifetime struct {
	context.Context
	cancel context.CancelFunc
}

func (d dialLifetime) stop() {
	if d.cancel != nil {
		d.cancel()
	}
}

func (d dialLifetime) renew(keep bool) dialLifetime {
	if keep && d.Context != nil {
		return d
	}
	d.stop()
	ctx, cancel := context.WithCancel(context.Background())
	return dialLifetime{ctx, cancel}
}

func (c *core) publishRoutes(next *routeTable) {
	if !c.a.cfg.DisableConnectDiagnostics {
		next.signals = &routeSignals{}
	}
	old := c.state.Load()
	if old == nil {
		old = &routeTable{}
	}
	unchanged := old.Enabled && next.Enabled && old.Bypass == next.Bypass
	next.httpDials = old.httpDials.renew(unchanged && old.httpErr == nil && next.httpErr == nil && routeKey(old.http) == routeKey(next.http))
	next.httpsDials = old.httpsDials.renew(unchanged && old.httpsErr == nil && next.httpsErr == nil && routeKey(old.https) == routeKey(next.https))
	c.state.Store(next)
}

func sameSharedHTTPPool(old, next *routeTable) bool {
	return old.Enabled && next.Enabled && old.Bypass == next.Bypass &&
		old.httpErr == nil && next.httpErr == nil && old.http != nil &&
		(old.http.Scheme == "http" || old.http.Scheme == "https") &&
		routeKey(old.http) == routeKey(next.http)
}

func (a *app) compileRoutes(s Settings) *routeTable {
	table := &routeTable{Settings: s}
	if !s.Enabled {
		return table
	}
	table.http, table.httpErr = parseUpstream(s.Server, "http", a.cfg.Port, a.dataPort, a.controlPort)
	table.https, table.httpsErr = parseUpstream(s.Server, "https", a.cfg.Port, a.dataPort, a.controlPort)
	table.compile(s.Bypass)
	return table
}

func (r *routeTable) validate() error {
	if r.httpErr != nil {
		return r.httpErr
	}
	return r.httpsErr
}

// Callers must treat returned URLs as read-only, including their credentials.
func (r *routeTable) choose(host, scheme string) (*url.URL, error) {
	if !r.Enabled {
		return nil, nil
	}
	if r.matches(host, scheme) {
		return nil, nil
	}
	switch scheme {
	case "http":
		return r.http, r.httpErr
	case "https":
		return r.https, r.httpsErr
	default:
		return nil, errors.New("unsupported destination protocol")
	}
}

// Only anonymous HTTP proxies on the same numeric loopback address qualify.
// A new CONNECT or WebSocket uses the new route. A surviving HTTP/2 tunnel may
// carry additional streams, so this is opt-in and strictly time bounded.
func (c *core) deferLocalSwitch(t *tunnel, old, next *routeTable) bool {
	seconds := c.a.cfg.LocalPortGrace
	if seconds <= 0 || old.Bypass != next.Bypass || old.validate() != nil || next.validate() != nil {
		return false
	}
	a, e1 := old.choose(t.host, t.scheme)
	b, e2 := next.choose(t.host, t.scheme)
	if e1 != nil || e2 != nil {
		return false
	}
	if a == nil || b == nil || a.User != nil || b.User != nil || a.Scheme != "http" || b.Scheme != "http" ||
		a.Hostname() != b.Hostname() || !net.ParseIP(a.Hostname()).IsLoopback() {
		return false
	}
	// Another port change cannot extend an existing deadline.
	if t.grace != nil {
		return true
	}
	if t.key != routeKey(a) || a.Port() == b.Port() {
		return false
	}
	var timer *time.Timer
	timer = time.AfterFunc(time.Duration(seconds)*time.Second, func() {
		c.mu.Lock()
		if t.grace != timer || c.closed.Load() {
			c.mu.Unlock()
			return
		}
		t.grace = nil
		c.metrics.graceExpired.Add(1)
		c.mu.Unlock()
		noteClose(t.left, closeRoute)
		_ = t.left.Close()
		_ = t.right.Close()
	})
	t.grace = timer
	c.metrics.graceStarted.Add(1)
	return true
}

func (c *core) endGrace(t *tunnel, outcome *atomic.Int64) {
	if t.grace != nil {
		outcome.Add(1)
		t.grace.Stop()
		t.grace = nil
	}
}
