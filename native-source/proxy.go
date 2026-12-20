//go:build windows

package main

import (
	"context"
	"errors"
	"hash/maphash"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type tunnel struct {
	left, right       net.Conn
	host, scheme, key string
	grace             *time.Timer // guarded by core.mu
}

type routeContext struct{}

type destinationContext struct{}

type destination struct{ host, scheme string }

type connectionRoute struct {
	destination
	key string
}

type upgradeContext struct{}

type core struct {
	follow               followMetrics
	destinationAdmission destinationAdmission
	history              *historyJournal
	metrics              diagnostics
	watchStats           settingsWatchStats
	admission            sync.RWMutex
	drainUntil           atomic.Pointer[time.Time]
	a                    *app
	state                atomic.Pointer[routeTable]
	mu                   sync.Mutex
	tunnels              map[*tunnel]struct{}
	httpConns            map[*idleConn]*connectionRoute
	upgrades             map[*idleConn]*tunnel
	transport            *http.Transport
	proxy                *httputil.ReverseProxy
	slots                chan struct{}
	pending              chan struct{}
	queueWait            time.Duration
	queueTimeouts        atomic.Int64
	queueRejected        atomic.Int64
	dials                atomic.Int64
	stop                 chan struct{}
	closed               atomic.Bool
}

func newCore(a *app) (*core, error) {
	s, e := a.settings()
	if e != nil {
		return nil, e
	}
	max, pending, wait := a.cfg.MaxConnections, a.cfg.MaxPending, a.cfg.QueueWait
	if max == 0 {
		max = 128
	}
	if pending == 0 {
		pending = 64
	}
	if wait == 0 {
		wait = 2
	}
	c := &core{a: a, tunnels: map[*tunnel]struct{}{}, httpConns: map[*idleConn]*connectionRoute{}, upgrades: map[*idleConn]*tunnel{}, slots: make(chan struct{}, max), pending: make(chan struct{}, pending), queueWait: time.Duration(wait * float64(time.Second)), stop: make(chan struct{})}
	c.metrics.writeEnabled = a.cfg.SocketWriteMetrics
	c.follow.seed = maphash.MakeSeed()
	c.publishRoutes(a.compileRoutes(s))
	// Share the admission ceiling instead of hiding an earlier per-key queue.
	// A bounded 64 KiB writer coalesces chunk framing and upload payload writes;
	// keep immediate response flushing so small agent events never wait for EOF.
	c.transport = &http.Transport{Proxy: func(r *http.Request) (*url.URL, error) {
		s, ok := r.Context().Value(routeContext{}).(*routeTable)
		if !ok {
			s = c.state.Load()
		}
		u, e := s.choose(r.URL.Hostname(), r.URL.Scheme)
		// SOCKS tunnels are established in DialContext so every protocol uses
		// the same validation, cancellation and bounded handshake. HTTP framing
		// and connection reuse remain owned by Transport.
		if e == nil && u != nil && (u.Scheme == "socks5" || u.Scheme == "socks5h") {
			return nil, nil
		}
		return u, e
	}, MaxIdleConns: min(max, 128), MaxIdleConnsPerHost: min(max, 128), MaxConnsPerHost: max, WriteBufferSize: 64 * 1024, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 12 * time.Second, ExpectContinueTimeout: time.Second, ForceAttemptHTTP2: true, DisableCompression: true, ResponseHeaderTimeout: a.idle()}
	c.transport.OnProxyConnectResponse = func(_ context.Context, _ *url.URL, _ *http.Request, response *http.Response) error {
		if response.StatusCode == http.StatusProxyAuthRequired {
			c.metrics.authFailures.Add(1)
			return errProxyAuthentication
		}
		return nil
	}
	c.transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		ctx = context.WithValue(ctx, metricsContext{}, &c.metrics)
		var chosen *url.URL
		if dest, ok := ctx.Value(destinationContext{}).(destination); ok {
			if snapshot, ok := ctx.Value(routeContext{}).(*routeTable); ok {
				var e error
				chosen, e = snapshot.choose(dest.host, dest.scheme)
				if e != nil {
					return nil, e
				}
			}
		}
		var raw net.Conn
		var e error
		socks := chosen != nil && (chosen.Scheme == "socks5" || chosen.Scheme == "socks5h")
		if socks {
			raw, e = a.dialTunnel(ctx, address, chosen)
		} else {
			raw, e = a.upstreamTCP(ctx, network, address, chosen)
		}
		if e != nil {
			c.metrics.dialFailures.Add(1)
			return nil, e
		}
		activity := &atomic.Int64{}
		activity.Store(time.Now().UnixNano())
		tracked := &idleConn{observation: &connectionObservation{d: &c.metrics, start: time.Now()}, upstream: true, Conn: raw, activity: activity, timeout: a.idle()}
		tracked.onClose = func() { c.mu.Lock(); delete(c.httpConns, tracked); c.mu.Unlock() }
		c.mu.Lock()
		if c.closed.Load() {
			c.mu.Unlock()
			_ = raw.Close()
			return nil, errors.New("proxy is stopping")
		}
		if snapshot, ok := ctx.Value(routeContext{}).(*routeTable); ok && snapshot != c.state.Load() {
			unchanged := false
			if dest, ok := ctx.Value(destinationContext{}).(destination); ok {
				unchanged = sameCompiledRoute(snapshot, c.state.Load(), dest)
			}
			if !unchanged {
				c.mu.Unlock()
				_ = raw.Close()
				return nil, errors.New("system proxy changed during HTTP connection setup")
			}
		}
		var binding *connectionRoute
		if dest, ok := ctx.Value(destinationContext{}).(destination); ok {
			if snapshot, ok := ctx.Value(routeContext{}).(*routeTable); ok {
				if chosen, e := snapshot.choose(dest.host, dest.scheme); e == nil && (chosen == nil || socks || dest.scheme == "https") {
					binding = &connectionRoute{dest, routeKey(chosen)}
				}
			}
		}
		c.httpConns[tracked] = binding
		c.mu.Unlock()
		c.dials.Add(1)
		return &httpUploadConn{tracked}, nil
	}
	tc, e := a.tlsConfig("")
	if e != nil {
		return nil, e
	}
	c.transport.TLSClientConfig = tc
	c.proxy = &httputil.ReverseProxy{Transport: observedHTTPTransport{base: c.transport, metrics: &c.metrics.httpAcquire}, FlushInterval: -1, BufferPool: bufferPool{}, ModifyResponse: func(response *http.Response) error {
		if response.StatusCode != http.StatusProxyAuthRequired {
			return nil
		}
		req := response.Request
		snapshot, ok := req.Context().Value(routeContext{}).(*routeTable)
		if !ok {
			return nil
		}
		u, e := snapshot.choose(req.URL.Hostname(), req.URL.Scheme)
		if e == nil && u != nil && (u.Scheme == "http" || u.Scheme == "https") {
			c.metrics.authFailures.Add(1)
			return errProxyAuthentication
		}
		return nil
	}, Rewrite: func(p *httputil.ProxyRequest) {
		p.Out.Header.Del("Proxy-Authorization")
		p.Out.Header.Del("Proxy-Connection")
		// Incoming trailers are populated only when the streaming body reaches EOF.
		p.Out.Trailer = p.In.Trailer
		snapshot := c.state.Load()
		dest := destination{p.Out.URL.Hostname(), p.Out.URL.Scheme}
		ctx := context.WithValue(p.Out.Context(), routeContext{}, snapshot)
		ctx = context.WithValue(ctx, destinationContext{}, dest)
		if upgrade, ok := ctx.Value(upgradeContext{}).(*upgradeWriter); ok {
			if u, e := snapshot.choose(dest.host, dest.scheme); e == nil {
				upgrade.route = &connectionRoute{dest, routeKey(u)}
			}
		}

		started := time.Now()
		wait, _ := ctx.Value(httpWaitKey{}).(*httpWait)
		var written atomic.Int64
		trace := &httptrace.ClientTrace{GetConn: func(string) {
			written.Store(0)
			if wait != nil {
				wait.headers.Store(0)
			}
		}, WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				if wait != nil {
					wait.headers.CompareAndSwap(0, wait.mark())
				}
				written.Store(time.Now().UnixNano())
			}
		}, GotFirstResponseByte: func() {
			now := time.Now()
			c.metrics.firstByte.observe(now.Sub(started))
			if n := written.Load(); n > 0 {
				c.metrics.responseWait.observe(now.Sub(time.Unix(0, n)))
			}
		}}
		p.Out = p.Out.WithContext(httptrace.WithClientTrace(ctx, trace))
	}, ErrorHandler: func(w http.ResponseWriter, r *http.Request, e error) {
		c.metrics.httpFailures.Add(1)
		if errors.Is(e, errProxyAuthentication) {
			http.Error(w, "Upstream proxy authentication failed", http.StatusBadGateway)
			return
		}
		http.Error(w, "Upstream request failed", http.StatusBadGateway)
	}}
	go c.watch()
	return c, nil
}

func (c *core) updateSettings(s Settings) {
	if s == c.state.Load().Settings {
		return
	}
	next := c.a.compileRoutes(s)
	c.mu.Lock()
	old := c.state.Load()
	if c.closed.Load() || s == old.Settings {
		c.mu.Unlock()
		return
	}
	c.publishRoutes(next)
	var closing []net.Conn
	retire := func(t *tunnel) {
		u, e := next.choose(t.host, t.scheme)
		if e == nil && routeKey(u) == t.key {
			c.endGrace(t, &c.metrics.graceReturned)
			return
		}
		if e == nil && c.deferLocalSwitch(t, old, next) {
			return
		}
		c.endGrace(t, &c.metrics.graceCancelled)
		closing = append(closing, t.left, t.right)
	}
	for t := range c.tunnels {
		retire(t)
	}
	for _, t := range c.upgrades {
		retire(t)
	}
	if old.Enabled || s.Enabled {
		keepShared := sameSharedHTTPPool(old, next)
		for conn, binding := range c.httpConns {
			// Upgraded sockets have their own route and retirement timer.
			if conn.upgraded {
				continue
			}
			// Direct, SOCKS and tunneled HTTPS connections each have one origin.
			// Preserve them whenever that origin's effective route is unchanged.
			if binding != nil {
				if u, e := next.choose(binding.host, binding.scheme); e == nil && routeKey(u) == binding.key {
					continue
				}
			} else if keepShared {
				continue
			}
			// Proxied HTTP connections may serve multiple origins; retire them
			// conservatively rather than retaining an obsolete bypass decision.
			closing = append(closing, conn)
		}
	}
	c.mu.Unlock()
	for _, conn := range closing {
		noteClose(conn, closeRoute)
		_ = conn.Close()
	}
	// Affected sockets (including idle ones) were closed individually above.
	// Flushing the whole pool here would also retire unchanged direct/SOCKS routes.
	log.Printf("System proxy changed; closed %d affected sockets", len(closing))
}

var errCapacity = errors.New("proxy admission capacity exhausted")

func (c *core) acquire(ctx context.Context) error {
	c.admission.RLock()
	if c.draining() {
		c.admission.RUnlock()
		return errDraining
	}

	if e := ctx.Err(); e != nil {
		c.admission.RUnlock()
		return e
	}
	if c.closed.Load() {
		c.admission.RUnlock()
		return errors.New("proxy is stopping")
	}
	select {
	case c.slots <- struct{}{}:
		c.admission.RUnlock()
		if e := ctx.Err(); e != nil {
			<-c.slots
			return e
		}
		if c.closed.Load() {
			<-c.slots
			return errors.New("proxy is stopping")
		}
		return nil
	default:
	}
	c.admission.RUnlock()
	started := time.Now()
	select {
	case c.pending <- struct{}{}:
		defer func() { c.metrics.queue.observe(time.Since(started)) }()
		defer func() { <-c.pending }()
	default:
		c.queueRejected.Add(1)
		return errCapacity
	}
	timer := time.NewTimer(c.queueWait)
	defer timer.Stop()
	select {
	case c.slots <- struct{}{}:
		c.admission.RLock()
		draining := c.draining()
		c.admission.RUnlock()
		if draining {
			<-c.slots
			return errDraining
		}

		if e := ctx.Err(); e != nil {
			<-c.slots
			return e
		}
		if c.closed.Load() {
			<-c.slots
			return errors.New("proxy is stopping")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.stop:
		return errors.New("proxy is stopping")
	case <-timer.C:
		c.queueTimeouts.Add(1)
		return errCapacity
	}
}

func (c *core) close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	close(c.stop)
	var closing []net.Conn
	c.mu.Lock()
	if r := c.state.Load(); r != nil {
		r.httpDials.stop()
		r.httpsDials.stop()
	}
	for t := range c.tunnels {
		c.endGrace(t, &c.metrics.graceCancelled)
		closing = append(closing, t.left, t.right)
	}
	for conn := range c.httpConns {
		closing = append(closing, conn)
	}
	for front, t := range c.upgrades {
		c.endGrace(t, &c.metrics.graceCancelled)
		closing = append(closing, front)
	}
	c.mu.Unlock()
	for _, conn := range closing {
		noteClose(conn, closeShutdown)
		_ = conn.Close()
	}
	c.transport.CloseIdleConnections()
}

func (c *core) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Scheme {
	case "ws":
		r.URL.Scheme = "http"
	case "wss":
		r.URL.Scheme = "https"
	}
	if r.ProtoMajor == 1 && r.Method != http.MethodConnect {
		controller := http.NewResponseController(w)
		if e := controller.EnableFullDuplex(); e != nil {
			http.Error(w, "Full-duplex forwarding unavailable", http.StatusInternalServerError)
			return
		}
		if r.Body != nil && r.Body != http.NoBody {
			body := &forwardingBody{ReadCloser: r.Body, controller: controller}
			body.remaining.Store(r.ContentLength)
			if r.ContentLength == 0 {
				body.complete.Store(true)
			}
			r.Body = body
			defer body.Close()
		}
	}
	if c.selfTarget(r) {
		http.Error(w, "Proxy cannot forward to itself", http.StatusBadRequest)
		return
	}
	var fo *followObservation
	if r.Method == http.MethodConnect && !c.a.cfg.DisableConnectDiagnostics {
		fo = c.observeArrival(r.Host)
	}
	admissionKey := ""
	if c.a.cfg.MaxPerDestination > 0 {
		admissionKey = destinationAdmissionKey(r)
	}
	release, admissionErr := c.requestAdmission(r.Context(), admissionKey)
	if e := admissionErr; e != nil {
		if fo != nil {
			fo.rejected(admissionErr)
		}
		if errors.Is(e, errCapacity) || errors.Is(e, errDraining) {
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, "Proxy temporarily busy or stopping", http.StatusServiceUnavailable)
		return
	}
	defer release()
	if r.Method == http.MethodConnect {
		c.connect(w, r, fo)
		return
	}
	if r.URL.Host == "" || (r.URL.Scheme != "http" && r.URL.Scheme != "https") {
		http.Error(w, "Absolute HTTP URL required", 400)
		return
	}
	if _, e := c.state.Load().choose(r.URL.Hostname(), r.URL.Scheme); e != nil {
		http.Error(w, "Invalid system proxy configuration", 502)
		return
	}
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		tracked := &upgradeWriter{ResponseWriter: w, core: c}
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { tracked.backend.Store(findIdleConn(info.Conn)) }}
		r = r.WithContext(httptrace.WithClientTrace(context.WithValue(r.Context(), upgradeContext{}, tracked), trace))
		w = tracked
	}
	wait := c.metrics.httpWait.register()
	wait.request = r.Context()
	defer c.metrics.httpWait.remove(wait)
	c.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), httpWaitKey{}, wait)))
}

func (c *core) selfTarget(r *http.Request) bool {
	var host, port string
	if r.Method == http.MethodConnect {
		var e error
		host, port, e = net.SplitHostPort(r.Host)
		if e != nil {
			return false
		}
	} else {
		host, port = r.URL.Hostname(), r.URL.Port()
		if port == "" {
			port = "80"
			if r.URL.Scheme == "https" {
				port = "443"
			}
		}
	}
	n, _ := strconv.Atoi(port)
	return (n == c.a.cfg.Port || n == c.a.dataPort || n == c.a.controlPort) && loopbackHost(host)
}

func (c *core) connect(w http.ResponseWriter, r *http.Request, fo *followObservation) {
	if fo != nil {
		fo.admitted(time.Now())
	}
	host, port, e := net.SplitHostPort(r.Host)
	if e != nil || host == "" {
		http.Error(w, "Invalid CONNECT authority", 400)
		return
	}
	n, e := strconv.Atoi(port)
	if e != nil || n < 1 || n > 65535 {
		http.Error(w, "Invalid port", 400)
		return
	}
	snapshot := c.state.Load()
	chosen, e := snapshot.choose(host, "https")
	if fo != nil && e != nil && !fo.since.IsZero() {
		fo.m.invalid.Add(1)
	}
	if e != nil {
		http.Error(w, "Invalid system proxy configuration", 502)
		return
	}
	ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), metricsContext{}, &c.metrics), 20*time.Second)
	defer cancel()
	route := routeKey(chosen)
	if fo != nil {
		fo.bind(route)
		if snapshot.signals != nil {
			fo.signals = &snapshot.signals.direct
			if chosen != nil {
				fo.signals = &snapshot.signals.proxy
			}
		}
	}
	ready := false
	if fo != nil {
		defer func() {
			if !ready {
				fo.finish(false)
			}
		}()
	}
	remote, e := c.a.dialTunnel(context.WithValue(ctx, routeContext{}, snapshot), r.Host, chosen)
	if e != nil {
		c.metrics.dialFailures.Add(1)
		if fo != nil && !errors.Is(ctx.Err(), context.Canceled) && !c.closed.Load() && !errors.Is(e, context.Canceled) {
			if errors.Is(e, errProxyAuthentication) {
				fo.signals.add(signalAuthFailure, time.Now())
			} else {
				fo.signals.add(signalDialFailure, time.Now())
			}
		}
		if errors.Is(e, errProxyAuthentication) {
			http.Error(w, "Upstream proxy authentication failed", 502)
			return
		}
		http.Error(w, "Upstream connection failed", 502)
		return
	}
	defer remote.Close()
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "CONNECT unavailable", 500)
		return
	}
	client, rw, e := hijacker.Hijack()
	if e != nil {
		return
	}
	defer client.Close()
	activity := &atomic.Int64{}
	activity.Store(time.Now().UnixNano())
	observation := &connectionObservation{d: &c.metrics, start: time.Now(), follow: fo}
	left := &idleConn{observation: observation, Conn: client, activity: activity, timeout: c.a.idle()}
	right := &idleConn{observation: observation, upstream: true, trackTunnelRead: true, Conn: remote, activity: activity, timeout: c.a.idle()}
	t := &tunnel{left: left, right: right, host: host, scheme: "https", key: route}
	c.mu.Lock()
	current, e := c.state.Load().choose(host, "https")
	if c.closed.Load() || e != nil || routeKey(current) != t.key {
		c.mu.Unlock()
		return
	}
	c.tunnels[t] = struct{}{}
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.endGrace(t, &c.metrics.graceEnded); delete(c.tunnels, t); c.mu.Unlock() }()
	if _, e = rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); e != nil {
		return
	}
	if e = rw.Flush(); e != nil {
		return
	}
	ready = true
	if fo != nil {
		fo.established(time.Now())
	}
	bridge(&bufferedConn{Conn: left, reader: rw.Reader}, right)
	if fo != nil {
		fo.finish(true)
	}
}
