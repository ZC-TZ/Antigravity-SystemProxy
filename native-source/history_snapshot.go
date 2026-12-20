//go:build windows

package main

import (
	"runtime"
	"runtime/metrics"
	"time"
)

type workerStatusSnapshot struct {
	ConnectEnds            map[string]int64      `json:"connect_ends,omitempty"`
	ConnectSignals         map[string]any        `json:"connect_signals,omitempty"`
	Follow                 map[string]any        `json:"connect_followup,omitempty"`
	UpstreamFaults         map[string]int64      `json:"upstream_io_faults"`
	LocalRecovery          localRecoverySnapshot `json:"local_proxy_recovery"`
	HTTPWait               httpWaitSnapshot      `json:"http_wait"`
	GraceWebSockets        int                   `json:"local_proxy_grace_websockets"`
	GraceOutcomes          map[string]int64      `json:"local_proxy_grace_outcomes"`
	TunnelWait             tunnelWaitSnapshot    `json:"tunnel_wait"`
	GatewayProxyEnvPresent bool                  `json:"gateway_proxy_env_present"`
	SettingsWatch          settingsWatchSnapshot `json:"settings_watch"`
	HTTPTransport          map[string]any        `json:"http_transport"`
	EntryProtocol          int                   `json:"entry_protocol"`
	RuntimeFingerprint     string                `json:"runtime_fingerprint"`
	DestinationAdmission   map[string]any        `json:"destination_admission"`
	PID                    int                   `json:"pid"`
	Revision               string                `json:"revision"`
	Draining               bool                  `json:"draining"`
	Diagnostics            map[string]any        `json:"diagnostics"`
	Goroutines             int                   `json:"goroutines"`
	HeapBytes              uint64                `json:"heap_bytes"`
	ActiveTunnels          int                   `json:"active_tunnels"`
	LocalPortGrace         int                   `json:"local_proxy_port_grace_seconds"`
	GraceTunnels           int                   `json:"local_proxy_grace_tunnels"`
	ActiveWebSockets       int                   `json:"active_websockets"`
	HTTPConnections        int                   `json:"http_connections"`
	HTTPDials              int64                 `json:"http_dials"`
	ActiveRequests         int                   `json:"active_requests"`
	QueuedRequests         int                   `json:"queued_requests"`
	MaxConnections         int                   `json:"max_connections"`
	MaxPendingConnections  int                   `json:"max_pending_connections"`
	QueueTimeouts          int64                 `json:"queue_timeouts"`
	QueueRejections        int64                 `json:"queue_rejections"`
	IdleTimeoutSeconds     float64               `json:"idle_timeout_seconds"`
	History                map[string]any        `json:"history,omitempty"`
}

// ReadMemStats stops the whole runtime. A control-plane gauge must not
// deliberately pause the data-plane goroutines on every status poll.
func currentHeapBytes() uint64 {
	samples := [1]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() == metrics.KindUint64 {
		return samples[0].Value.Uint64()
	}
	return 0
}

// TCP payload gaps include TLS negotiation and pooled idle tunnels.
type tunnelWaitSnapshot struct {
	WaitingForFirst int   `json:"without_upstream_data"`
	OldestFirstMS   int64 `json:"max_before_first_ms"`
	LongestSilentMS int64 `json:"max_since_last_ms"`
}

func (s *tunnelWaitSnapshot) observe(right *idleConn, now time.Time) {
	if last := right.lastTunnelRead.Load(); last != 0 {
		s.LongestSilentMS = max(s.LongestSilentMS, (now.Sub(right.observation.start) - time.Duration(last-1)).Milliseconds())
	} else {
		s.WaitingForFirst++
		s.OldestFirstMS = max(s.OldestFirstMS, now.Sub(right.observation.start).Milliseconds())
	}
}

func (c *core) statusSnapshot(pid int) workerStatusSnapshot {
	heap := currentHeapBytes()
	c.mu.Lock()
	active, httpConns, upgrades := len(c.tunnels), len(c.httpConns), len(c.upgrades)
	grace := 0
	graceWS := 0
	for _, ws := range c.upgrades {
		if ws.grace != nil {
			graceWS++
		}
	}
	var wait tunnelWaitSnapshot
	var recent activeSignals
	var signals *routeSignals
	if current := c.state.Load(); current != nil {
		signals = current.signals
	}
	now := time.Now()
	for tunnel := range c.tunnels {
		if right, ok := tunnel.right.(*idleConn); ok && right.trackTunnelRead {
			wait.observe(right, now)
			recent.observe(signals, right, now)
		}
		if tunnel.grace != nil {
			grace++
		}
	}
	c.mu.Unlock()
	s := workerStatusSnapshot{DestinationAdmission: c.destinationAdmissionSnapshot(), PID: pid, Revision: revision, Draining: c.draining(), Diagnostics: c.metrics.snapshot(), Goroutines: runtime.NumGoroutine(), HeapBytes: heap, ActiveTunnels: active, ActiveWebSockets: upgrades, HTTPConnections: httpConns, HTTPDials: c.dials.Load(), ActiveRequests: len(c.slots), QueuedRequests: len(c.pending), MaxConnections: cap(c.slots), MaxPendingConnections: cap(c.pending), QueueTimeouts: c.queueTimeouts.Load(), QueueRejections: c.queueRejected.Load(), IdleTimeoutSeconds: c.a.cfg.Idle}
	if c.history != nil {
		s.History = c.history.health()
	}
	s.RuntimeFingerprint = c.a.runtimeFingerprint()
	s.TunnelWait = wait
	s.HTTPWait = c.metrics.httpWait.snapshot()
	s.GatewayProxyEnvPresent = gatewayConfigured()
	s.SettingsWatch = c.watchStats.snapshot()
	if !c.a.cfg.DisableConnectDiagnostics {
		s.Follow = c.follow.status(time.Now())
		s.ConnectEnds = c.follow.ends.snapshot()
		if signals != nil {
			s.ConnectSignals = signals.snapshot(now, recent)
		}
	}
	s.UpstreamFaults = c.metrics.upstreamFaults.snapshot()
	s.LocalRecovery = c.metrics.local.snapshot(!c.a.cfg.DisableLocalRetry)
	s.LocalPortGrace = c.a.cfg.LocalPortGrace
	s.GraceTunnels = grace
	s.GraceWebSockets = graceWS
	d := &c.metrics
	s.GraceOutcomes = map[string]int64{"started": d.graceStarted.Load(), "ended_before_deadline": d.graceEnded.Load(), "expired": d.graceExpired.Load(), "route_restored": d.graceReturned.Load(), "cancelled": d.graceCancelled.Load()}
	s.HTTPTransport = map[string]any{"max_connections_per_host": c.transport.MaxConnsPerHost, "max_idle_connections": c.transport.MaxIdleConns, "max_idle_connections_per_host": c.transport.MaxIdleConnsPerHost, "write_buffer_bytes": c.transport.WriteBufferSize, "response_flush": "immediate", "connection_limit_scope": "Transport connection key; HTTP proxy keys may be shared across destinations; admission remains global"}
	s.EntryProtocol = 1
	s.HTTPTransport["fixed_length_copy_buffer_bytes"] = 64 * 1024
	return s
}
func (c *core) historyFaults() historyFaults {
	d := &c.metrics
	return historyFaults{
		ConnectSocketFaults: c.follow.ends[endSocketFault].Load(),
		FollowSetupFailures: c.follow.failed.Load(), FollowAdmissionFailures: c.follow.reject.Load(),
		Dial: d.dialFailures.Load(), HTTP: d.httpFailures.Load(), Auth: d.authFailures.Load(), AcquireEnded: d.httpAcquire.failed.count.Load(), QueueTimeout: c.queueTimeouts.Load(), QueueRejected: c.queueRejected.Load(), UpstreamRead: d.closes[closeUpstreamRead].Load(), UpstreamWrite: d.closes[closeUpstreamWrite].Load(), Idle: d.closes[closeIdle].Load(), WriteTimeout: d.closes[closeWriteTimeout].Load()}
}
