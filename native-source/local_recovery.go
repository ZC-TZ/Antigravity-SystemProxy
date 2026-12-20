//go:build windows

package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/url"
	"sync/atomic"
	"time"
)

// A refused loopback connection can take seconds on Windows. Split a single
// short budget across fresh sockets, never across HTTP or SOCKS handshakes.
const (
	localDialLimit    = 1500 * time.Millisecond
	localAttemptLimit = 400 * time.Millisecond
)

type localRecoveryStats struct {
	retries, active, recovered, failed, aborted atomic.Int64
	refused, timedOut, network, reset, other    atomic.Int64
	recoveryTime                                durationStats
}

type localRecoverySnapshot struct {
	Enabled       bool             `json:"enabled"`
	LimitMS       int64            `json:"tcp_budget_ms"`
	RetryAttempts int64            `json:"retry_attempts"`
	Pending       int64            `json:"pending_recovery"`
	Recovered     int64            `json:"recovered_tcp"`
	Failed        int64            `json:"failed_tcp"`
	Aborted       int64            `json:"cancelled_tcp"`
	Failures      map[string]int64 `json:"attempt_errors"`
	Elapsed       map[string]any   `json:"recovery_elapsed"`
}

func (m *localRecoveryStats) snapshot(enabled bool) localRecoverySnapshot {
	s := localRecoverySnapshot{Enabled: enabled, RetryAttempts: m.retries.Load(), Pending: m.active.Load(),
		Recovered: m.recovered.Load(), Failed: m.failed.Load(), Aborted: m.aborted.Load(),
		Failures: map[string]int64{"refused": m.refused.Load(), "timeout": m.timedOut.Load(),
			"network_unreachable": m.network.Load(), "reset_or_aborted": m.reset.Load(), "other": m.other.Load()},
		Elapsed: m.recoveryTime.snapshot()}
	if enabled {
		s.LimitMS = localDialLimit.Milliseconds()
	}
	return s
}

func (m *localRecoveryStats) transient(err error) bool {
	var ne net.Error
	switch socketErrorCode(err) {
	case 10061:
		m.refused.Add(1)
	case 10050, 10051, 10064, 10065:
		m.network.Add(1)
	case 10052, 10053, 10054:
		m.reset.Add(1)
	case 10060:
		m.timedOut.Add(1)
	default:
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
			m.timedOut.Add(1)
		} else {
			m.other.Add(1)
			return false
		}
	}
	return true
}

func (a *app) upstreamTCP(ctx context.Context, network, address string, u *url.URL) (net.Conn, error) {
	d, _ := ctx.Value(metricsContext{}).(*diagnostics)
	table, _ := ctx.Value(routeContext{}).(*routeTable)
	// Never retry an origin (including a local one), DNS name or credentialed
	// endpoint. A different program could have taken over a restarting port.
	if a.cfg.DisableLocalRetry || u == nil || address != u.Host || u.User != nil ||
		d == nil || table == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		return timedTCP(ctx, network, address)
	}
	life := table.httpDials
	if u == table.https {
		life = table.httpsDials
	}
	if life.Context == nil || (u != table.http && u != table.https) {
		return timedTCP(ctx, network, address)
	}
	return d.local.dial(ctx, life.Context, network, address, timedTCP)
}

type tcpAttempt func(context.Context, string, string) (net.Conn, error)

// Count observable symptoms, never infer a Wi-Fi outage from a TCP reset.
type upstreamFaultStats struct {
	reset, network, timeout, other atomic.Int64
}

func (s *upstreamFaultStats) observe(err error) {
	var ne net.Error
	switch socketErrorCode(err) {
	case 10050, 10051, 10064, 10065:
		s.network.Add(1)
	case 10052, 10053, 10054:
		s.reset.Add(1)
	case 10060:
		s.timeout.Add(1)
	default:
		if errors.As(err, &ne) && ne.Timeout() {
			s.timeout.Add(1)
		} else {
			s.other.Add(1)
		}
	}
}

func (s *upstreamFaultStats) snapshot() map[string]int64 {
	return map[string]int64{"reset_or_aborted": s.reset.Load(), "network_unreachable": s.network.Load(), "timeout": s.timeout.Load(), "other": s.other.Load()}
}

func (m *localRecoveryStats) dial(parent, route context.Context, network, address string, dial tcpAttempt) (net.Conn, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, localDialLimit)
	defer cancel()
	stop := context.AfterFunc(route, cancel)
	defer stop()
	// Transport may detach a dial from the originating HTTP request so a
	// future request can reuse its result. Do not extend local retries for
	// an abandoned request. This handler is removed before pooling a socket.
	var request context.Context
	if w, ok := parent.Value(httpWaitKey{}).(*httpWait); ok && w.request != nil {
		request = w.request
		unregister := context.AfterFunc(request, cancel)
		defer unregister()
	}
	cancelled := func() bool {
		return parent.Err() != nil || route.Err() != nil || request != nil && request.Err() != nil
	}
	abort := func() (net.Conn, error) {
		m.aborted.Add(1)
		if err := parent.Err(); err != nil {
			return nil, err
		}
		return nil, context.Canceled
	}
	offset := [...]time.Duration{0, 150 * time.Millisecond, 650 * time.Millisecond}
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			// Stagger reconnects after a shared local proxy restart.
			// Winsock may fail immediately or wait for retransmission. Schedule
			// from the initial start so both cases cover the same restart window.
			delay := max(25*time.Millisecond, offset[attempt]-time.Since(start)) + time.Duration(rand.IntN(40))*time.Millisecond
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
		if cancelled() {
			return abort()
		}
		if ctx.Err() != nil {
			m.failed.Add(1)
			return nil, ctx.Err()
		}
		if attempt > 0 {
			m.retries.Add(1)
		}
		one, end := context.WithTimeout(ctx, localAttemptLimit)
		conn, err := dial(one, network, address)
		end()
		if cancelled() {
			if conn != nil {
				_ = conn.Close()
			}
			return abort()
		}
		if err == nil {
			if attempt > 0 {
				m.recovered.Add(1)
			}
			return conn, nil
		}
		if !m.transient(err) || attempt+1 == len(offset) || ctx.Err() != nil {
			m.failed.Add(1)
			return nil, err
		}
		if attempt == 0 {
			m.active.Add(1)
			defer func() { m.active.Add(-1); m.recoveryTime.observe(time.Since(start)) }()
		}
	}
}
