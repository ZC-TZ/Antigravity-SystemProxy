//go:build windows

package main

import (
	"sync"
	"sync/atomic"
	"time"
)

// Each route-table generation has separate direct and proxied observations.
// Never issue probes or use these counters for routing or process restarts.
const signalWindow = 60 * time.Second
const (
	signalReady = iota
	signalData
	signalDialFailure
	signalAuthFailure
	signalSocketFault
	signalEOF
	signalCount
)

var signalNames = [signalCount]string{"tunnel_ready", "first_data", "setup_failed", "auth_failed", "socket_fault", "upstream_eof"}

type signalBucket struct {
	second int64
	counts [signalCount]int64
}
type recentSignals struct {
	mu    sync.Mutex
	start time.Time
	bins  [signalWindow / time.Second]signalBucket
}

func (s *recentSignals) add(event int, now time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.start.IsZero() {
		s.start = now
	}
	second := max(int64(0), int64(now.Sub(s.start)/time.Second))
	b := &s.bins[second%int64(len(s.bins))]
	if b.second > second {
		return
	}
	if b.second != second {
		*b = signalBucket{second: second}
	}
	b.counts[event]++
}

func (s *recentSignals) snapshot(now time.Time, active int) map[string]any {
	var totals [signalCount]int64
	s.mu.Lock()
	current := int64(now.Sub(s.start) / time.Second)
	for i := range s.bins {
		b := &s.bins[i]
		if current-b.second >= int64(len(s.bins)) {
			continue
		}
		for j, v := range b.counts {
			totals[j] += v
		}
	}
	s.mu.Unlock()
	out := make(map[string]any, signalCount+1)
	for i, v := range totals {
		out[signalNames[i]] = v
	}
	out["active_with_recent_data"] = active
	positive := totals[signalReady]+totals[signalData] > 0 || active > 0
	negative := totals[signalSocketFault]+totals[signalDialFailure]+totals[signalAuthFailure] > 0
	switch {
	case positive && negative:
		out["state"] = "mixed"
	case negative:
		out["state"] = "errors_observed"
	case totals[signalData] > 0 || active > 0:
		out["state"] = "data_observed"
	case positive:
		out["state"] = "established_only"
	case totals[signalEOF] > 0:
		out["state"] = "eof_only"
	default:
		out["state"] = "no_recent_sample"
	}
	return out
}

type routeSignals struct{ direct, proxy recentSignals }

type activeSignals struct{ direct, proxy int }

func (a *activeSignals) observe(s *routeSignals, right *idleConn, now time.Time) {
	if s == nil || right.observation.follow == nil {
		return
	}
	last := right.lastTunnelRead.Load()
	if last == 0 || now.Sub(right.observation.start)-time.Duration(last-1) >= signalWindow {
		return
	}
	switch right.observation.follow.signals {
	case &s.direct:
		a.direct++
	case &s.proxy:
		a.proxy++
	}
}

func (s *routeSignals) snapshot(now time.Time, active activeSignals) map[string]any {
	return map[string]any{"window_seconds": int(signalWindow / time.Second), "direct": s.direct.snapshot(now, active.direct), "proxy": s.proxy.snapshot(now, active.proxy),
		"scope": "Current settings generation, CONNECT only. Passive events, not an application health check."}
}

const (
	endOther = iota
	endClientEOF
	endUpstreamEOF
	endBothEOF
	endClientError
	endUpstreamError
	endSocketFault
	endIdle
	endWriteTimeout
	endRoute
	endShutdown
	endCount
)

var endNames = [endCount]string{"other", "client_eof", "upstream_eof", "both_eof", "client_error", "upstream_error", "socket_fault", "idle_timeout", "write_timeout", "route_change", "shutdown"}

type tunnelEnds [endCount]atomic.Int64

func (e *tunnelEnds) snapshot() map[string]int64 {
	out := make(map[string]int64, endCount)
	for i, k := range endNames {
		out[k] = e[i].Load()
	}
	return out
}

// Finalize once after both pumps exit. A half-close can precede a later
// network error, deadline, route retirement or shutdown.
func (o *followObservation) note(r uint32) {
	switch r {
	case closeRoute, closeShutdown:
		o.retired.CompareAndSwap(0, r)
	case closeClientEOF:
		o.eof.Or(1)
	case closeUpstreamEOF:
		if o.eof.Or(2)&2 == 0 && o.retired.Load() == 0 {
			o.signals.add(signalEOF, time.Now())
		}
	case closeLocal:
	default:
		o.failure.CompareAndSwap(0, r)
	}
}
func (o *followObservation) ended() {
	kind := endOther
	switch o.retired.Load() {
	case closeRoute:
		kind = endRoute
	case closeShutdown:
		kind = endShutdown
	default:
		switch o.failure.Load() {
		case closeClientRead, closeClientWrite:
			kind = endClientError
		case closeIdle:
			kind = endIdle
		case closeWriteTimeout:
			kind = endWriteTimeout
		case closeUpstreamRead, closeUpstreamWrite:
			kind = endUpstreamError
		default:
			switch o.eof.Load() {
			case 1:
				kind = endClientEOF
			case 2:
				kind = endUpstreamEOF
			case 3:
				kind = endBothEOF
			}
		}
		if o.socketFault.Load() {
			kind = endSocketFault
		}
	}
	o.m.ends[kind].Add(1)
}
