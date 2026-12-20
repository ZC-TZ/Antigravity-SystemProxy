//go:build windows

package main

import (
	"errors"
	"hash/maphash"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// An anonymous same-authority observation, never a request ID.
const followWindow = 10 * time.Second
const followCap = 256

type faultSample struct {
	at        time.Time
	route     uint64
	ambiguous bool
}

type followMetrics struct {
	ends                                                     tunnelEnds
	seed                                                     maphash.Seed
	mu                                                       sync.Mutex
	recent                                                   map[uint64]faultSample
	faults, expired, overflow, overlap, changed, preexisting int64
	ambiguous                                                int64
	reject, capacity, rebound, invalid, ignored              atomic.Int64
	failed, ready, noData, reading                           atomic.Int64
	toAttempt, toReady, toFirst, toAdmission                 durationStats
}

func (o *followObservation) classify(err error) {
	// Only explicit socket signals qualify. Deadline expiry can be local.
	switch socketErrorCode(err) {
	case 10050, 10051, 10052, 10053, 10054, 10060, 10064, 10065:
		now := time.Now()
		o.socketFault.Store(true)
		o.signals.add(signalSocketFault, now)
		o.lost(now)
	default:
		o.m.ignored.Add(1)
	}
}

func (c *core) observeArrival(authority string) *followObservation {
	arrival := time.Now()
	host, port, err := net.SplitHostPort(authority)
	if err != nil || host == "" {
		return nil
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return nil
	}
	u, err := c.state.Load().choose(host, "https")
	if err != nil {
		return nil
	}
	return c.follow.start(host, strconv.Itoa(n), routeKey(u), arrival)
}

// Routing after admission stays authoritative, even if it changed while queued.
func (o *followObservation) bind(route string) {
	actual := maphash.String(o.m.seed, route)
	if !o.since.IsZero() && actual != o.route {
		o.m.rebound.Add(1)
		o.since = time.Time{}
	}
	o.route = actual
}
func (o *followObservation) rejected(err error) {
	if !o.since.IsZero() {
		o.m.reject.Add(1)
		if errors.Is(err, errCapacity) {
			o.m.capacity.Add(1)
		}
	}
}

type followObservation struct {
	signals               *recentSignals
	eof, failure, retired atomic.Uint32
	socketFault           atomic.Bool
	m                     *followMetrics
	key, route            uint64
	since                 time.Time
	read                  atomic.Bool
}

func (m *followMetrics) prune(now time.Time) {
	for k, f := range m.recent {
		if now.Sub(f.at) >= followWindow {
			delete(m.recent, k)
			m.expired++
		}
	}
}

func (o *followObservation) lost(now time.Time) {
	m := o.m
	m.mu.Lock()
	defer m.mu.Unlock()
	m.faults++
	m.prune(now)
	if m.recent == nil {
		m.recent = make(map[uint64]faultSample)
	}
	old, duplicate := m.recent[o.key]
	if duplicate {
		m.overlap++
	}
	if !duplicate && len(m.recent) >= followCap {
		m.overflow++
		return
	}
	if old.at.After(now) {
		now = old.at
	}
	m.recent[o.key] = faultSample{now, o.route, duplicate}
}

func (m *followMetrics) start(host, port, route string, now time.Time) *followObservation {
	key := maphash.String(m.seed, strings.ToLower(strings.TrimSuffix(host, "."))+"\x00"+port)
	o := &followObservation{m: m, key: key, route: maphash.String(m.seed, route)}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, ok := m.recent[key]; ok {
		// This arrival preceded a concurrent fault that took the lock first.
		if now.Before(prev.at) {
			m.preexisting++
			return o
		}
		delete(m.recent, key)
		switch {
		case now.Sub(prev.at) >= followWindow:
			m.expired++
		case prev.ambiguous: // drop the entire conflicting group
			m.ambiguous++
		case prev.route != o.route:
			m.changed++
		default:
			o.since = prev.at
			m.toAttempt.observe(now.Sub(prev.at))
		}
	}
	return o
}

func (o *followObservation) admitted(now time.Time) {
	if !o.since.IsZero() {
		o.m.toAdmission.observe(now.Sub(o.since))
	}
}
func (o *followObservation) established(now time.Time) {
	o.signals.add(signalReady, now)
	if o.since.IsZero() {
		return
	}
	o.m.ready.Add(1)
	o.m.reading.Add(1)
	o.m.toReady.observe(now.Sub(o.since))
}
func (o *followObservation) first(now time.Time) {
	if o.read.Swap(true) {
		return
	}
	o.signals.add(signalData, now)
	if o.since.IsZero() {
		return
	}
	o.m.reading.Add(-1)
	o.m.toFirst.observe(now.Sub(o.since))
}
func (o *followObservation) finish(ready bool) {
	if ready {
		o.ended()
	}
	if o.since.IsZero() {
		return
	}
	if !ready {
		o.m.failed.Add(1)
		return
	}
	if !o.read.Load() {
		o.m.noData.Add(1)
		o.m.reading.Add(-1)
	}
}
func (m *followMetrics) status(now time.Time) map[string]any {
	m.mu.Lock()
	m.prune(now)
	faults, pending, expired, overflow := m.faults, len(m.recent), m.expired, m.overflow
	ambiguous, overlap, changed, preexisting := m.ambiguous, m.overlap, m.changed, m.preexisting
	m.mu.Unlock()
	return map[string]any{
		"window_seconds": int(followWindow / time.Second), "capacity": followCap,
		"faults": faults, "pending": pending, "expired": expired, "overflow": overflow,
		"ambiguous_groups": ambiguous, "admission_failed": m.reject.Load(), "capacity_failed": m.capacity.Load(),
		"changed_in_queue": m.rebound.Load(), "invalid_route_after_queue": m.invalid.Load(), "other_io_excluded": m.ignored.Load(),
		"overlapping_faults": overlap, "route_changed": changed, "preexisting_excluded": preexisting,
		"fault_to_admission": m.toAdmission.snapshot(),
		"scope":              "Same authority and route at arrival. No request identity or success inference.",
		"setup_failed":       m.failed.Load(), "tunnel_ready": m.ready.Load(),
		"ended_without_data": m.noData.Load(), "waiting_first": m.reading.Load(),
		"fault_to_attempt": m.toAttempt.snapshot(), "fault_to_ready": m.toReady.snapshot(),
		"fault_to_first_upstream_byte": m.toFirst.snapshot(),
	}
}
