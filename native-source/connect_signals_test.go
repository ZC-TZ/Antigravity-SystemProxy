//go:build windows

package main

import (
	"encoding/json"
	"hash/maphash"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestConnectSignalWindow(t *testing.T) {
	var s routeSignals
	base := time.Now()
	check := func(want string, elapsed time.Duration, active int) {
		t.Helper()
		got := s.proxy.snapshot(base.Add(elapsed), active)
		if got["state"] != want {
			t.Fatalf("want %s got %v", want, got)
		}
	}
	check("no_recent_sample", 0, 0)
	s.proxy.add(signalAuthFailure, base)
	check("errors_observed", 0, 0)
	s.proxy.add(signalReady, base.Add(time.Second))
	check("mixed", time.Second, 0)
	check("established_only", signalWindow, 0)
	check("no_recent_sample", signalWindow+time.Second, 0)
	check("data_observed", 2*signalWindow, 1)
	s.proxy.add(signalEOF, base.Add(2*signalWindow))
	s.proxy.add(signalSocketFault, base)
	check("eof_only", 2*signalWindow, 0)
	s.proxy.add(signalDialFailure, base.Add(2*signalWindow))
	check("errors_observed", 2*signalWindow, 0)
	if s.direct.snapshot(base, 0)["state"] != "no_recent_sample" {
		t.Fatal("mixed routes")
	}
}

func TestConnectSignalLongStream(t *testing.T) {
	var s, old routeSignals
	var active activeSignals
	base := time.Now()
	o := &followObservation{signals: &s.proxy}
	r := &idleConn{observation: &connectionObservation{start: base, follow: o}}
	r.lastTunnelRead.Store(int64(5*time.Minute) + 1)
	active.observe(&s, r, base.Add(6*time.Minute))
	active.observe(&old, r, base.Add(5*time.Minute))
	active.observe(&s, r, base.Add(5*time.Minute+45*time.Second))
	if active.proxy != 1 || active.direct != 0 {
		t.Fatal(active)
	}
}

func TestConnectSignalEnds(t *testing.T) {
	for _, tc := range []struct {
		first uint32
		err   error
		want  string
	}{
		{closeClientEOF, io.EOF, "both_eof"},
		{closeClientEOF, syscall.Errno(10054), "socket_fault"},
		{closeClientEOF, syscall.Errno(10060), "socket_fault"},
		{closeIdle, net.ErrClosed, "idle_timeout"},
		{closeWriteTimeout, net.ErrClosed, "write_timeout"},
		{closeRoute, syscall.Errno(10054), "route_change"},
		{closeShutdown, syscall.Errno(10054), "shutdown"},
		{closeClientRead, syscall.Errno(10054), "client_error"},
		{closeLocal, io.EOF, "upstream_eof"},
		{closeLocal, io.ErrUnexpectedEOF, "upstream_error"},
	} {
		m := &followMetrics{seed: maphash.MakeSeed()}
		o := m.start("hidden.invalid", "443", "hidden", time.Now())
		o.signals = &recentSignals{}
		c := &idleConn{upstream: true, observation: &connectionObservation{d: &diagnostics{}, follow: o}}
		c.observation.note(tc.first)
		c.observeIO(0, tc.err, false)
		c.observeIO(0, tc.err, false)
		o.finish(true)
		var n int64
		for _, count := range m.ends.snapshot() {
			n += count
		}
		if n != 1 || m.ends.snapshot()[tc.want] != 1 || (m.faults == 1) != (tc.want == "socket_fault") {
			t.Fatal(tc, m.ends.snapshot(), m.faults)
		}
	}
}

func TestConnectSignalsRouteAndHistory(t *testing.T) {
	a, b := graceProxy(t, "A"), graceProxy(t, "B")
	c, p := graceFixture(t, a, 0)
	conn, r := connectTest(t, p, "sensitive.invalid:443")
	defer conn.Close()
	assertGraceReply(t, conn, r, 'A')
	first := c.statusSnapshot(1)
	if first.ConnectSignals["proxy"].(map[string]any)["state"] != "data_observed" || first.ConnectSignals["direct"].(map[string]any)["state"] != "no_recent_sample" {
		t.Fatal(first.ConnectSignals)
	}
	c.updateSettings(b)
	assertGraceClosed(t, conn, r, time.Second)
	awaitAcquire(t, func() bool { return c.follow.ends[endRoute].Load() == 1 })
	after := c.statusSnapshot(1)
	if after.ConnectSignals["proxy"].(map[string]any)["state"] != "no_recent_sample" || after.Follow["faults"] != int64(0) {
		t.Fatal(after.ConnectSignals, after.Follow)
	}
	h := newHistory(c.a, "test")
	h.emit(historyEvent{Kind: "snapshot", Snapshot: &after})
	h.close()
	history, e := c.a.readHistory()
	if e != nil || len(history.Events) != 1 {
		t.Fatal(e)
	}
	snap := history.Events[0].Snapshot
	if snap == nil || snap.ConnectSignals == nil || snap.Follow == nil || snap.ConnectEnds["route_change"] != 1 {
		t.Fatal("missing persisted signals")
	}
	raw, e := json.Marshal(snap)
	if e != nil || len(raw) >= historyRecordBytes || strings.Contains(string(raw), "sensitive") || strings.Contains(string(raw), a.Server) {
		t.Fatal("unexpected history record")
	}
}

func BenchmarkConnectSignals(b *testing.B) {
	m := &followMetrics{seed: maphash.MakeSeed()}
	s := &recentSignals{}
	b.ReportAllocs()
	for b.Loop() {
		o := m.start("agent.invalid", "443", "DIRECT", time.Now())
		o.signals = s
		o.established(time.Now())
		o.first(time.Now())
		o.note(closeUpstreamEOF)
		o.finish(true)
	}
}
