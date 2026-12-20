//go:build windows

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConnectFollowExcludePriorQueuedCONNECT(t *testing.T) {
	c, p := graceFixture(t, graceProxy(t, "x"), 0)
	for i := 0; i < cap(c.slots); i++ {
		c.slots <- struct{}{}
	}
	front, e := net.DialTimeout("tcp", strings.TrimPrefix(p.URL, "http://"), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer front.Close()
	front.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprint(front, "CONNECT test.invalid:443 HTTP/1.1\r\nHost: test.invalid:443\r\n\r\n")
	awaitAcquire(t, func() bool { return len(c.pending) > 0 })
	u, _ := c.state.Load().choose("test.invalid", "https")
	earlier := c.follow.start("test.invalid", "443", routeKey(u), time.Now())
	earlier.lost(time.Now())
	<-c.slots
	r := bufio.NewReader(front)
	resp, e := http.ReadResponse(r, &http.Request{Method: "CONNECT"})
	if e != nil || resp.StatusCode != 200 {
		t.Fatal(e)
	}
	assertGraceReply(t, front, r, 'x')
	before := c.follow.status(time.Now())
	if before["pending"] != 1 || c.follow.toAttempt.count.Load() != 0 {
		t.Fatal(before)
	}
	for i := 1; i < cap(c.slots); i++ {
		<-c.slots
	}
	fresh, reader := connectTest(t, p, "test.invalid:443")
	defer fresh.Close()
	assertGraceReply(t, fresh, reader, 'x')
	if c.follow.toFirst.count.Load() != 1 || c.follow.toAdmission.count.Load() != 1 || c.follow.toAdmission.max.Load() < c.follow.toAttempt.max.Load() {
		t.Fatal(c.follow.status(time.Now()))
	}
}

func TestConnectFollowTiming(t *testing.T) {
	m := &followMetrics{seed: maphash.MakeSeed()}
	at := time.Now()
	start := func(ms int) *followObservation {
		return m.start("Agent.invalid.", "443", "hidden", at.Add(time.Duration(ms)*time.Millisecond))
	}
	start(0).lost(at)
	o := start(120)
	o.established(at.Add(155 * time.Millisecond))
	o.first(at.Add(219 * time.Millisecond))
	o.first(at.Add(220 * time.Millisecond))
	o.finish(true)
	if m.toAttempt.max.Load() != 120e6 || m.toReady.max.Load() != 155e6 || m.toFirst.max.Load() != 219e6 || m.toFirst.count.Load() != 1 || m.reading.Load() != 0 {
		t.Fatal(m.status(at))
	}
	if !start(221).since.IsZero() {
		t.Fatal("reused old fault")
	}
	start(222).lost(at.Add(223 * time.Millisecond))
	start(225).finish(false)
	start(226).lost(at.Add(227 * time.Millisecond))
	empty := start(229)
	empty.established(at.Add(230 * time.Millisecond))
	empty.finish(true)
	if m.failed.Load() != 1 || m.noData.Load() != 1 || m.reading.Load() != 0 {
		t.Fatal(m.status(at))
	}
}
func TestConnectFollowCollisionAndPrivacy(t *testing.T) {
	at := time.Now()
	for _, mode := range []string{"host", "port", "route", "expired", "overlap", "older", "case"} {
		t.Run(mode, func(t *testing.T) {
			m := &followMetrics{seed: maphash.MakeSeed()}
			host, port, route := "secret.invalid", "443", "private-password"
			older := m.start(host, port, route, at)
			x := m.start(host, port, route, at)
			x.lost(at)
			when := at.Add(time.Second)
			switch mode {
			case "host":
				host = "elsewhere.invalid"
			case "port":
				port = "8443"
			case "route":
				route = "new"
			case "expired":
				when = at.Add(followWindow)
			case "older":
				when = at.Add(-time.Millisecond)
			case "overlap":
				older.lost(at)
			case "case":
				host = "SECRET.INVALID."
			}
			o := m.start(host, port, route, when)
			if o.since.IsZero() != (mode != "case") {
				t.Fatal("incorrect matching")
			}
			out, _ := json.Marshal(m.status(when))
			if strings.Contains(string(out), "secret") || strings.Contains(string(out), "private-password") {
				t.Fatal("identity in snapshot")
			}
		})
	}
}
func TestConnectFollowBounded(t *testing.T) {
	m := &followMetrics{seed: maphash.MakeSeed()}
	at := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 128; j++ {
				m.start(fmt.Sprintf("%d-%d.invalid", i, j), "443", "a", at).lost(at)
				if j%8 == 0 {
					m.status(at)
				}
			}
		}()
	}
	wg.Wait()
	if len(m.recent) != followCap || m.overflow != 512-followCap {
		t.Fatal(m.status(at))
	}
	m.status(at.Add(followWindow))
	if len(m.recent) != 0 || m.expired != followCap {
		t.Fatal(m.status(at))
	}
}
func BenchmarkConnectFollow(b *testing.B) {
	m := &followMetrics{seed: maphash.MakeSeed()}
	b.ReportAllocs()
	for b.Loop() {
		o := m.start("agent.invalid", "443", "http://127.0.0.1:7890", time.Now())
		o.established(time.Now())
		o.first(time.Now())
		o.finish(true)
	}
}
