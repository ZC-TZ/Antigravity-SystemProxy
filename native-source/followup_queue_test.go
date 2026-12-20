//go:build windows

package main

import (
	"bufio"
	"fmt"
	"hash/maphash"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConnectFollowRouteWhileQueued(t *testing.T) {
	a, b := graceProxy(t, "A"), graceProxy(t, "B")
	c, p := graceFixture(t, a, 0)
	for i := 0; i < cap(c.slots); i++ {
		c.slots <- struct{}{}
	}
	u, _ := c.state.Load().choose("a.invalid", "https")
	c.follow.start("a.invalid", "443", routeKey(u), time.Now()).lost(time.Now())
	front, err := net.DialTimeout("tcp", strings.TrimPrefix(p.URL, "http://"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer front.Close()
	front.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprint(front, "CONNECT a.invalid:443 HTTP/1.1\r\nHost: a.invalid:443\r\n\r\n")
	awaitAcquire(t, func() bool { return len(c.pending) > 0 })
	if c.follow.toAttempt.count.Load() != 1 || c.follow.toAdmission.count.Load() != 0 {
		t.Fatal("missing queue phase")
	}
	c.updateSettings(b)
	<-c.slots
	reader := bufio.NewReader(front)
	res, err := http.ReadResponse(reader, &http.Request{Method: "CONNECT"})
	if err != nil || res.StatusCode != 200 {
		t.Fatal(err)
	}
	assertGraceReply(t, front, reader, 'B')
	st := c.follow.status(time.Now())
	if st["changed_in_queue"] != int64(1) || st["tunnel_ready"] != int64(0) || c.follow.toFirst.count.Load() != 0 || c.follow.toAdmission.count.Load() != 1 {
		t.Fatal(st)
	}
}

func TestConnectFollowOff(t *testing.T) {
	c, p, _ := configuredFixture(t, graceProxy(t, "A"), Config{Port: 17891, Idle: 5, DisableConnectDiagnostics: true})
	conn, r := connectTest(t, p, "a.invalid:443")
	defer conn.Close()
	assertGraceReply(t, conn, r, 'A')
	if s := c.statusSnapshot(1); s.Follow != nil || s.ConnectEnds != nil || s.ConnectSignals != nil || c.state.Load().signals != nil {
		t.Fatal("diagnostics present when disabled")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for active := range c.tunnels {
		if active.right.(*idleConn).observation.follow != nil {
			t.Fatal("tracked when disabled")
		}
	}
}

func TestConnectFollowContention(t *testing.T) {
	m := &followMetrics{seed: maphash.MakeSeed()}
	at := time.Now()
	start := func() *followObservation { return m.start("a.invalid", "443", "one", at.Add(time.Millisecond)) }
	a, b := start(), start()
	a.lost(at)
	b.lost(at)
	if !start().since.IsZero() || m.ambiguous != 1 || m.overlap != 1 {
		t.Fatal("ambiguous sample")
	}
	start().lost(at)
	var g sync.WaitGroup
	for i := 0; i < 128; i++ {
		g.Add(1)
		go func() {
			defer g.Done()
			o := start()
			o.admitted(time.Now().Add(time.Second))
			o.established(time.Now().Add(time.Second))
			o.first(time.Now().Add(time.Second))
			o.finish(true)
			m.status(time.Now())
		}()
	}
	g.Wait()
	if m.toAttempt.count.Load() != 1 || m.toFirst.count.Load() != 1 || m.ready.Load() != 1 || m.reading.Load() != 0 || len(m.recent) != 0 {
		t.Fatal(m.status(time.Now()))
	}
}
