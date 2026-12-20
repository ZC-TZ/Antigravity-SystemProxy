//go:build windows

package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeRouteEvidenceRequired(t *testing.T) {
	r := nativeReport{Instances: []nativeInstance{{PID: 12, Available: true}}, Parent: 12, Agents: 1, TCP: true, Matched: 2}
	const match = "system_endpoint_observed"
	if r.classify(true, true, false) != match || r.classify(false, true, false) == match || r.classify(true, true, true) == match || r.classify(true, false, false) == match {
		t.Fatal("incomplete observation accepted")
	}
	for _, mutate := range []func(*nativeReport){
		func(s *nativeReport) { s.Agents++ }, func(s *nativeReport) { s.Parent++ }, func(s *nativeReport) { s.Bridge++ }, func(s *nativeReport) { s.External++ }, func(s *nativeReport) { s.Matched = 0 }, func(s *nativeReport) { s.TCP = false }, func(s *nativeReport) { s.Instances[0].Override = true }, func(s *nativeReport) { s.Instances[0].Expected = true }, func(s *nativeReport) { s.Instances[0].Available = false },
	} {
		s := r
		s.Instances = append([]nativeInstance{}, r.Instances...)
		mutate(&s)
		if s.classify(true, true, false) == match {
			t.Errorf("false positive: %+v", s)
		}
	}
	if visibleNativeWindow(0) != 0 {
		t.Fatal("invalid owner")
	}
}
func TestNativeEndpointRejectsAmbiguity(t *testing.T) {
	a := &app{cfg: Config{Port: 17891}}
	for _, raw := range []string{"127.0.0.1:7890", "[::1]:7890", "[::ffff:127.0.0.1]:7890"} {
		if _, p := a.nativeEndpoint(Settings{true, raw, "<local>"}); p != 7890 {
			t.Error(raw)
		}
	}
	for _, s := range []Settings{{}, {true, "localhost:7890", ""}, {true, "user:pass@127.0.0.1:7890", ""}, {true, "127.0.0.1:17891", ""}, {true, "127.0.0.1:7890", "*.googleapis.com"}, {true, "http=127.0.0.1:7891;https=127.0.0.1:7890", ""}, {true, "proxy.invalid:7890", ""}} {
		if _, p := a.nativeEndpoint(s); p != 0 {
			t.Fatal("ambiguous setting")
		}
	}
}
func TestLegacySOCKSMapping(t *testing.T) {
	for _, raw := range []string{"http=localhost:7890;socks4=localhost:1080", "socks=::1:1080", "socks=::1"} {
		if _, err := parseUpstream(raw, "https", 17891); err == nil {
			t.Error("accepted invalid mapping", raw)
		}
	}
	for raw, want := range map[string]string{
		"socks=localhost:1080": "socks5://localhost:1080", "SOCKS://localhost": "socks5://localhost:1080", "socks=[::1]:1081": "socks5://[::1]:1081", "socks=SOCKS://localhost:1080": "socks5://localhost:1080", "socks=socks5h://localhost:1080": "socks5h://localhost:1080", "http=localhost:123;socks=localhost:1081": "socks5://localhost:1081", "https=localhost:9000;socks=localhost:1081": "http://localhost:9000", "localhost:1080": "http://localhost:1080",
	} {
		u, e := parseUpstream(raw, "https", 17891)
		if e != nil || routeKey(u) != want {
			t.Errorf("%s: %s %v", raw, routeKey(u), e)
		}
	}
	for _, raw := range []string{"socks=localhost:", "socks=localhost:17891", "socks=127.0.0.1:4567", "socks=localhost:65536", "socks=localhost:0", "socks=user@localhost:7890", "socks=socks4://localhost:1080", "socks4://localhost", "socks=http://localhost:1080", "socks=localhost:123;socks=localhost:124"} {
		if _, e := parseUpstream(raw, "https", 17891, 4567); e == nil {
			t.Error(raw)
		}
	}
	for _, raw := range []string{"socks=user:secret@localhost:1080", "socks://user:secret@localhost:1080", "socks=user:secret@localhost:"} {
		if strings.Contains(redactProxyServer(raw), "secret") {
			t.Fatal("exposed credentials")
		}
	}
}
func TestLegacySOCKSHandshakeAndForward(t *testing.T) {
	target := echoListener(t, func(c net.Conn) { io.Copy(c, c) })
	var calls atomic.Int64
	for _, prefix := range []string{"socks=", "socks://", "socks=user%40name:p%3A%E5%AF%86%E7%A2%BC@"} {
		l := socksRelay(t, target.Addr().String(), strings.Contains(prefix, "@"), &calls)
		_, p, _ := fixture(t, Settings{true, prefix + l.Addr().String(), ""})
		conn, r := connectTest(t, p, "remote.invalid:443")
		assertGraceReply(t, conn, r, '?')
		conn.Close()
	}
	if calls.Load() != 3 {
		t.Fatal("unexpected retry")
	}
}
func TestLegacySOCKSRefusalDoesNotRetry(t *testing.T) {
	var calls atomic.Int64
	l := echoListener(t, func(c net.Conn) {
		calls.Add(1)
		if readSOCKSGreeting(c) == nil {
			c.Write([]byte{5, 255})
		}
	})
	_, p, _ := fixture(t, Settings{true, "socks=" + l.Addr().String(), ""})
	req := httptest.NewRequest("CONNECT", "remote.invalid:443", nil)
	w := httptest.NewRecorder()
	p.Config.Handler.ServeHTTP(w, req)
	if w.Code != 502 || calls.Load() != 1 {
		t.Fatal(w.Code, calls.Load())
	}
}
func TestWebSocketPortGraceAndNaturalEnd(t *testing.T) {
	makeProxy := func(label byte) Settings {
		origin := websocketOrigin(t, false, func(c net.Conn, r *bufio.ReadWriter) {
			for {
				if _, e := r.ReadByte(); e != nil {
					return
				}
				if _, e := c.Write([]byte{label}); e != nil {
					return
				}
			}
		})
		return Settings{true, "http=" + mustURL(t, origin.URL).Host + ";https=127.0.0.1:7890", ""}
	}
	a, b := makeProxy('a'), makeProxy('b')
	c, p := graceFixture(t, a, 1)
	old, r := websocketClient(t, p, "ws://remote.invalid/stream")
	defer old.Close()
	assertGraceReply(t, old, r, 'a')
	c.updateSettings(b)
	assertGraceReply(t, old, r, 'a')
	fresh, r2 := websocketClient(t, p, "ws://remote.invalid/stream")
	defer fresh.Close()
	assertGraceReply(t, fresh, r2, 'b')
	if c.statusSnapshot(1).GraceWebSockets != 1 {
		t.Fatal("grace not recorded")
	}
	old.Close()
	awaitAcquire(t, func() bool { return c.statusSnapshot(1).GraceOutcomes["ended_before_deadline"] == 1 })
	c.updateSettings(a)
	assertGraceClosed(t, fresh, r2, 2*time.Second)
	s := c.statusSnapshot(1)
	if s.GraceWebSockets != 0 || s.GraceOutcomes["expired"] != 1 || s.GraceOutcomes["started"] != 2 {
		t.Fatal(s.GraceOutcomes)
	}
}
func TestHTTPWaitStagesAndCleanup(t *testing.T) {
	step := make(chan struct{}, 3)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next := func() bool {
			select {
			case <-r.Context().Done():
				return false
			case <-step:
				return true
			}
		}
		if !next() {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		if !next() {
			return
		}
		fmt.Fprint(w, "abc")
		w.(http.Flusher).Flush()
		if !next() {
			return
		}
		fmt.Fprint(w, "def")
	}))
	defer origin.Close()
	defer close(step)
	c, p, _ := fixture(t, Settings{})
	tr := &http.Transport{Proxy: http.ProxyURL(mustURL(t, p.URL))}
	defer tr.CloseIdleConnections()
	client := http.Client{Transport: tr, Timeout: 8 * time.Second}
	done := make(chan error, 1)
	go func() {
		resp, e := client.Get(origin.URL)
		if e == nil {
			defer resp.Body.Close()
			var data []byte
			data, e = io.ReadAll(resp.Body)
			if !bytes.Equal(data, []byte("abcdef")) {
				e = fmt.Errorf("body %q", data)
			}
		}
		done <- e
	}()
	for i := 0; i < 3; i++ {
		awaitAcquire(t, func() bool {
			s := c.statusSnapshot(1).HTTPWait
			return s.Headers+s.First+s.More == 1 && []int64{s.HeadersMS, s.FirstMS, s.MoreMS}[i] >= 5
		})
		step <- struct{}{}
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	awaitAcquire(t, func() bool { m := &c.metrics.httpWait; m.mu.Lock(); defer m.mu.Unlock(); return len(m.active) == 0 })
}
func TestHTTPWaitNoFalseSilence(t *testing.T) {
	var m httpWaits
	w := m.register()
	defer m.remove(w)
	resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}
	w.response(resp)
	if w.headers.CompareAndSwap(0, w.mark()) {
		t.Fatal("late writer reopened response")
	}
	if _, e := resp.Body.Read(make([]byte, 1)); e != nil {
		t.Fatal(e)
	}
	if m.snapshot() != (httpWaitSnapshot{}) {
		t.Fatal("downstream pause attributed to upstream")
	}
}
