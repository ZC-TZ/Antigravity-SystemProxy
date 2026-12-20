//go:build windows

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestLocalRecoveryPreservesHTTPStreamOnHTTPSOnlyChange(t *testing.T) {
	gate := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "start\n")
		w.(http.Flusher).Flush()
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, "confirmation")
	}))
	defer up.Close()
	route := Settings{true, "http=" + up.URL + ";https=127.0.0.1:9876", ""}
	c, p := graceFixture(t, route, 0)
	defer func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	}()
	client := streamingClient(t, p, up)
	r, e := client.Get("http://agent.invalid/run")
	if e != nil {
		t.Fatal(e)
	}
	defer r.Body.Close()
	reader := bufio.NewReader(r.Body)
	if s, e := reader.ReadString('\n'); e != nil || s != "start\n" {
		t.Fatal(s, e)
	}
	route.Server = "http=" + up.URL + ";https=127.0.0.1:9877"
	c.updateSettings(route)
	close(gate)
	got, e := io.ReadAll(reader)
	if e != nil || string(got) != "confirmation" {
		t.Fatalf("unrelated HTTPS edit cut the HTTP response: %q %v", got, e)
	}
}

func TestLocalRecoveryDeadlineAndCancellation(t *testing.T) {
	for _, mode := range []string{"parent", "route", "deadline", "permanent", "exhausted", "late_success"} {
		t.Run(mode, func(t *testing.T) {
			var stats localRecoveryStats
			parent, stop := context.WithCancel(context.Background())
			defer stop()
			route, retire := context.WithCancel(context.Background())
			defer retire()
			var calls int
			start := time.Now()
			_, e := stats.dial(parent, route, "tcp", "unused", func(ctx context.Context, _, _ string) (net.Conn, error) {
				calls++
				switch mode {
				case "parent":
					time.AfterFunc(10*time.Millisecond, stop)
				case "route":
					time.AfterFunc(10*time.Millisecond, retire)
				case "deadline":
					<-ctx.Done()
					return nil, ctx.Err()
				case "permanent":
					return nil, syscall.Errno(10013)
				case "late_success":
					l, r := net.Pipe()
					t.Cleanup(func() { l.Close(); r.Close() })
					t.Cleanup(func() {
						r.SetReadDeadline(time.Now().Add(time.Second))
						if _, e := r.Read(make([]byte, 1)); !errors.Is(e, io.EOF) {
							t.Error("stale socket still open", e)
						}
					})
					retire()
					return l, nil
				}
				return nil, &net.OpError{Op: "dial", Err: syscall.Errno(10061)}
			})
			s := stats.snapshot(true)
			if e == nil || s.Pending != 0 || time.Since(start) > 2*time.Second {
				t.Fatal(e, s)
			}
			switch mode {
			case "parent", "route", "late_success":
				if calls != 1 || s.Aborted != 1 || s.Failed != 0 || !errors.Is(e, context.Canceled) {
					t.Fatal(calls, e, s)
				}
			case "permanent":
				if calls != 1 || s.Failed != 1 || s.RetryAttempts != 0 {
					t.Fatal(s)
				}
			default:
				if calls != 3 || s.Failed != 1 || s.RetryAttempts != 2 {
					t.Fatal(calls, e, s)
				}
			}
		})
	}
}

func TestLocalRecoveryRouteScope(t *testing.T) {
	c, _ := graceFixture(t, Settings{true, "127.0.0.1:8910", ""}, 0)
	orig := c.state.Load()
	c.updateSettings(Settings{true, "http=127.0.0.1:8910;https=127.0.0.1:8911", ""})
	if orig.httpDials.Err() != nil || orig.httpsDials.Err() == nil {
		t.Fatal("dial cancellation did not respect protocol")
	}
	s := c.state.Load()
	c.updateSettings(Settings{true, s.Server, "*.invalid"})
	if orig.httpDials.Err() == nil || s.httpsDials.Err() == nil || sameSharedHTTPPool(s, c.state.Load()) {
		t.Fatal("new bypass did not retire routes")
	}
	s = c.state.Load()
	c.close()
	if s.httpDials.Err() == nil || s.httpsDials.Err() == nil {
		t.Fatal("dial survived shutdown")
	}
}

func TestLocalRecoveryDetachedHTTPDialCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := context.WithValue(context.WithoutCancel(ctx), httpWaitKey{}, &httpWait{request: ctx})
	var stats localRecoveryStats
	calls := 0
	_, err := stats.dial(p, context.Background(), "tcp", "unused", func(ctx context.Context, _, _ string) (net.Conn, error) {
		calls++
		cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || calls != 1 || stats.retries.Load() != 0 || stats.aborted.Load() != 1 {
		t.Fatal(err, calls, stats.snapshot(true))
	}
}

func TestLocalRecoveryOptOutAndCredentials(t *testing.T) {
	for _, mode := range []string{"disabled", "credentials", "direct"} {
		t.Run(mode, func(t *testing.T) {
			l := testTCP(t)
			addr := l.Addr().String()
			l.Close()
			a := &app{cfg: Config{DisableLocalRetry: mode == "disabled"}}
			server := addr
			if mode == "credentials" {
				server = "http://user:password@" + server
			}
			c := &core{a: a}
			c.publishRoutes(a.compileRoutes(Settings{mode != "direct", server, ""}))
			r := c.state.Load()
			defer r.httpDials.stop()
			defer r.httpsDials.stop()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			ctx = context.WithValue(context.WithValue(ctx, metricsContext{}, &c.metrics), routeContext{}, r)
			conn, err := a.upstreamTCP(ctx, "tcp", addr, r.http)
			if conn != nil {
				conn.Close()
			}
			if err == nil || c.metrics.tcp.count.Load() != 1 || c.metrics.local.failed.Load() != 0 || c.metrics.local.active.Load() != 0 || c.metrics.local.aborted.Load() != 0 {
				t.Fatal(err, c.metrics.local.snapshot(true))
			}
		})
	}
}

func TestLocalRecoveryNoCrossRouteRetry(t *testing.T) {
	old := testTCP(t)
	addr := old.Addr().String()
	old.Close()
	c, _ := graceFixture(t, Settings{true, addr, ""}, 0)
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); c.ServeHTTP(w, httptest.NewRequest("CONNECT", "remote.invalid:443", nil)) }()
	awaitAcquire(t, func() bool { return c.metrics.local.active.Load() == 1 })
	c.updateSettings(Settings{})
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled route stayed pending")
	}
	if w.Code != 502 || c.metrics.local.aborted.Load() != 1 || c.metrics.local.active.Load() != 0 || c.metrics.tcp.count.Load() != 1 || len(c.slots) != 0 {
		t.Fatal(w.Code, c.statusSnapshot(0).LocalRecovery)
	}
}

func TestLocalRecoveryNoHandshakeRetry(t *testing.T) {
	for _, code := range []int{0, 407, 502, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var calls atomic.Int64
			up := echoListener(t, func(s net.Conn) {
				if _, e := http.ReadRequest(bufio.NewReader(s)); e != nil {
					return
				}
				calls.Add(1)
				if code != 0 {
					fmt.Fprintf(s, "HTTP/1.1 %d Stopped\r\nContent-Length: 0\r\n\r\n", code)
				}
			})
			c, _ := graceFixture(t, Settings{true, up.Addr().String(), ""}, 0)
			w := httptest.NewRecorder()
			c.ServeHTTP(w, httptest.NewRequest("CONNECT", "agent.invalid:443", nil))
			if calls.Load() != 1 || w.Code != 502 || c.metrics.local.retries.Load() != 0 || c.metrics.dialFailures.Load() != 1 {
				t.Fatal(calls.Load(), w.Code, c.statusSnapshot(0).LocalRecovery)
			}
		})
	}
}

func TestLocalRecoveryHTTPPostSingleDelivery(t *testing.T) {
	reserved := testTCP(t)
	addr := reserved.Addr().String()
	reserved.Close()
	c, p := graceFixture(t, Settings{true, addr, ""}, 0)
	var posts atomic.Int64
	up := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		body, _ := io.ReadAll(r.Body)
		if string(body) != "once" || r.Method != "POST" {
			t.Error("payload changed")
		}
		io.WriteString(w, "confirmed")
	}))
	up.Listener.Close()
	client := streamingClient(t, p, up)
	done := make(chan string, 1)
	go func() {
		resp, e := client.Post("http://agent.invalid/command", "text/plain", strings.NewReader("once"))
		if e != nil {
			done <- e.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		done <- string(b)
	}()
	awaitAcquire(t, func() bool { return c.metrics.local.active.Load() == 1 })
	l, e := net.Listen("tcp", addr)
	if e != nil {
		t.Fatal(e)
	}
	up.Listener = l
	up.Start()
	defer up.Close()
	if answer := <-done; answer != "confirmed" || posts.Load() != 1 || c.metrics.local.recovered.Load() != 1 {
		t.Fatal(answer, posts.Load(), c.metrics.local.snapshot(true))
	}
}

func TestLocalRecoveryUpstreamSymptomsAfterHalfClose(t *testing.T) {
	for code, key := range map[syscall.Errno]string{10051: "network_unreachable", 10054: "reset_or_aborted", 10060: "timeout", 10013: "other"} {
		var d diagnostics
		o := &connectionObservation{d: &d, start: time.Now()}
		o.note(closeClientEOF)
		c := &idleConn{observation: o, upstream: true}
		c.observeIO(0, &net.OpError{Op: "read", Err: code}, false)
		c.observeIO(0, code, true)
		o.finish()
		if d.upstreamFaults.snapshot()[key] != 1 || d.closes[closeClientEOF].Load() != 1 {
			t.Fatal(d.upstreamFaults.snapshot())
		}
	}
}

func TestLocalRecoveryRestartBeforeConnect(t *testing.T) {
	// Delay starting the listener until after the first failed TCP dial.
	reserved := testTCP(t)
	addr := reserved.Addr().String()
	reserved.Close()
	c, p := graceFixture(t, Settings{true, addr, ""}, 0)
	socket, e := net.DialTimeout("tcp", strings.TrimPrefix(p.URL, "http://"), time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer socket.Close()
	socket.SetDeadline(time.Now().Add(4 * time.Second))
	fmt.Fprint(socket, "CONNECT agent.invalid:443 HTTP/1.1\r\nHost: agent.invalid:443\r\n\r\n")
	time.Sleep(500 * time.Millisecond)
	up, e := net.Listen("tcp", addr)
	if e != nil {
		t.Fatal(e)
	}
	defer up.Close()
	var handshakes atomic.Int64
	go func() {
		for {
			s, e := up.Accept()
			if e != nil {
				return
			}
			s.SetDeadline(time.Now().Add(3 * time.Second))
			req, e := http.ReadRequest(bufio.NewReader(s))
			if e == nil && req.Method == "CONNECT" {
				handshakes.Add(1)
				fmt.Fprint(s, "HTTP/1.1 200 OK\r\n\r\nready")
			}
			s.Close()
		}
	}()
	r := bufio.NewReader(socket)
	res, e := http.ReadResponse(r, &http.Request{Method: "CONNECT"})
	if e != nil || res.StatusCode != 200 {
		t.Fatal(res, e, c.statusSnapshot(0).LocalRecovery)
	}
	data := make([]byte, 5)
	if _, e = io.ReadFull(r, data); e != nil || string(data) != "ready" || handshakes.Load() != 1 {
		t.Fatal(e, string(data), handshakes.Load())
	}
	stats := c.statusSnapshot(0).LocalRecovery
	t.Logf("local retry stats: %+v", stats)
	if stats.Recovered != 1 || stats.RetryAttempts < 1 || stats.Pending != 0 || c.metrics.dialFailures.Load() != 0 {
		t.Fatal(stats)
	}
}
