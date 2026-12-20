//go:build windows

package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestConnectFollowLocalTimeout(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int64
	}{
		{os.ErrDeadlineExceeded, 0}, {context.Canceled, 0}, {io.EOF, 0}, {net.ErrClosed, 0},
		{syscall.Errno(10054), 1}, {syscall.Errno(10051), 1}, {syscall.Errno(10060), 1},
	} {
		m := &followMetrics{seed: maphash.MakeSeed()}
		o := m.start("a.invalid", "443", "DIRECT", time.Now())
		c := &idleConn{upstream: true, observation: &connectionObservation{d: &diagnostics{}, follow: o}}
		c.observeIO(0, tc.err, false)
		if m.faults != tc.want {
			t.Errorf("%v produced %d fault(s), want %d", tc.err, m.faults, tc.want)
		}
	}
}

func TestConnectFollowRejected(t *testing.T) {
	c, p := graceFixture(t, graceProxy(t, "R"), 0)
	for i := 0; i < cap(c.slots); i++ {
		c.slots <- struct{}{}
	}
	for i := 0; i < cap(c.pending); i++ {
		c.pending <- struct{}{}
	}
	u, _ := c.state.Load().choose("a.invalid", "https")
	c.follow.start("a.invalid", "443", routeKey(u), time.Now()).lost(time.Now())
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(p.URL, "http://"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprint(conn, "CONNECT a.invalid:443 HTTP/1.1\r\nHost: a.invalid:443\r\n\r\n")
	res, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "CONNECT"})
	if err != nil || res.StatusCode != 503 {
		t.Fatalf("wanted 503, %v", err)
	}
	res.Body.Close()
	st := c.follow.status(time.Now())
	if st["admission_failed"] != int64(1) || st["pending"] != 0 || c.follow.toAdmission.count.Load() != 0 {
		t.Errorf("503 unaccounted: outstanding=%v admission_failed=%v", st["pending"], st["admission_failed"])
	}
}

// Real TLS, two concurrent POST response streams. The test server alone injects the failure.
func TestConnectFollowMultiplex(t *testing.T) {
	for _, mode := range []string{"stream", "connection", "reset", "control"} {
		t.Run(mode, func(t *testing.T) {
			both := mode == "connection" || mode == "reset"
			type connKey struct{}
			gate := make(chan struct{})
			var calls, connections atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.ProtoMajor != 2 {
					http.Error(w, "protocol", 400)
					return
				}
				io.Copy(io.Discard, r.Body)
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: A\n\ndata: B")
				w.(http.Flusher).Flush()
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
				if r.URL.Path == "/first" {
					switch mode {
					case "stream":
						panic(http.ErrAbortHandler)
					case "reset":
						sock := r.Context().Value(connKey{}).(*tls.Conn).NetConn().(*net.TCPConn)
						if err := sock.SetLinger(0); err != nil {
							t.Error(err)
						}
						sock.Close()
						return
					case "connection":
						r.Context().Value(connKey{}).(net.Conn).Close()
						return
					}
				} else if both && r.URL.Path == "/second" {
					<-r.Context().Done()
					return
				}
				fmt.Fprint(w, "\n\ndata: C\n\n")
			}))
			srv.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
				connections.Add(1)
				return context.WithValue(ctx, connKey{}, c)
			}
			srv.EnableHTTP2 = true
			srv.StartTLS()
			defer srv.Close()
			c, p := graceFixture(t, Settings{}, 0)
			proxy, _ := url.Parse(p.URL)
			tr := srv.Client().Transport.(*http.Transport).Clone()
			tr.Proxy = http.ProxyURL(proxy)
			tr.ForceAttemptHTTP2 = true
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 4 * time.Second}
			var responses []*http.Response
			var prefixes []string
			for _, path := range []string{"/first", "/second"} {
				resp, err := client.Post(srv.URL+path, "text/plain", strings.NewReader("synthetic"))
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				if resp.ProtoMajor != 2 || resp.StatusCode != 200 {
					t.Fatal(resp.Status)
				}
				b := make([]byte, len("data: A\n\ndata: B"))
				if _, err = io.ReadFull(resp.Body, b); err != nil {
					t.Fatal(err)
				}
				responses = append(responses, resp)
				prefixes = append(prefixes, string(b))
			}
			before := c.statusSnapshot(1)
			close(gate)
			var failed, complete int
			for i, r := range responses {
				body, err := io.ReadAll(r.Body)
				wantFailure := both || mode == "stream" && i == 0
				if (err != nil) != wantFailure || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("unexpected result %d: %v", i, err)
				}
				if err != nil {
					failed++
				} else {
					complete++
				}
				got := prefixes[i] + string(body)
				want := "data: A\n\ndata: B"
				if !wantFailure {
					want += "\n\ndata: C\n\n"
				}
				if got != want {
					t.Errorf("payload %q", got)
				}
			}
			if both {
				awaitAcquire(t, func() bool { return c.statusSnapshot(1).ActiveTunnels == 0 })
			}
			after := c.statusSnapshot(1)
			if before.ActiveTunnels != 1 || connections.Load() != 1 || calls.Load() != 2 {
				t.Fatal("unexpected connection or replay")
			}
			if !both && (after.Follow["faults"] != int64(0) || after.ActiveTunnels != 1) {
				t.Fatal("unexpected outer failure")
			}
			if mode == "reset" && after.Follow["faults"] != int64(1) {
				t.Fatal("missing reset")
			}
			// Explicit client-side follow-up. Never performed by the proxy.
			resp, err := client.Post(srv.URL+"/next", "text/plain", strings.NewReader("synthetic-next"))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			next, err := io.ReadAll(resp.Body)
			if err != nil || resp.ProtoMajor != 2 || string(next) != "data: A\n\ndata: B\n\ndata: C\n\n" || calls.Load() != 3 {
				t.Fatalf("follow-up: %v", err)
			}
			wantConnections := int32(1)
			if both {
				wantConnections++
			}
			if connections.Load() != wantConnections || c.follow.toAttempt.count.Load() != after.Follow["faults"].(int64) {
				t.Fatalf("unexpected follow-up: %d connections, %v", connections.Load(), c.follow.status(time.Now()))
			}
			t.Logf("follow=%s client_sent=1 new_tls=%d correlated=%d", mode, connections.Load()-1, c.follow.toAttempt.count.Load())
			t.Logf("mode=%s posts=2 tunnels=1 complete=%d failed=%d active_after=%d observed_faults=%v", mode, complete, failed, after.ActiveTunnels, after.Follow["faults"])
		})
	}
}
