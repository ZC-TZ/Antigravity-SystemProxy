//go:build windows

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCompiledRoutesMatchPerRequest(t *testing.T) {
	a := &app{cfg: Config{Port: 17891}, dataPort: 4567, controlPort: 4568}
	for _, server := range []string{"", "http=localhost:1;https=localhost:2", "https=localhost:3", "http://a:b@localhost:7890", "http://localhost:4567", "socks5h://localhost", "socks=localhost:7891", "https://proxy.invalid", "http=bad:123456;https=localhost:443"} {
		s := Settings{true, server, "*.corp;  Pr?xy.*;172.2?.*;<LOCAL>;中文*"}
		table := a.compileRoutes(s)
		for _, host := range []string{"localhost", "::1", "127.0.0.1", "HOST", "x.CORP.", "pRoXy.test", "172.22.0.1", "中文.test", "other.invalid"} {
			for _, scheme := range []string{"http", "https"} {
				want, we := choose(s, host, scheme, 17891, 4567, 4568)
				got, ge := table.choose(host, scheme)
				if (we == nil) != (ge == nil) || routeKey(got) != routeKey(want) {
					t.Fatalf("route mismatch for %s %s", scheme, host)
				}
			}
		}
	}
}

func TestCompiledLoopbackBoundaries(t *testing.T) {
	r := (&app{}).compileRoutes(Settings{true, "127.0.0.1:7890", ""})
	for host, direct := range map[string]bool{"127.0.0.1": true, "127.255.1.2": true, "127.not.local": false, "::1": true, "::ffff:127.1.2.3": true, "::ffff:10.0.0.1": false, "2001:db8::1": false, "localhost.": true, "127.0.0.1.example": false} {
		u, e := r.choose(host, "https")
		if e != nil || (u == nil) != direct {
			t.Fatalf("incorrect loopback decision for %s", host)
		}
	}
}

func TestEmptyProxyMappingDoesNotGoDirect(t *testing.T) {
	for _, server := range []string{"http=proxy:80;https=", "https= ;socks=socks5://localhost:7891", "socks="} {
		r := (&app{}).compileRoutes(Settings{true, server, ""})
		if _, e := r.choose("remote.invalid", "https"); e == nil || r.validate() == nil {
			t.Fatal("empty mapping accepted")
		}
	}
}

func graceProxy(t *testing.T, label string) Settings {
	l := echoListener(t, func(c net.Conn) {
		reader := bufio.NewReader(c)
		req, e := http.ReadRequest(reader)
		if e != nil || req.Method != "CONNECT" {
			return
		}
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\n\r\n")
		for {
			if _, e := reader.ReadByte(); e != nil {
				return
			}
			if _, e := fmt.Fprint(c, label); e != nil {
				return
			}
		}
	})
	return Settings{true, l.Addr().String(), ""}
}

func graceFixture(t *testing.T, first Settings, seconds int) (*core, *httptest.Server) {
	root := t.TempDir()
	file := filepath.Join(root, "settings.json")
	data, _ := json.Marshal(first)
	if e := os.WriteFile(file, data, 0600); e != nil {
		t.Fatal(e)
	}
	a := &app{root: root, settingsFile: file, cfg: Config{Port: 17891, Idle: 5, LocalPortGrace: seconds}}
	c, e := newCore(a)
	if e != nil {
		t.Fatal(e)
	}
	// Freeze polling while the test drives the same update path explicitly.
	if e = os.Remove(file); e != nil {
		t.Fatal(e)
	}
	p := httptest.NewServer(c)
	t.Cleanup(func() { c.close(); p.Close() })
	return c, p
}

func assertGraceReply(t *testing.T, c net.Conn, r *bufio.Reader, label byte) {
	t.Helper()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, e := c.Write([]byte{'?'}); e != nil {
		t.Fatal(e)
	}
	if b, e := r.ReadByte(); e != nil || b != label {
		t.Fatalf("got %c, wanted %c: %v", b, label, e)
	}
}

func assertGraceClosed(t *testing.T, c net.Conn, r *bufio.Reader, limit time.Duration) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(limit))
	if _, e := r.ReadByte(); e == nil {
		t.Fatal("retired tunnel still returned data")
	} else if n, ok := e.(net.Error); ok && n.Timeout() {
		t.Fatal("tunnel not retired")
	}
}

func TestLocalPortGraceNewConnectionsAndExpiry(t *testing.T) {
	a, b := graceProxy(t, "a"), graceProxy(t, "b")
	c, p := graceFixture(t, a, 1)
	old, r := connectTest(t, p, "example.invalid:443")
	defer old.Close()
	assertGraceReply(t, old, r, 'a')
	start := time.Now()
	c.updateSettings(b)
	fresh, r2 := connectTest(t, p, "example.invalid:443")
	defer fresh.Close()
	assertGraceReply(t, fresh, r2, 'b')
	assertGraceReply(t, old, r, 'a')
	if c.statusSnapshot(1).GraceTunnels != 1 {
		t.Fatal("expected one retiring tunnel")
	}
	assertGraceClosed(t, old, r, 2*time.Second)
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("grace ended too soon")
	}
	assertGraceReply(t, fresh, r2, 'b')
	if c.statusSnapshot(1).GraceTunnels != 0 {
		t.Fatal("expired timer retained")
	}
}

func TestLocalPortGraceReturnAndSecondChange(t *testing.T) {
	a, b, d := graceProxy(t, "a"), graceProxy(t, "b"), graceProxy(t, "d")
	c, p := graceFixture(t, a, 1)
	old, r := connectTest(t, p, "example.invalid:443")
	defer old.Close()
	c.updateSettings(b)
	c.mu.Lock()
	var t1 *tunnel
	for t1 = range c.tunnels {
		break
	}
	timer := t1.grace
	c.mu.Unlock()
	c.updateSettings(d)
	c.mu.Lock()
	same := timer != nil && t1.grace == timer
	c.mu.Unlock()
	if !same {
		t.Fatal("additional switch reset deadline")
	}
	c.updateSettings(a)
	time.Sleep(1100 * time.Millisecond)
	assertGraceReply(t, old, r, 'a')
	c.updateSettings(b)
	c.updateSettings(Settings{})
	assertGraceClosed(t, old, r, time.Second)
}

func TestLocalPortGraceStrictBoundaries(t *testing.T) {
	a, b := graceProxy(t, "a"), graceProxy(t, "b")
	for _, tc := range []struct {
		name    string
		seconds int
		after   Settings
	}{
		{"default", 0, b}, {"disable", 60, Settings{}}, {"credentials", 60, Settings{true, "http://user:pass@" + b.Server, ""}},
		{"remote", 60, Settings{true, "proxy.invalid:90", ""}}, {"direct", 60, Settings{true, b.Server, "*.invalid"}},
		{"bypass edit", 60, Settings{true, b.Server, "other.example"}}, {"protocol", 60, Settings{true, "socks5://" + b.Server, ""}},
		{"invalid", 60, Settings{true, "https=", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, p := graceFixture(t, a, tc.seconds)
			old, r := connectTest(t, p, "example.invalid:443")
			defer old.Close()
			c.updateSettings(tc.after)
			assertGraceClosed(t, old, r, time.Second)
		})
	}
}

func TestLocalGraceConfig(t *testing.T) {
	root := t.TempDir()
	t.Setenv("AG_SYSTEM_PROXY_STATE_DIR", root)
	t.Setenv("AG_SYSTEM_PROXY_PORT", "")
	for _, n := range []int{-1, 0, 30, 300, 301} {
		data := fmt.Sprintf(`{"local_proxy_port_grace_seconds":%d}`, n)
		if e := os.WriteFile(filepath.Join(root, "config.json"), []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
		a, e := loadApp()
		if (e == nil) != (n >= 0 && n <= 300) || e == nil && a.cfg.LocalPortGrace != n {
			t.Fatalf("grace %d: %v", n, e)
		}
	}
}
