//go:build windows

package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNativeBypassScopesAndLiterals(t *testing.T) {
	a := &app{cfg: Config{Port: 17891}}
	s := Settings{Enabled: true, Server: "127.0.0.1:7890", Bypass: "10.*;172.16.0.0/12;2001:db8::/32;HTTPS://*.test;http://192.168.*.*;bad://*;1.2.3.4/33;http://<local>"}
	table := a.compileRoutes(s)
	for _, tc := range []struct {
		host, scheme string
		direct       bool
	}{
		{"10.1.2.3", "https", true}, {"10.example.org", "https", false},
		{"172.31.255.255", "http", true}, {"172.32.0.0", "http", false}, {"::ffff:172.16.1.1", "https", true},
		{"2001:db8::1", "https", true}, {"2001:db9::1", "https", false},
		{"a.TeST.", "http", false}, {"a.TeST.", "https", true}, {"192.168.1.2", "http", true}, {"192.168.1.2", "https", false},
		{"1.2.3.4", "http", false}, {"internal", "https", false}, {"internal", "http", true},
		{"Internal.LOCALHOST.", "https", true}, {"notlocalhost", "https", false}, {"localhost.invalid", "https", false},
		{"127.1.2.3", "https", true}, {"::ffff:127.0.0.1", "https", true},
	} {
		got, err := table.choose(tc.host, tc.scheme)
		one, otherErr := choose(s, tc.host, tc.scheme, a.cfg.Port)
		if err != nil || otherErr != nil || (got == nil) != tc.direct || routeKey(got) != routeKey(one) {
			t.Errorf("%+v: %v %v %v %v", tc, got, err, one, otherErr)
		}
	}
	c := &core{a: a}
	for _, host := range []string{"app.LOCALHOST.", "127.0.0.1.", "::ffff:127.0.0.1"} {
		addr := net.JoinHostPort(host, "17891")
		if _, err := parseUpstream(addr, "https", 17891); err == nil || !c.selfTarget(&http.Request{Method: http.MethodConnect, Host: addr}) {
			t.Errorf("loop accepted: %v", addr)
		}
	}
}

func TestNativeObservationBoundaries(t *testing.T) {
	for version, want := range map[string]string{
		"2.40.1": "windows_port_switch_and_isolated_oauth", "2.41.1": "isolated_oauth",
		"2.41.10": "unverified", "2.41.1-beta": "unverified", "": "unverified",
	} {
		if nativeProxyObservation(version) != want {
			t.Fatalf("wrong scope for %q", version)
		}
	}
}

func TestGatewaySignalPreservesAndRedacts(t *testing.T) {
	const name = "AGY_LLM_GATEWAY_PROXY_URL"
	const value = "https://private-gateway.example.org/test-secret"
	t.Setenv(name, "   ")
	if gatewayConfigured() {
		t.Fatal("blank gateway")
	}
	t.Setenv(name, value)
	if !gatewayConfigured() || !slices.Contains(proxyEnvironment([]string{name + "=" + value}, 17891), name+"="+value) {
		t.Fatal("gateway not preserved")
	}
	c, _, _ := fixture(t, Settings{})
	b, err := json.Marshal(c.statusSnapshot(0))
	if err != nil || !strings.Contains(string(b), `"gateway_proxy_env_present":true`) || strings.Contains(string(b), "private-gateway") || strings.Contains(string(b), "test-secret") {
		t.Fatal("invalid gateway diagnostics")
	}
}

func TestConnectWaitSnapshot(t *testing.T) {
	c, p, _ := fixture(t, Settings{})
	listener := echoListener(t, func(conn net.Conn) { io.Copy(conn, conn) })
	client, reader := connectTest(t, p, listener.Addr().String())
	defer client.Close()
	time.Sleep(20 * time.Millisecond)
	if s := c.statusSnapshot(0).TunnelWait; s.WaitingForFirst != 1 || s.OldestFirstMS <= 0 || s.LongestSilentMS != 0 {
		t.Fatal(s)
	}
	for i := 0; i < 2; i++ {
		if _, err := client.Write([]byte{'x'}); err != nil {
			t.Fatal(err)
		}
		if b, err := reader.ReadByte(); err != nil || b != 'x' {
			t.Fatal(b, err)
		}
		time.Sleep(20 * time.Millisecond)
		if s := c.statusSnapshot(0).TunnelWait; s.WaitingForFirst != 0 || s.OldestFirstMS != 0 || s.LongestSilentMS <= 0 {
			t.Fatal(s)
		}
		if c.metrics.firstTunnelRead.count.Load() != 1 {
			t.Fatal("expected one first read")
		}
	}
}
