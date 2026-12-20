//go:build windows

package main

import (
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"unsafe"
)

type nativeInstance struct {
	PID         int  `json:"pid"`
	Available   bool `json:"command_line_available"`
	Expected    bool `json:"expected_proxy_argument_present"`
	Override    bool `json:"proxy_override"`
	Environment bool `json:"proxy_environment_verified"`
}
type nativeReport struct {
	Instances   []nativeInstance `json:"instances"`
	Agents      int              `json:"agents"`
	Parent      int              `json:"parent"`
	Matched     int              `json:"matching_connections"`
	Bridge      int              `json:"bridge_connections"`
	External    int              `json:"other_external"`
	TCP         bool             `json:"tcp_query_ok"`
	Observation string           `json:"observation"`
}

// Never resolve a proxy hostname or contact a third party to make this decision.
func (a *app) nativeEndpoint(s Settings) (string, int) {
	if a.settingsFile != "" || !s.Enabled {
		return "", 0
	}
	r := a.compileRoutes(s)
	u := r.https
	if r.validate() != nil || u == nil || u.User != nil || routeKey(u) != routeKey(r.http) || r.matches("oauth2.googleapis.com", "https") || r.matches("cloudcode-pa.googleapis.com", "https") {
		return "", 0
	}
	ip, e := netip.ParseAddr(u.Hostname())
	if e != nil || !ip.Unmap().IsLoopback() {
		return "", 0
	}
	port, _ := strconv.Atoi(u.Port())
	return ip.Unmap().String(), port
}
func (r nativeReport) classify(ok, eligible, gateway bool) string {
	switch {
	case !ok || !r.TCP:
		return "unavailable_or_changed"
	case gateway:
		return "gateway_present"
	case r.Bridge != 0:
		return "bridge_observed"
	case !eligible:
		return "no_comparable_endpoint"
	case r.Agents != 1 || r.Parent <= 0:
		return "no_unique_agent"
	case r.External > 0:
		return "other_external_connections"
	}
	found := false
	for _, p := range r.Instances {
		if !p.Available || p.Expected || p.Override {
			return "argument_or_unknown"
		}
		found = found || p.PID == r.Parent
	}
	if !found || r.Matched == 0 {
		return "unconfirmed"
	}
	return "system_endpoint_observed"
}

// Only bring an existing verified window to the foreground. Never start a new
// application without the requested bridge on the strength of a past sample.
func (a *app) reuseNativeWindow() bool {
	if !a.cfg.ReuseNative || gatewayConfigured() || a.followerRunning() || a.healthy() {
		return false
	}
	if running, e := applicationPresent(canonical(a.cfg.Application)); e != nil || !running {
		return false
	}
	before, err := a.settings()
	if _, port := a.nativeEndpoint(before); err != nil || port == 0 {
		return false
	}
	report, ok := a.inspectNative()
	if !ok || report.Observation != "system_endpoint_observed" {
		return false
	}
	p, e := openProcessAccess(report.Parent, 0x00101000)
	if e != nil {
		return false
	}
	defer p.close()
	if !strings.EqualFold(canonical(p.image), canonical(a.cfg.Application)) || !p.alive() {
		return false
	}
	after, e := a.settings()
	if e != nil || before != after {
		return false
	}
	return focusNativeWindow(p)
}

func focusNativeWindow(p *process) bool {
	window := visibleNativeWindow(p.pid)
	if window == 0 || !p.alive() {
		return false
	}
	if minimized, _, _ := user32.NewProc("IsIconic").Call(window); minimized != 0 {
		user32.NewProc("ShowWindowAsync").Call(window, 9)
	}
	result, _, _ := user32.NewProc("SetForegroundWindow").Call(window)
	return result != 0
}

var user32 = syscall.NewLazyDLL("user32.dll")

func visibleNativeWindow(pid int) uintptr {
	var window uintptr
	user32.NewProc("EnumWindows").Call(nativeWindowCallback, uintptr(unsafe.Pointer(&windowSelection{pid: uint32(pid), handle: &window})))
	return window
}

type windowSelection struct {
	pid    uint32
	handle *uintptr
}

var nativeWindowCallback = syscall.NewCallback(func(hwnd uintptr, selection *windowSelection) uintptr {
	var owner uint32
	user32.NewProc("GetWindowThreadProcessId").Call(hwnd, uintptr(unsafe.Pointer(&owner)))
	if owner == selection.pid {
		visible, _, _ := user32.NewProc("IsWindowVisible").Call(hwnd)
		parent, _, _ := user32.NewProc("GetWindow").Call(hwnd, 4)
		if visible != 0 && parent == 0 {
			*selection.handle = hwnd
			return 0
		}
	}
	return 1
})
