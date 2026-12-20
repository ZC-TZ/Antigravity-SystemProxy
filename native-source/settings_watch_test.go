//go:build windows

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestRegistryEventsRapidChangesAndRelease(t *testing.T) {
	name := fmt.Sprintf(`Software\AntigravitySystemProxy-WatchTest-%d-%d`, os.Getpid(), time.Now().UnixNano())
	var key syscall.Handle
	status, _, _ := advapi.NewProc("RegCreateKeyExW").Call(uintptr(syscall.HKEY_CURRENT_USER), uintptr(unsafe.Pointer(wide(name))), 0, 0, 0, 0xf003f, 0, uintptr(unsafe.Pointer(&key)), 0)
	if status != 0 {
		t.Fatal(status)
	}
	defer func() {
		syscall.RegCloseKey(key)
		advapi.NewProc("RegDeleteKeyW").Call(uintptr(syscall.HKEY_CURRENT_USER), uintptr(unsafe.Pointer(wide(name))))
	}()
	stop := make(chan struct{})
	closed := false
	defer func() {
		if !closed {
			close(stop)
		}
	}()
	var events <-chan struct{}
	subscribed := make(chan struct{})
	var stats settingsWatchStats
	got := make(chan Settings, 32)
	done := make(chan struct{})
	read := func() (Settings, error) {
		var value uint32
		size := uint32(4)
		result, _, _ := regGet.Call(uintptr(key), 0, uintptr(unsafe.Pointer(wide("Example"))), 0x10, 0, uintptr(unsafe.Pointer(&value)), uintptr(unsafe.Pointer(&size)))
		if result != 0 && result != 2 {
			return Settings{}, syscall.Errno(result)
		}
		return Settings{Server: fmt.Sprint(value)}, nil
	}
	go func() {
		defer close(done)
		monitorSettings(stop, &stats, func() <-chan struct{} {
			events = registryEvents(name, stop)
			close(subscribed)
			return events
		}, read, func(s Settings) { got <- s })
	}()
	<-subscribed
	expect := func(n uint32) {
		t.Helper()
		timeout := time.After(2 * time.Second)
		for {
			select {
			case s := <-got:
				if s.Server == fmt.Sprint(n) {
					return
				}
			case <-timeout:
				t.Fatalf("no refresh for %d: %+v", n, stats.snapshot())
			}
		}
	}
	expect(0)
	if !stats.notifications.Load() {
		t.Fatal("no subscription")
	}
	set := advapi.NewProc("RegSetValueExW")
	for round := uint32(0); round < 5; round++ {
		start := time.Now()
		for i := uint32(1); i <= 10; i++ {
			val := 10*round + i
			code, _, _ := set.Call(uintptr(key), uintptr(unsafe.Pointer(wide("Example"))), 0, 4, uintptr(unsafe.Pointer(&val)), 4)
			if code != 0 {
				t.Fatal(code)
			}
		}
		expect(10 * (round + 1))
		t.Log("burst to latest value:", time.Since(start))
	}
	close(stop)
	closed = true
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("monitor stuck")
	}
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("registry wait or handles retained")
		}
	}
}

func TestSettingsRetryAndEventRecovery(t *testing.T) {
	var d time.Duration
	for _, n := range []time.Duration{1, 2, 4, 8, 16, 30, 30, 30} {
		d = readRetryDelay(d)
		if d != n*time.Second {
			t.Fatal(d)
		}
	}
	changes := make(chan struct{}, 1)
	stop := make(chan struct{})
	defer close(stop)
	var stats settingsWatchStats
	applied := make(chan Settings, 2)
	calls := 0
	go monitorSettings(stop, &stats, func() <-chan struct{} { return changes }, func() (Settings, error) {
		calls++
		if calls == 1 {
			return Settings{}, errors.New("simulated read error")
		}
		return Settings{Enabled: true, Server: "recovered"}, nil
	}, func(s Settings) { applied <- s })
	changes <- struct{}{}
	deadline := time.Now().Add(time.Second)
	for stats.retryMS.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if stats.retryMS.Load() != 1000 {
		t.Fatal(stats.snapshot())
	}
	changes <- struct{}{}
	select {
	case s := <-applied:
		if s.Server != "recovered" || stats.errors.Load() != 1 || stats.retryMS.Load() != 0 {
			t.Fatal(s, stats.snapshot())
		}
	case <-time.After(800 * time.Millisecond):
		t.Fatal("notification did not interrupt retry")
	}
}

func TestSettingsNotificationFallback(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop)
	var stats settingsWatchStats
	ticks := make(chan struct{}, 3)
	go monitorSettings(stop, &stats, func() <-chan struct{} {
		return registryEvents(fmt.Sprintf(`Software\AntigravitySystemProxy-Missing-%d`, os.Getpid()), stop)
	}, func() (Settings, error) { return Settings{}, nil }, func(Settings) { ticks <- struct{}{} })
	for i := 0; i < 2; i++ {
		select {
		case <-ticks:
		case <-time.After(2 * time.Second):
			t.Fatal("fallback poll missing")
		}
	}
	if stats.notifications.Load() || stats.notifyFailures.Load() != 1 {
		t.Fatal(stats.snapshot())
	}
}
