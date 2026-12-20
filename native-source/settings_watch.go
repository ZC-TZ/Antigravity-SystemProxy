//go:build windows

package main

import (
	"sync/atomic"
	"syscall"
	"time"
)

const (
	internetSettingsKey = `Software\Microsoft\Windows\CurrentVersion\Internet Settings`
	pollInterval        = 500 * time.Millisecond
	reconcileInterval   = 30 * time.Second
	settleInterval      = 35 * time.Millisecond
)

var (
	notifyKey         = advapi.NewProc("RegNotifyChangeKeyValue")
	createNotifyEvent = kernel.NewProc("CreateEventW")
	signalNotifyEvent = kernel.NewProc("SetEvent")
)

type settingsWatchStats struct {
	notifications                          atomic.Bool
	reads, errors, retryMS, notifyFailures atomic.Int64
}

type settingsWatchSnapshot struct {
	Notifications  bool  `json:"registry_notifications"`
	Reads          int64 `json:"refresh_reads"`
	Errors         int64 `json:"read_errors"`
	RetryMS        int64 `json:"retry_delay_ms"`
	NotifyFailures int64 `json:"notification_failures"`
}

func (w *settingsWatchStats) snapshot() settingsWatchSnapshot {
	return settingsWatchSnapshot{w.notifications.Load(), w.reads.Load(), w.errors.Load(), w.retryMS.Load(), w.notifyFailures.Load()}
}

// The event has only one outstanding registration. Register again before
// waking the reader so rapid writes cannot fall into a read/re-arm gap.
func registryEvents(path string, stop <-chan struct{}) <-chan struct{} {
	changes := make(chan struct{}, 1)
	go func() {
		defer close(changes)
		var key syscall.Handle
		if syscall.RegOpenKeyEx(syscall.HKEY_CURRENT_USER, wide(path), 0, syscall.KEY_NOTIFY, &key) != nil {
			return
		}
		event, _, _ := createNotifyEvent.Call(0, 0, 0, 0)
		if event == 0 {
			syscall.RegCloseKey(key)
			return
		}
		defer syscall.CloseHandle(syscall.Handle(event))
		defer syscall.RegCloseKey(key)
		done, joined := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(joined)
			select {
			case <-stop:
				signalNotifyEvent.Call(event)
			case <-done:
			}
		}()
		defer func() { close(done); <-joined }()
		const lastSetThreadAgnostic = 0x00000004 | 0x10000000
		for {
			code, _, _ := notifyKey.Call(uintptr(key), 0, lastSetThreadAgnostic, event, 1)
			if code != 0 {
				return
			}
			// The first wake also catches changes since the initial read.
			select {
			case changes <- struct{}{}:
			default:
			}
			result, err := syscall.WaitForSingleObject(syscall.Handle(event), syscall.INFINITE)
			if err != nil || result != syscall.WAIT_OBJECT_0 {
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	return changes
}

func readRetryDelay(previous time.Duration) time.Duration {
	return min(30*time.Second, max(time.Second, previous*2))
}

func (c *core) watch() {
	var subscribe func() <-chan struct{}
	if c.a.settingsFile == "" {
		subscribe = func() <-chan struct{} { return registryEvents(internetSettingsKey, c.stop) }
	}
	monitorSettings(c.stop, &c.watchStats, subscribe, c.a.settings, c.updateSettings)
}

func monitorSettings(stop <-chan struct{}, stats *settingsWatchStats, subscribe func() <-chan struct{}, read func() (Settings, error), apply func(Settings)) {
	var events <-chan struct{}
	var retry time.Duration
	var renew time.Time
	if subscribe != nil {
		events = subscribe()
	}
	timer := time.NewTimer(pollInterval)
	defer timer.Stop()
	settling := false
	for {
		select {
		case <-stop:
			return
		case _, ok := <-events:
			if !ok {
				events = nil
				stats.notifications.Store(false)
				stats.notifyFailures.Add(1)
				renew = time.Now().Add(reconcileInterval)
			} else {
				stats.notifications.Store(true)
			}
			// Bound the delay even if another app continuously writes the key.
			if !settling {
				timer.Reset(settleInterval)
				settling = true
			}
		case <-timer.C:
			settling = false
			if events == nil && subscribe != nil && !time.Now().Before(renew) {
				events = subscribe()
			}
			stats.reads.Add(1)
			s, err := read()
			if err != nil {
				stats.errors.Add(1)
				retry = readRetryDelay(retry)
				stats.retryMS.Store(retry.Milliseconds())
				timer.Reset(retry)
				continue
			}
			retry = 0
			stats.retryMS.Store(0)
			apply(s)
			if events != nil {
				timer.Reset(reconcileInterval)
			} else {
				timer.Reset(pollInterval)
			}
		}
	}
}
