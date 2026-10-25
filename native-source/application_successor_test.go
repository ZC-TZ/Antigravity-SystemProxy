//go:build windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestApplicationVersionOrdering(t *testing.T) {
	for _, item := range []struct {
		next, old string
		want      bool
	}{
		{"2.26.0", "2.25.0", true}, {"2.10.0", "2.9.0", true},
		{"2.26.0.1", "2.26.0", true}, {"2.26.0.0", "2.26.0", false},
		{"2.24.9", "2.25.0", false}, {"2.26.0-beta", "2.25.0", false},
		{"2.26.0", "unknown", false}, {"2.26", "2.25.0", false},
		{"2.4294967296.0", "2.25.0", false}, {"2.+26.0", "2.25.0", false},
	} {
		if got := newerApplicationVersion(item.next, item.old); got != item.want {
			t.Fatal(item, got)
		}
	}
}

func TestExistingApplicationSuccessorSelection(t *testing.T) {
	old := filepath.Join(t.TempDir(), "old", "Antigravity.exe")
	next := filepath.Join(t.TempDir(), "new", "Antigravity.exe")
	other := filepath.Join(t.TempDir(), "other", "Antigravity.exe")
	for _, item := range []struct {
		name, version string
		paths         []string
		want          bool
	}{
		{"moved registration", "2.26.0", []string{next, next}, true},
		{"parallel installations", "2.26.0", []string{next, old}, false},
		{"ambiguous newer copies", "2.26.0", []string{next, other}, false},
		{"downgrade", "2.24.0", []string{next}, false},
		{"equal", "2.25.0", []string{next}, false},
		{"prerelease", "2.26.0-beta", []string{next}, false},
		{"no registration", "2.26.0", nil, false},
	} {
		t.Run(item.name, func(t *testing.T) {
			inspect := func(path string) (string, bool) {
				if path == old {
					return "2.25.0", true
				}
				return item.version, true
			}
			got, _ := applicationSuccessor(old, item.paths, inspect)
			if (got != "") != item.want || (item.want && !strings.EqualFold(got, next)) {
				t.Fatal(got)
			}
		})
	}
}

func TestExistingApplicationMigrationGuards(t *testing.T) {
	for _, mode := range []string{"success", "running", "unknown_process", "registration_changed", "package_changed", "concurrent_config"} {
		t.Run(mode, func(t *testing.T) {
			a := applicationRecoveryTestApp(t)
			old := a.cfg.Application
			next := filepath.Join(a.root, "new", "Antigravity.exe")
			os.MkdirAll(filepath.Dir(old), 0700)
			os.WriteFile(old, []byte("old remains on disk"), 0600)
			calls := 0
			paths := func() []string {
				calls++
				if calls > 1 && mode == "registration_changed" {
					return []string{old, next}
				}
				if calls > 1 && mode == "concurrent_config" {
					os.WriteFile(filepath.Join(a.root, "config.json"), []byte(`{"application":"changed"}`), 0600)
				}
				return []string{next}
			}
			inspect := func(path string) (string, bool) {
				if path == old {
					return "2.25.0", true
				}
				if calls > 1 && mode == "package_changed" {
					return "", false
				}
				return "2.26.0", true
			}
			present := func(string) (bool, error) {
				if mode == "unknown_process" {
					return false, errors.New("unavailable")
				}
				return mode == "running", nil
			}
			err := a.refreshExistingApplication(paths, inspect, present)
			if (err != nil) != (mode == "concurrent_config") {
				t.Fatal(err)
			}
			if (a.cfg.Application != old) != (mode == "success") {
				t.Fatal(a.cfg.Application)
			}
			if _, err := os.Stat(old); err != nil {
				t.Fatal("old file modified", err)
			}
			if mode == "success" {
				data, _ := os.ReadFile(filepath.Join(a.root, "config.json"))
				if !strings.Contains(string(data), "unknown_future_setting") {
					t.Fatal("settings lost")
				}
			}
		})
	}
}

func TestExistingApplicationMigrationWithRealPackages(t *testing.T) {
	a := applicationRecoveryTestApp(t)
	old := a.cfg.Application
	next := filepath.Join(a.root, "new", "Antigravity.exe")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	image, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	for path, version := range map[string]string{old: "2.25.0", next: "2.26.0"} {
		if err := os.MkdirAll(filepath.Join(filepath.Dir(path), "resources"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, image, 0600); err != nil {
			t.Fatal(err)
		}
		writeTestApplicationArchive(t, filepath.Join(filepath.Dir(path), "resources", "app.asar"),
			`{"name":"antigravity","productName":"Antigravity","version":"`+version+`"}`, "0")
	}
	if version, ok := applicationPackageVersion(next); !ok || version != "2.26.0" {
		t.Fatal(version, ok)
	}
	if err := a.refreshExistingApplication(func() []string { return []string{next} }, applicationPackageVersion, applicationPresent); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(a.cfg.Application, next) {
		t.Fatal("old installation selected", a.cfg.Application)
	}
	if _, err := os.Stat(old); err != nil {
		t.Fatal("old executable modified", err)
	}
}
