//go:build windows

package main

import (
	"strconv"
	"strings"
	"time"
)

// Only comparable stable releases permit an automatic move. Unknown versions,
// prereleases and equal versions must never be ordered by filename or mtime.
func stableApplicationVersion(value string) ([]uint64, bool) {
	parts := strings.Split(value, ".")
	if len(parts) < 3 || len(parts) > 4 {
		return nil, false
	}
	result := make([]uint64, 4)
	for i, part := range parts {
		if part == "" || strings.Trim(part, "0123456789") != "" {
			return nil, false
		}
		v, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return nil, false
		}
		result[i] = v
	}
	return result, true
}

func newerApplicationVersion(candidate, current string) bool {
	a, ok := stableApplicationVersion(candidate)
	b, otherOK := stableApplicationVersion(current)
	if !ok || !otherOK {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

// An existing configured installation is replaced only when registration has
// moved away from it to exactly one valid, strictly newer package. Two registered
// copies indicate a deliberate parallel install, not evidence of an update.
func applicationSuccessor(current string, paths []string, inspect func(string) (string, bool)) (string, string) {
	current = canonical(current)
	version, valid := inspect(current)
	if !valid {
		return "", "configured_package_unverified"
	}
	unique := map[string]string{}
	for _, path := range paths {
		path = canonical(path)
		if strings.EqualFold(path, current) {
			return "", "configured_installation_still_registered"
		}
		if _, ok := inspect(path); ok {
			unique[strings.ToLower(path)] = path
		}
	}
	if len(unique) != 1 {
		return "", "no_unique_registered_successor"
	}
	for _, path := range unique {
		candidateVersion, ok := inspect(path)
		if ok && newerApplicationVersion(candidateVersion, version) {
			return path, "unique_newer_registered_package"
		}
	}
	return "", "successor_version_not_newer_or_unknown"
}

// Called once per explicit launch under the installation mutex, never per
// request. Revalidate both registration and package metadata after a short
// settling period; a running/unknown old process prevents migration.
func (a *app) refreshExistingApplication(candidates func() []string, inspect func(string) (string, bool), present func(string) (bool, error)) error {
	path, _ := applicationSuccessor(a.cfg.Application, candidates(), inspect)
	if path == "" {
		return nil
	}
	if alive, err := present(canonical(a.cfg.Application)); alive || err != nil {
		return nil
	}
	time.Sleep(200 * time.Millisecond)
	confirmed, _ := applicationSuccessor(a.cfg.Application, candidates(), inspect)
	if !strings.EqualFold(path, confirmed) {
		return nil
	}
	if alive, err := present(canonical(a.cfg.Application)); alive || err != nil {
		return nil
	}
	return a.persistApplicationReplacement(path)
}
