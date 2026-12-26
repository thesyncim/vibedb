// Package cmdutil holds small shared helpers for the competitive benchmark commands.
package cmdutil

import (
	"fmt"
	"os/exec"
	"runtime/debug"
	"strings"
)

type automaticCheckpointReporter interface {
	AutomaticCheckpoints() uint64
}

// AutomaticCheckpointCount returns engine's reported automatic checkpoint count,
// or zero if it does not expose one.
func AutomaticCheckpointCount(engine any) uint64 {
	reporter, ok := engine.(automaticCheckpointReporter)
	if !ok {
		return 0
	}
	return reporter.AutomaticCheckpoints()
}

// EnvironmentWith applies deterministic overrides without leaving duplicate
// keys whose first/last-wins behavior can vary between child runtimes.
func EnvironmentWith(base []string, overrides ...string) []string {
	keys := make(map[string]struct{}, len(overrides))
	for _, override := range overrides {
		key, _, _ := strings.Cut(override, "=")
		keys[key] = struct{}{}
	}
	env := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		key, _, _ := strings.Cut(entry, "=")
		if _, replaced := keys[key]; !replaced {
			env = append(env, entry)
		}
	}
	return append(env, overrides...)
}

// Percentile returns the nearest-rank numerator/denominator percentile of sorted.
func Percentile(sorted []int64, numerator, denominator int) int64 {
	index := (len(sorted)*numerator+denominator-1)/denominator - 1
	if index < 0 {
		index = 0
	}
	return sorted[index]
}

// VCSProvenance returns the current VCS revision and dirty flag from Go build
// info, falling back to git when build info lacks them.
func VCSProvenance() (revision, modified string) {
	revision, modified = "unknown", "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				if setting.Value != "" {
					revision = setting.Value
				}
			case "vcs.modified":
				if setting.Value != "" {
					modified = setting.Value
				}
			}
		}
	}
	if revision == "unknown" {
		if out, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
			revision = strings.TrimSpace(string(out))
		}
	}
	if modified == "unknown" {
		if out, err := exec.Command(
			"git", "status", "--porcelain", "--untracked-files=no",
		).Output(); err == nil {
			modified = fmt.Sprintf("%t", strings.TrimSpace(string(out)) != "")
		}
	}
	return revision, modified
}
