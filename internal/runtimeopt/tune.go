// Package runtimeopt provides opt-in OS thread pinning and Go GC/memory
// limit tuning helpers that always defer to explicit operator environment
// variables.
package runtimeopt

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// DefaultOffHeapGOGC is the default GC target percentage applied when
// OffHeapHeavy is true, MemoryLimitBytes is positive, and GOGC is unset.
const DefaultOffHeapGOGC = 400

const defaultGOGC = 100

// Config controls optional GC and soft memory-limit tuning.
// Explicit GOMEMLIMIT and GOGC environment variables always take precedence.
type Config struct {
	OffHeapHeavy     bool
	MemoryLimitBytes int64
	OffHeapGOGC      int
}

// Report records the runtime settings observed or applied by Tune.
type Report struct {
	AppliedMemoryLimit int64
	MemoryLimitSource  string
	AppliedGOGC        int
	GOGCSource         string
	AsyncPreemptOff    bool
}

// Tune applies optional GOMEMLIMIT and GOGC defaults without overriding
// explicit environment variables, and reports the effective settings along with
// whether GODEBUG enables asyncpreemptoff=1.
func Tune(cfg Config) Report {
	var rep Report

	if _, set := os.LookupEnv("GOMEMLIMIT"); set {
		rep.AppliedMemoryLimit = debug.SetMemoryLimit(-1)
		rep.MemoryLimitSource = "env"
	} else if cfg.MemoryLimitBytes > 0 {
		debug.SetMemoryLimit(cfg.MemoryLimitBytes)
		rep.AppliedMemoryLimit = cfg.MemoryLimitBytes
		rep.MemoryLimitSource = "config"
	} else {
		rep.AppliedMemoryLimit = debug.SetMemoryLimit(-1)
		rep.MemoryLimitSource = "default"
	}

	if raw, set := os.LookupEnv("GOGC"); set {
		rep.GOGCSource = "env"
		rep.AppliedGOGC = parseGOGC(raw)
	} else if cfg.OffHeapGOGC > 0 {
		debug.SetGCPercent(cfg.OffHeapGOGC)
		rep.AppliedGOGC = cfg.OffHeapGOGC
		rep.GOGCSource = "config"
	} else if cfg.OffHeapHeavy && cfg.MemoryLimitBytes > 0 {
		debug.SetGCPercent(DefaultOffHeapGOGC)
		rep.AppliedGOGC = DefaultOffHeapGOGC
		rep.GOGCSource = "offheap-default"
	} else {
		rep.AppliedGOGC = defaultGOGC
		rep.GOGCSource = "default"
	}

	rep.AsyncPreemptOff = parseAsyncPreemptOff(os.Getenv("GODEBUG"))
	return rep
}

func parseGOGC(raw string) int {
	trimmed := strings.TrimSpace(raw)
	if strings.EqualFold(trimmed, "off") {
		return -1
	}
	if v, err := strconv.Atoi(trimmed); err == nil {
		return v
	}
	return defaultGOGC
}

func parseAsyncPreemptOff(godebug string) bool {
	if godebug == "" {
		return false
	}
	off := false
	for part := range strings.SplitSeq(godebug, ",") {
		k, v, ok := strings.Cut(part, "=")
		if ok && k == "asyncpreemptoff" {
			off = v == "1"
		}
	}
	return off
}
