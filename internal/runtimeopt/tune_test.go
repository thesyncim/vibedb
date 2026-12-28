package runtimeopt

import (
	"os"
	"runtime"
	"runtime/debug"
	"testing"
)

func restoreRuntimeTuning(t *testing.T) {
	t.Helper()
	prevLimit := debug.SetMemoryLimit(-1)
	prevGOGC := debug.SetGCPercent(100)
	debug.SetGCPercent(prevGOGC)
	t.Cleanup(func() {
		debug.SetMemoryLimit(prevLimit)
		debug.SetGCPercent(prevGOGC)
	})
}

func unsetEnvForTest(t *testing.T, key string) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("Unsetenv(%s): %v", key, err)
	}
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(key, prev)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}

func TestTuneConfigDefaultsAndOverrides(t *testing.T) {
	restoreRuntimeTuning(t)
	unsetEnvForTest(t, "GOMEMLIMIT")
	unsetEnvForTest(t, "GOGC")
	unsetEnvForTest(t, "GODEBUG")

	// Zero config leaves runtime limits unchanged.
	beforeLimit := debug.SetMemoryLimit(-1)
	rep := Tune(Config{})
	if rep.MemoryLimitSource != "default" || rep.AppliedMemoryLimit != beforeLimit {
		t.Fatalf("zero config memory report = %+v, want default %d", rep, beforeLimit)
	}
	if rep.GOGCSource != "default" || rep.AppliedGOGC != defaultGOGC {
		t.Fatalf("zero config GOGC report = %+v, want default %d", rep, defaultGOGC)
	}
	if rep.AsyncPreemptOff {
		t.Fatal("AsyncPreemptOff = true, want false")
	}

	// OffHeapHeavy + MemoryLimitBytes applies memory limit and default off-heap GOGC.
	const wantLimit = int64(512 << 20)
	rep = Tune(Config{OffHeapHeavy: true, MemoryLimitBytes: wantLimit})
	if rep.MemoryLimitSource != "config" || rep.AppliedMemoryLimit != wantLimit {
		t.Fatalf("off-heap memory report = %+v, want config %d", rep, wantLimit)
	}
	if got := debug.SetMemoryLimit(-1); got != wantLimit {
		t.Fatalf("runtime memory limit = %d, want %d", got, wantLimit)
	}
	if rep.GOGCSource != "offheap-default" || rep.AppliedGOGC != DefaultOffHeapGOGC {
		t.Fatalf("off-heap GOGC report = %+v, want offheap-default %d", rep, DefaultOffHeapGOGC)
	}

	// Explicit OffHeapGOGC overrides DefaultOffHeapGOGC.
	rep = Tune(Config{OffHeapGOGC: 250})
	if rep.GOGCSource != "config" || rep.AppliedGOGC != 250 {
		t.Fatalf("explicit OffHeapGOGC report = %+v, want config 250", rep)
	}
}

func TestTuneEnvPrecedence(t *testing.T) {
	restoreRuntimeTuning(t)
	const sentinelLimit = int64(256 << 20)
	debug.SetMemoryLimit(sentinelLimit)
	debug.SetGCPercent(120)

	t.Setenv("GOMEMLIMIT", "1GiB")
	t.Setenv("GOGC", "75")
	t.Setenv("GODEBUG", "gctrace=1,asyncpreemptoff=1")

	rep := Tune(Config{
		OffHeapHeavy:     true,
		MemoryLimitBytes: 1024 << 20,
		OffHeapGOGC:      500,
	})
	if rep.MemoryLimitSource != "env" || rep.AppliedMemoryLimit != sentinelLimit {
		t.Fatalf("env GOMEMLIMIT report = %+v, want env %d", rep, sentinelLimit)
	}
	if got := debug.SetMemoryLimit(-1); got != sentinelLimit {
		t.Fatalf("Tune overrode runtime memory limit: got %d, want %d", got, sentinelLimit)
	}
	if rep.GOGCSource != "env" || rep.AppliedGOGC != 75 {
		t.Fatalf("env GOGC report = %+v, want env 75", rep)
	}
	if got := debug.SetGCPercent(100); got != 120 {
		debug.SetGCPercent(got)
		t.Fatalf("Tune overrode runtime GOGC: got %d, want 120", got)
	} else {
		debug.SetGCPercent(got)
	}
	if !rep.AsyncPreemptOff {
		t.Fatal("AsyncPreemptOff = false, want true")
	}

	t.Setenv("GOGC", "off")
	rep = Tune(Config{OffHeapGOGC: 300})
	if rep.GOGCSource != "env" || rep.AppliedGOGC != -1 {
		t.Fatalf("GOGC=off report = %+v, want env -1", rep)
	}
}

func TestParseAsyncPreemptOff(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"", false},
		{"gctrace=1", false},
		{"asyncpreemptoff=0", false},
		{"asyncpreemptoff=1", true},
		{"gctrace=1,asyncpreemptoff=1,madvdontneed=1", true},
		{"asyncpreemptoff=1,asyncpreemptoff=0", false},
		{"asyncpreemptoff=0,asyncpreemptoff=1", true},
		{"xasyncpreemptoff=1", false},
	}
	for _, tc := range cases {
		if got := parseAsyncPreemptOff(tc.in); got != tc.want {
			t.Errorf("parseAsyncPreemptOff(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestPinCoreUnlockIdempotent(t *testing.T) {
	unlock, pinned, err := PinCore(0)
	if unlock == nil {
		t.Fatal("PinCore returned nil unlock func")
	}
	defer func() {
		unlock()
		unlock()
	}()
	if runtime.GOOS == "linux" {
		if err != nil && pinned {
			t.Fatalf("contradictory result: pinned=%v err=%v", pinned, err)
		}
		if err != nil {
			t.Logf("SchedSetaffinity restricted in this environment: %v", err)
		}
	} else {
		if pinned || err != nil {
			t.Fatalf("non-linux PinCore = (pinned=%v, err=%v), want (false, nil)", pinned, err)
		}
	}
}
