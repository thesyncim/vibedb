package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeCgroupFiles(t *testing.T, dir, cpuStat, cpuPressure, ioPressure string) {
	t.Helper()
	for _, f := range []struct {
		name    string
		content string
	}{
		{"cpu.stat", cpuStat},
		{"cpu.pressure", cpuPressure},
		{"io.pressure", ioPressure},
	} {
		if f.content == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, f.name), []byte(f.content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHostContentionMarksThrottledTrialContended(t *testing.T) {
	dir := t.TempDir()
	writeCgroupFiles(t, dir,
		"usage_usec 100\nnr_periods 10\nnr_throttled 2\nthrottled_usec 5000\n",
		"some avg10=0.00 avg60=0.00 avg300=0.00 total=100\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=50\n",
		"some avg10=0.00 avg60=0.00 avg300=0.00 total=1000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=700\n")
	before := readHostContention(dir)
	writeCgroupFiles(t, dir,
		"usage_usec 900\nnr_periods 40\nnr_throttled 7\nthrottled_usec 125000\n",
		"some avg10=1.00 avg60=0.00 avg300=0.00 total=400\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=90\n",
		"some avg10=9.00 avg60=0.00 avg300=0.00 total=9000\nfull avg10=4.00 avg60=0.00 avg300=0.00 total=4700\n")
	got := hostContentionDelta(before, readHostContention(dir))
	if got.Source != "cgroup_v2" || !got.Contended || got.CPUThrottledPeriods != 5 || got.CPUThrottledUsec != 120000 ||
		got.CPUPressureSomeUsec == nil || *got.CPUPressureSomeUsec != 300 ||
		got.IOPressureSomeUsec == nil || *got.IOPressureSomeUsec != 8000 ||
		got.IOPressureFullUsec == nil || *got.IOPressureFullUsec != 4000 {
		t.Fatalf("contention = %+v", got)
	}
	if s := got.summary(); s != "contended=true cpu_throttled_ms=120.0" {
		t.Fatalf("summary = %q", s)
	}
}

func TestHostContentionUnthrottledTrialIsNotContended(t *testing.T) {
	dir := t.TempDir()
	writeCgroupFiles(t, dir, "nr_throttled 3\nthrottled_usec 10\n", "", "")
	sample := readHostContention(dir)
	got := hostContentionDelta(sample, sample)
	if got.Source != "cgroup_v2" || got.Contended || got.CPUPressureSomeUsec != nil || got.IOPressureSomeUsec != nil {
		t.Fatalf("contention = %+v", got)
	}
}

func TestHostContentionWithoutCgroupIsUnavailable(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	got := hostContentionDelta(readHostContention(missing), readHostContention(missing))
	if got.Source != "unavailable" || got.Unavailable == "" || got.Contended {
		t.Fatalf("contention = %+v", got)
	}
	if s := got.summary(); s != "host_contention=unavailable" {
		t.Fatalf("summary = %q", s)
	}
}

func TestParseCPUStatRequiresThrottlingCounters(t *testing.T) {
	if _, _, err := parseCPUStatThrottling("usage_usec 1\n"); err == nil {
		t.Fatal("cpu.stat without throttling counters was accepted")
	}
	if _, _, err := parseCPUStatThrottling("nr_throttled x\nthrottled_usec 1\n"); err == nil {
		t.Fatal("malformed cpu.stat was accepted")
	}
}
