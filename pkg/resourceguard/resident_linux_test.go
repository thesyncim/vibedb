//go:build linux

package resourceguard

import (
	"os"
	"testing"
	"time"
)

func TestLiveResidentAnonWithinVmRSS(t *testing.T) {
	g := New(Options{MaxMemoryBytes: 1 << 50, SampleInterval: time.Hour})
	snap := g.Snapshot()
	if snap.MemorySource != MemorySourceResidentAnon {
		t.Fatalf("live source = %v, want rss_anon", snap.MemorySource)
	}
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	rss, ok := parseProcStatusBytes(status, "VmRSS")
	if !ok {
		t.Fatal("VmRSS missing")
	}
	if snap.MemoryBytes == 0 || snap.MemoryBytes > rss {
		t.Fatalf("RssAnon sample %d, VmRSS %d: want 0 < sample <= VmRSS", snap.MemoryBytes, rss)
	}
	if allocs := testing.AllocsPerRun(100, g.Refresh); allocs != 0 {
		t.Fatalf("live Refresh allocations = %v, want 0", allocs)
	}
}
