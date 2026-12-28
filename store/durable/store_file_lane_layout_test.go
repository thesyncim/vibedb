package durable

import (
	"testing"
	"unsafe"
)

func TestTableLaneLayout(t *testing.T) {
	var c Table
	t.Logf("Stats=%d tableWriteLane=%d Table=%d tableTelemetry=%d tableHotRead=%d",
		unsafe.Sizeof(Stats{}), unsafe.Sizeof(c.tableWriteLane), unsafe.Sizeof(c), unsafe.Sizeof(c.tableTelemetry), unsafe.Sizeof(c.tableHotRead))
	if unsafe.Offsetof(c.tableHotRead) != 0 {
		t.Fatal("tableHotRead must lead Table")
	}
	for _, gap := range []struct {
		before, after, alignment uintptr
		lane                     string
	}{
		{unsafe.Offsetof(c.tableResources) + unsafe.Sizeof(c.tableResources), unsafe.Offsetof(c.tableWriteLane), unsafe.Alignof(c.tableWriteLane), "writer"},
		{unsafe.Offsetof(c.tableFreeLimits) + unsafe.Sizeof(c.tableFreeLimits), unsafe.Offsetof(c.tableIndexes), unsafe.Alignof(c.tableIndexes), "indexes"},
		{unsafe.Offsetof(c.primaryEpochPool) + unsafe.Sizeof(c.primaryEpochPool), unsafe.Offsetof(c.tableTelemetry), unsafe.Alignof(c.tableTelemetry), "telemetry"},
	} {
		t.Logf("%s starts at %d after a %d-byte pad", gap.lane, gap.after, gap.after-gap.before)
		// On 32-bit targets the compiler can align the next atomic region
		// beyond the explicit 64 bytes.
		want := (gap.before + 64 + gap.alignment - 1) &^ (gap.alignment - 1)
		if gap.after != want {
			t.Errorf("%s offset %d, want %d", gap.lane, gap.after, want)
		}
	}
}
