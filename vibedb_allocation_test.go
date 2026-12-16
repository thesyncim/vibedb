//go:build !race

package vibedb_test

import "testing"

func TestMemoryCursorZeroAlloc(t *testing.T) {
	if got := testing.AllocsPerRun(1000, memoryPoint(t)); got != 0 {
		t.Fatalf("prepared memory cursor lookup allocated %g objects", got)
	}
}

func TestMemoryConflictZeroAlloc(t *testing.T) {
	if got := testing.AllocsPerRun(1000, memoryConflict(t)); got != 0 {
		t.Fatalf("prepared duplicate insert allocated %g objects", got)
	}
}
