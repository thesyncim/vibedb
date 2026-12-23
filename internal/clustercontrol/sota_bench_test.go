package clustercontrol

import (
	"strings"
	"testing"
)

func TestClusterControlValidationZeroAllocs(t *testing.T) {
	id := strings.Repeat("0123456789abcdef", 4)
	if !validHexID(id, 32) {
		t.Fatal("expected valid hex id")
	}
	if !validOperation(OpNodes) || validOperation("unknown") {
		t.Fatal("unexpected validOperation result")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if !validOperation(OpRebalance) || !validHexID(id, 32) {
			t.Fatal("validation failed")
		}
	}); allocs != 0 {
		t.Fatalf("validation allocs = %.1f, want 0", allocs)
	}
}

func BenchmarkClusterControlValidation(b *testing.B) {
	id := strings.Repeat("0123456789abcdef", 4)
	b.ReportAllocs()
	for b.Loop() {
		if !validOperation(OpRebalance) || !validHexID(id, 32) {
			b.Fatal("validation failed")
		}
	}
}
