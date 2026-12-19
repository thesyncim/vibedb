//go:build !race

package replicatedstate

import (
	"io"
	"testing"
)

// TestAsOfArtifactAllocationsDoNotScaleWithRows checks the rewind adds a
// fixed number of allocations per rewound relation over the plain export,
// whatever the row and undo counts: the merge allocates nothing per row.
func TestAsOfArtifactAllocationsDoNotScaleWithRows(t *testing.T) {
	extra := func(keys int) float64 {
		snapshot, cut := asOfArtifactFixture(t, keys)
		payload := make([]byte, 0, DefaultSnapshotArtifactChunkBytes)
		export := func(asOf *AsOfReadCut) func() {
			return func() {
				if _, err := WriteSnapshotArtifact(io.Discard, snapshot, SnapshotArtifactOptions{
					PayloadBuffer: payload, AsOf: asOf,
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
		export(cut)() // index the undo once
		return testing.AllocsPerRun(20, export(cut)) - testing.AllocsPerRun(20, export(nil))
	}
	small, large := extra(8), extra(256)
	if large != small || large > 4 {
		t.Fatalf("rewind adds %.0f allocations at 8 keys and %.0f at 256, want the same fixed count <= 4", small, large)
	}
}

// BenchmarkWriteSnapshotArtifactAsOf compares the plain and rewound export
// of the same pinned group, half of whose rows changed above the cut.
func BenchmarkWriteSnapshotArtifactAsOf(b *testing.B) {
	snapshot, cut := asOfArtifactFixture(b, 256)
	for _, mode := range []struct {
		name string
		asOf *AsOfReadCut
	}{{"plain", nil}, {"rewound", cut}} {
		b.Run(mode.name, func(b *testing.B) {
			options := SnapshotArtifactOptions{
				PayloadBuffer: make([]byte, 0, DefaultSnapshotArtifactChunkBytes), AsOf: mode.asOf,
			}
			var err error
			artifactSink, err = WriteSnapshotArtifact(io.Discard, snapshot, options)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(artifactSink.PayloadBytes))
			b.ResetTimer()
			for b.Loop() {
				artifactSink, err = WriteSnapshotArtifact(io.Discard, snapshot, options)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
