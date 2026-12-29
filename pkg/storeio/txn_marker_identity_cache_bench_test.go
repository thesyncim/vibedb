package storeio

import (
	"testing"
)

// BenchmarkTxnMarkerEntryCurrent measures the live cached-identity check.
func BenchmarkTxnMarkerEntryCurrent(b *testing.B) {
	marker, _ := createTestTxnMarker(b, 8*TxnMarkerMinSectorSize)
	defer marker.Close()
	if current, err := marker.EntryCurrent(); err != nil || !current {
		b.Fatalf("warm EntryCurrent = %t, %v", current, err)
	}
	b.Run("cached-identity", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			current, err := marker.EntryCurrent()
			if err != nil || !current {
				b.Fatalf("EntryCurrent = %t, %v", current, err)
			}
		}
	})
}
