//go:build !race

package columnbatch

import "testing"

func TestStripeEncodeBatchPooledZeroAlloc(t *testing.T) {
	lowCard := makeBenchAnalyticalBatch()
	defer PutBatch(lowCard)

	buf, err := EncodeBatch(nil, lowCard)
	if err != nil {
		t.Fatalf("EncodeBatch warm-up: %v", err)
	}
	// Run once more so sync.Pool holds a warm StripeEncoder on this P.
	buf, err = EncodeBatch(buf[:0], lowCard)
	if err != nil {
		t.Fatalf("EncodeBatch warm-up 2: %v", err)
	}

	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		buf, err = EncodeBatch(buf[:0], lowCard)
		if err != nil {
			t.Fatalf("EncodeBatch pooled: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("warm pooled EncodeBatch allocated %.2f allocs/op, want 0", allocs)
	}
}
