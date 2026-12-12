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

func TestAdaptiveCodecsAndKernelsZeroAlloc(t *testing.T) {
	src := makeAdaptiveCodecsBatch()
	defer PutBatch(src)

	buf, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch adaptive warm-up: %v", err)
	}
	buf, err = EncodeBatch(buf[:0], src)
	if err != nil {
		t.Fatalf("EncodeBatch adaptive warm-up 2: %v", err)
	}
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, buf); err != nil {
		t.Fatalf("DecodeBatchInto adaptive warm-up: %v", err)
	}

	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		buf, err = EncodeBatch(buf[:0], src)
		if err != nil {
			t.Fatalf("EncodeBatch adaptive: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("warm EncodeBatch(adaptive) allocated %.2f allocs/op, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchInto(dst, buf); err != nil {
			t.Fatalf("DecodeBatchInto adaptive: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("warm DecodeBatchInto(adaptive) allocated %.2f allocs/op, want 0", allocs)
	}

	sel := make([]uint16, 0, MaxBatchRows)
	hashes := make([]uint64, MaxBatchRows)
	if allocs := testing.AllocsPerRun(50, func() {
		sel = FilterInt64(OpGT, &dst.Cols[0], 0, nil, sel)
		sel = FilterFloat64(OpGE, &dst.Cols[3], 100.5, nil, sel)
		sel = FilterIsNull(&dst.Cols[0], nil, sel)
		sel = FilterNotNull(&dst.Cols[0], nil, sel)
		sel = FilterNotNull(&dst.Cols[5], nil, sel)
		sel = FilterBytesEQ(&dst.Cols[6], []byte("eu-central-1"), nil, sel)
		sel = FilterBytesPrefix(&dst.Cols[6], []byte("us-"), nil, sel)
		_, _, _ = SumInt64(&dst.Cols[0], nil)
		_, _, _ = MinMaxInt64(&dst.Cols[0], nil)
		_, _ = SumFloat64(&dst.Cols[3], nil)
		clear(hashes)
		hashes = HashColumn64(&dst.Cols[0], nil, hashes)
		hashes = HashColumn64(&dst.Cols[6], nil, hashes)
	}); allocs != 0 {
		t.Fatalf("warm SIMD kernels allocated %.2f allocs/op, want 0", allocs)
	}
	benchSinkSel = sel
	benchSinkHash = hashes
}
