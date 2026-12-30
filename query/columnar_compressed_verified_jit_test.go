package query

import (
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func TestEvalCompressedPredsPropagatesBadCRC(t *testing.T) {
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(columnbatch.ColSpec{Name: "x", Type: columnbatch.TypeInt64})
	for r := range 64 {
		b.Cols[0].AppendInt64(int64(r * 5))
	}
	b.Rows = 64
	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the payload without updating CRC32C.
	bad := append([]byte(nil), stripe...)
	bad[len(bad)-1] ^= 0xff

	var sc CompressedExecScratch
	defer sc.Release()
	preds := []CompressedPredicate{{Kind: PredInt64Range, Col: 0, LoI64: 10, HiI64: 100, HasLo: true, HasHi: true}}
	err = openStripeOnce(&sc, bad)
	if !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("expected ErrBadCRC on corrupt stripe, got %v", err)
	}
	_ = preds
}

func TestEvalCompressedPredsValidatesOncePerStripe(t *testing.T) {
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "a", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "b", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "c", Type: columnbatch.TypeBytes},
	)
	for r := range 128 {
		b.Cols[0].AppendInt64(int64(r))
		b.Cols[1].AppendInt64(int64(200 + (r % 5)))
		b.Cols[2].AppendBytes([]byte("auth"))
	}
	b.Rows = 128
	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	var sc CompressedExecScratch
	defer sc.Release()
	preds := []CompressedPredicate{
		{Kind: PredInt64Range, Col: 0, LoI64: 10, HiI64: 100, HasLo: true, HasHi: true},
		{Kind: PredInt64Range, Col: 1, LoI64: 200, HiI64: 202, HasLo: true, HasHi: true},
		{Kind: PredBytesEq, Col: 2, BytesVal: []byte("auth")},
	}
	if err := openStripeOnce(&sc, stripe); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = evalCompressedPreds(&sc.verified, 128, preds, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if sc.stripeValidations != 1 {
		t.Fatalf("expected exactly 1 stripe validation across 3 predicates, got %d", sc.stripeValidations)
	}
}

func TestMixedStripeJITEligibilityPerSignature(t *testing.T) {
	// Verify worker unsupported-signature cache does not lock out subsequent
	// supported stripes after 2 consecutive unsupported stripes.
	var w fileColumnarWorker
	sigUnsupportedA := uint64(0x0001_0001)
	sigUnsupportedB := uint64(0x0002_0002)
	sigSupported := uint64(0x8003_8003)
	w.markJITUnsupported(sigUnsupportedA)
	w.markJITUnsupported(sigUnsupportedB)
	if !w.hasJITUnsupported(sigUnsupportedA) || !w.hasJITUnsupported(sigUnsupportedB) {
		t.Fatal("expected unsupported signatures cached")
	}
	if w.hasJITUnsupported(sigSupported) {
		t.Fatal("supported signature must NOT be locked out by prior unsupported stripes")
	}
}

func TestJITCacheDoesNotLockOutAfterUnsupportedPair(t *testing.T) {
	// Build a real 4-stripe durable wide snapshot:
	//   Stripe 0: EncRLE (unsupported by FOR/ALP JIT, handled by AggEncodedInt64)
	//   Stripe 1: EncRaw/non-FOR/non-direct (unsupported by JIT and AggEncodedInt64 -> full decode)
	//   Stripe 2: EncDeltaFOR mode 0 (supported by JIT)
	//   Stripe 3: EncDeltaFOR mode 0 (supported by JIT)
	const rowsPerStripe = 256
	spec := []columnbatch.ColSpec{{Name: "x", Type: columnbatch.TypeInt64}}
	path := filepath.Join(t.TempDir(), "mixed_jit.vjc")
	tbl, f := openExecTestTable(t, path, spec)
	defer func() { _ = tbl.Close(); _ = f.Close() }()

	putStripe := func(stripeIdx int, gen func(r int) int64) []int64 {
		vals := make([]int64, rowsPerStripe)
		var wb columnbatch.WideBatch
		wb.ResetSchema(spec...)
		nw := columnbatch.NullWords(rowsPerStripe)
		wb.Cols[0].Nulls = make([]uint64, nw)
		wb.Cols[0].Rows = rowsPerStripe
		wb.Cols[0].I64 = vals
		wb.Rows = rowsPerStripe
		rks := make([][]byte, rowsPerStripe)
		for r := range rowsPerStripe {
			vals[r] = gen(r)
			rk := make([]byte, 8)
			binary.BigEndian.PutUint64(rk, uint64(stripeIdx*rowsPerStripe+r+1))
			rks[r] = rk
		}
		if stripeIdx == 0 {
			if err := tbl.PutColumnarWideBatch(rks, &wb, nil, nil); err != nil {
				t.Fatalf("put stripe %d: %v", stripeIdx, err)
			}
		} else {
			if err := tbl.AppendColumnarWideBatch(rks, &wb, nil, nil); err != nil {
				t.Fatalf("append stripe %d: %v", stripeIdx, err)
			}
		}
		return vals
	}

	s0 := putStripe(0, func(r int) int64 { return int64(100 + (r/64)*10) })
	s1 := putStripe(1, func(r int) int64 {
		// r=0 (+5e18) is the sole row > 105; remaining rows are negative 62-bit
		// pseudo-random values forcing EncRaw (neither FOR, DoD, nor Dict).
		if r == 0 {
			return 5_000_000_000_000_000_000
		}
		x := uint64(r+1) * 0x9e3779b97f4a7c15
		x ^= x >> 30
		return -int64(x&0x3fffffffffffffff) - 1
	})
	s2 := putStripe(2, func(r int) int64 { return int64(100 + (r*37)%256) })
	s3 := putStripe(3, func(r int) int64 { return int64(100 + (r*53)%256) })

	snap := new(durable.Snapshot)
	if err := tbl.SnapshotInto(snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	// Verify stripe encodings match our intended sequence before querying.
	var sc CompressedExecScratch
	defer sc.Release()
	var encCheck []struct {
		forOK    bool
		directOK bool
		enc      columnbatch.Encoding
	}
	if err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, err := v.MaterializeStripeInto(sc.stripeBuf)
		if err != nil {
			return err
		}
		var vs columnbatch.VerifiedStripe
		if err := columnbatch.OpenVerifiedStripe(stripe, &vs); err != nil {
			return err
		}
		_, forOK := vs.RawFORCol(0)
		_, directOK, _ := vs.AggEncodedInt64(0, nil, false, true, &sc.opScratch)
		encCheck = append(encCheck, struct {
			forOK    bool
			directOK bool
			enc      columnbatch.Encoding
		}{forOK: forOK, directOK: directOK, enc: vs.ColEncoding(0)})
		return nil
	}); err != nil {
		t.Fatalf("scan encodings: %v", err)
	}
	if len(encCheck) != 4 {
		t.Fatalf("expected 4 stripes, got %d", len(encCheck))
	}
	if encCheck[0].forOK || !encCheck[0].directOK {
		t.Fatalf("stripe 0 should be !FOR && directOK (RLE), got %+v", encCheck[0])
	}
	if encCheck[1].forOK || encCheck[1].directOK {
		t.Fatalf("stripe 1 should be !FOR && !directOK (Raw/LZ4), got %+v", encCheck[1])
	}
	if !encCheck[2].forOK || !encCheck[3].forOK {
		t.Fatalf("stripes 2,3 should be FOR-eligible, got s2=%+v s3=%+v", encCheck[2], encCheck[3])
	}

	// Compute oracle for WHERE x > 105.
	var wantSum, wantMin, wantMax int64
	has := false
	for _, st := range [][]int64{s0, s1, s2, s3} {
		for _, v := range st {
			if v > 105 {
				wantSum += v
				if !has {
					wantMin, wantMax, has = v, v, true
				} else {
					wantMin = min(wantMin, v)
					wantMax = max(wantMax, v)
				}
			}
		}
	}

	schema := &ColumnarSchema{Columns: []string{"x"}, Types: []columnbatch.ColType{columnbatch.TypeInt64}}

	// 1. Single-agg query.
	qSingle, err := PrepareStatement(`SELECT SUM(x) FROM t WHERE x > 105`)
	if err != nil {
		t.Fatalf("PrepareStatement single: %v", err)
	}
	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1
	cur, err := qSingle.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("single query failed: err=%v", err)
	}
	if got, _ := cur.Cell(0).Int64(); got != wantSum {
		t.Fatalf("single SUM got=%d want=%d", got, wantSum)
	}
	cs1 := ex.ColumnarCompressedStats()
	if exprjit.NativeJITSupported() {
		if cs1.JITHits != 2 || cs1.JITDeclines != 2 {
			t.Fatalf("single JIT stats got hits=%d declines=%d, want 2/2 (%+v)", cs1.JITHits, cs1.JITDeclines, cs1)
		}
	}
	if cs1.DirectEncodedAggStripes != 1 || cs1.FullColumnsDecoded != 1 {
		t.Fatalf("single fallback telemetry got direct=%d full=%d, want 1/1 (%+v)",
			cs1.DirectEncodedAggStripes, cs1.FullColumnsDecoded, cs1)
	}

	// 2. Multi-agg query.
	qMulti, err := PrepareStatement(`SELECT SUM(x), MIN(x), MAX(x) FROM t WHERE x > 105`)
	if err != nil {
		t.Fatalf("PrepareStatement multi: %v", err)
	}
	cur, err = qMulti.RunInto(&ex, FromFileColumnar(snap, schema), nil)
	if err != nil || !cur.Next() {
		t.Fatalf("multi query failed: err=%v", err)
	}
	gSum, _ := cur.Cell(0).Int64()
	gMin, _ := cur.Cell(1).Int64()
	gMax, _ := cur.Cell(2).Int64()
	if gSum != wantSum || gMin != wantMin || gMax != wantMax {
		t.Fatalf("multi got (%d,%d,%d) want (%d,%d,%d)", gSum, gMin, gMax, wantSum, wantMin, wantMax)
	}
	cs2 := ex.ColumnarCompressedStats()
	if exprjit.NativeJITSupported() {
		if cs2.JITHits != 2 || cs2.JITDeclines != 2 {
			t.Fatalf("multi JIT stats got hits=%d declines=%d, want 2/2 (%+v)", cs2.JITHits, cs2.JITDeclines, cs2)
		}
	}
	if cs2.DirectEncodedAggStripes != 1 || cs2.FullColumnsDecoded != 1 {
		t.Fatalf("multi fallback telemetry got direct=%d full=%d, want 1/1 (%+v)",
			cs2.DirectEncodedAggStripes, cs2.FullColumnsDecoded, cs2)
	}
}

func BenchmarkMixedJIT(b *testing.B) {
	// Alternating eligible (FOR) and ineligible (EncRaw/non-FOR) stripes on one worker.
	const rows = 4096
	makeStripe := func(forEligible bool) []byte {
		batch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(batch)
		batch.ResetSchema(columnbatch.ColSpec{Name: "x", Type: columnbatch.TypeInt64})
		for r := range rows {
			if forEligible {
				batch.Cols[0].AppendInt64(int64(100 + r%16))
			} else {
				// Wide random-like spread forces non-FOR/wide encoding.
				batch.Cols[0].AppendInt64(int64(r) * 1_000_000_007)
			}
		}
		batch.Rows = rows
		s, err := columnbatch.EncodeBatch(nil, batch)
		if err != nil {
			b.Fatal(err)
		}
		return s
	}
	stripes := [][]byte{makeStripe(false), makeStripe(false), makeStripe(true), makeStripe(true)}
	var vs columnbatch.VerifiedStripe
	var w fileColumnarWorker
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		w.jitUnsupportedLen = 0
		for _, s := range stripes {
			if err := columnbatch.OpenVerifiedStripe(s, &vs); err != nil {
				b.Fatal(err)
			}
			spec := compressedStripeAggSpec{nCols: 1, physCols: [4]int{0}}
			sig := jitStripeSignature(&spec, &vs)
			if w.hasJITUnsupported(sig) {
				continue
			}
			if _, ok := vs.RawFORCol(0); !ok {
				w.markJITUnsupported(sig)
			}
		}
	}
}
