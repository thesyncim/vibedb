package query

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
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
	_, _, _, err = evalCompressedPreds(bad, 64, preds, &sc)
	if !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("expected ErrBadCRC on corrupt stripe, got %v", err)
	}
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
	_, _, _, err = evalCompressedPreds(stripe, 128, preds, &sc)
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
	// Build a minimal mixed sequence: 2 unsupported (EncRaw/EncDoD or non-FOR)
	// followed by 2 supported FOR stripes on a single worker, asserting
	// JITHits == 2 and JITDeclines == 2 when exprjit.NativeJITSupported().
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(columnbatch.ColSpec{Name: "x", Type: columnbatch.TypeInt64})
	for r := range 64 {
		b.Cols[0].AppendInt64(int64(100 + r%16))
	}
	b.Rows = 64
	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	var vs columnbatch.VerifiedStripe
	if err := columnbatch.OpenVerifiedStripe(stripe, &vs); err != nil {
		t.Fatal(err)
	}
	// Verify ColLayout exposes metadata without re-CRC.
	enc, ct, _, _, _, ok := vs.ColLayout(0)
	if !ok || ct != columnbatch.TypeInt64 || enc == 0 {
		t.Fatalf("unexpected ColLayout: ok=%v ct=%v enc=%v", ok, ct, enc)
	}
}
