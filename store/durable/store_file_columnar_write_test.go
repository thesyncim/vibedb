package durable

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func TestColumnarTailAppendRejectsDecimalScaleMismatch(t *testing.T) {
	specs := []columnbatch.ColSpec{
		{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "p0", Type: columnbatch.TypeInt64},
		{Name: "p1", Type: columnbatch.TypeInt64},
		{Name: "p2", Type: columnbatch.TypeInt64},
		{Name: "p3", Type: columnbatch.TypeInt64},
	}
	tbl := openTestColumnarTable(t, specs, Options{Durability: DurabilitySync})

	const rows = 4096
	wb, keys := makeTestWideBatch(specs, rows, false)
	// Fill pad columns with pseudo-random values so the compressed stripe exceeds
	// the inline page bound and spills into PageOverflow.
	var rng uint64 = 0x9e3779b97f4a7c15
	for c := 1; c < len(specs); c++ {
		for r := range rows {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			wb.Cols[c].I64[r] = int64(rng)
		}
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Verify the leaf actually spilled its stripe to PageOverflow.
	state := tbl.state.Load()
	route, err := tbl.routeKeyInPrimaryRoot(state.root.PrimaryRoot, tbl.primaryCatalogBounds(state), keys[0])
	if err != nil {
		t.Fatalf("routeKeyInPrimaryRoot: %v", err)
	}
	lease, err := tbl.cache.Acquire(route.Ref)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	view, empty, err := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), tbl.storeID, route.Bucket)
	hasOverflow := err == nil && !empty && view.HasStripeOverflow()
	lease.Release()
	if !hasOverflow {
		t.Fatalf("expected wide leaf to have stripe overflow (err=%v empty=%v hasOverflow=%v)", err, empty, hasOverflow)
	}

	buildAppendBatch := func(scale int8) (*columnbatch.Batch, [][]byte) {
		b := columnbatch.GetBatch()
		badSpecs := append([]columnbatch.ColSpec(nil), specs...)
		badSpecs[0].Scale = scale
		b.ResetSchema(badSpecs...)
		b.Rows = 1
		for i := range b.Cols {
			b.Cols[i].Rows = 1
			b.Cols[i].Nulls = []uint64{0}
			b.Cols[i].I64 = []int64{42}
		}
		var kb [8]byte
		binary.BigEndian.PutUint64(kb[:], rows+100)
		return b, [][]byte{kb[:]}
	}

	badBatch, appendKeys := buildAppendBatch(4)
	defer columnbatch.PutBatch(badBatch)
	if err := tbl.PutColumnarBatch(appendKeys, badBatch); !errors.Is(err, ErrColumnarSchemaMismatch) {
		t.Fatalf("PutColumnarBatch mismatched decimal scale: got %v, want %v", err, ErrColumnarSchemaMismatch)
	}

	goodBatch, goodKeys := buildAppendBatch(2)
	defer columnbatch.PutBatch(goodBatch)
	if err := tbl.PutColumnarBatch(goodKeys, goodBatch); err != nil {
		t.Fatalf("PutColumnarBatch matching decimal scale: %v", err)
	}
}
