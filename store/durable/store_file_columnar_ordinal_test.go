package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func TestOrdinalBoundsMatchByteOrder(t *testing.T) {
	for _, base := range []uint64{0, 251, 1<<48 - 4, math.MaxUint64 - 16} {
		const rows = 17
		keys := make([][]byte, rows)
		for i := range keys {
			keys[i] = binary.BigEndian.AppendUint64(nil, base+uint64(i))
		}
		for _, v := range []uint64{0, base - 1, base, base + 1, base + 14, base + 16, base + 17, math.MaxUint64} {
			key := binary.BigEndian.AppendUint64(nil, v)
			key = append(key, 0, 255)
			for n := 1; n <= len(key); n++ {
				for _, exclusive := range []bool{false, true} {
					want := 0
					for _, k := range keys {
						if cmp := bytes.Compare(k, key[:n]); cmp < 0 || cmp == 0 && exclusive {
							want++
						}
					}
					if got := ordinalBound(base, rows, key[:n], exclusive); got != want {
						t.Fatalf("base=%d target=%x exclusive=%t got %d want %d", base, key[:n], exclusive, got, want)
					}
				}
			}
		}
	}
}

func TestColumnarOrdinalOverflowAndAppend(t *testing.T) {
	const rows = 65536
	_, wb := makeLogWideBatch(rows, 0, -1, "")
	const base = uint64(math.MaxUint64 - rows)
	var scratch WideBlockScratch
	var blk PreparedWideBlock
	if err := blk.Prepare(nil, wb, []int{0}, nil, base+2, &scratch); !errors.Is(err, storeio.ErrInvalidWrite) {
		t.Fatalf("wrap accepted: %v", err)
	}
	if err := blk.Prepare(nil, wb, []int{0}, nil, base, &scratch); err != nil {
		t.Fatal(err)
	}
	if len(blk.blk.keyBlock) != 8 || binary.BigEndian.Uint64(blk.FirstKey()) != base || binary.BigEndian.Uint64(blk.LastKey()) != math.MaxUint64-1 {
		t.Fatal("ordinal section")
	}
	f := openTestFile(t, t.TempDir()+"/ord.vjc")
	defer f.Close()
	tbl, err := Create(f, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	if err = tbl.PutColumnarWideBlocks([]PreparedWideBlock{blk}); err != nil {
		t.Fatal(err)
	}
	var snap Snapshot
	if err = tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var raw ColumnarRawScanScratch
	if err = snap.ScanColumnarRawStripesInto(&raw, func(v *ColumnarRawBlockView) error {
		if !v.HasStripeOverflow() || v.HasKeysOverflow() || v.wide.KeyBlockTotalBytes() != 8 {
			t.Fatal("expected inline ordinal base with external columns")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, one := makeLogWideBatch(1, rows*100, -1, "")
	if err := tbl.AppendColumnarWideBatch(nil, one, []int{0}, nil); err != nil {
		t.Fatal(err)
	}
	if err := tbl.AppendColumnarWideBatch(nil, one, []int{0}, nil); !errors.Is(err, storeio.ErrInvalidWrite) {
		t.Fatalf("append past max: %v", err)
	}
	key := func(i int) []byte { return binary.BigEndian.AppendUint64(nil, base+uint64(i)) }
	var dst columnbatch.Batch
	proj := []int{0}
	var sc BatchProbeScratch
	session := snap.BeginBatchProbe(&sc)
	defer session.End()
	for _, i := range []int{1, 37, 4096, 65535} {
		ok, err := session.ProbeColumnarInto(key(i), proj, &dst)
		if !ok || err != nil || dst.Cols[0].I64[0] != int64(i*100) {
			t.Fatalf("probe %d found=%t err=%v", i, ok, err)
		}
	}
	if ok, err := snap.GetColumnarInto(key(rows), proj, &dst); ok || err != nil {
		t.Fatalf("pinned snapshot saw append: %t %v", ok, err)
	}
	var keys ColumnarKeys
	for _, tc := range []struct {
		lo, hi    []byte
		exclusive bool
		first, n  int
	}{
		{key(4090), key(4100), true, 4091, 9},
		{append(key(4095), 0), key(4099), false, 4096, 3},
		{key(rows - 1), nil, false, rows - 1, 2},
	} {
		got := 0
		err := tbl.ScanColumnarRangeInto(tc.lo, tc.hi, tc.exclusive, proj, &dst, &keys, func(b *columnbatch.Batch, start, end int) error {
			for i := start; i < end; i++ {
				if !bytes.Equal(keys.Keys[i], key(tc.first+got)) || b.Cols[0].I64[i] != int64((tc.first+got)*100) {
					t.Fatal("key/value mismatch")
				}
				got++
			}
			return nil
		})
		if err != nil || got != tc.n {
			t.Fatalf("range got=%d want=%d err=%v", got, tc.n, err)
		}
	}
	if cap(keys.Keys) > columnbatch.MaxBatchRows {
		t.Fatalf("materialized %d keys", cap(keys.Keys))
	}
}

func TestColumnarOrdinalExpireKeepsGaps(t *testing.T) {
	_, wb := makeLogWideBatch(12, 0, -1, "")
	for i := range wb.Rows {
		wb.Cols[1].I64[i] = int64(i % 2)
	}
	f := openTestFile(t, t.TempDir()+"/gaps.vjc")
	defer f.Close()
	tbl, err := Create(f, Options{ColumnarCols: logColumnarSpecs(), Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	if err = tbl.PutColumnarWideBatch(nil, wb, []int{0}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = tbl.ExpireWideColumnarBefore(1, 1, nil); err != nil {
		t.Fatal(err)
	}
	var dst columnbatch.Batch
	for i := range wb.Rows {
		ok, err := tbl.GetColumnarInto(binary.BigEndian.AppendUint64(nil, uint64(i+1)), []int{0}, &dst)
		if err != nil || ok != (i%2 == 1) || ok && dst.Cols[0].I64[0] != int64(i*100) {
			t.Fatalf("expired row %d found=%t err=%v", i, ok, err)
		}
	}
}
