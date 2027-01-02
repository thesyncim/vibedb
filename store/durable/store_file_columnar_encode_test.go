package durable

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/orderedkey"
)

func makeTextbenchBatch(start, n int) ([][]byte, *columnbatch.Batch) {
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "url", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "uuid", Type: columnbatch.TypeBytes},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "other_id", Type: columnbatch.TypeInt64},
	}
	prefixes := []string{"api", "svc", "web", "edge"}
	domains := []string{"prod.example.com", "edge.example.net", "internal.example.org", "cdn.example.io"}
	hosts := make([]string, 64)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("%s-%02d.%s", prefixes[i%len(prefixes)], i, domains[(i/4)%len(domains)])
	}
	rng := rand.New(rand.NewSource(int64(42 + start)))
	b := columnbatch.GetBatch()
	b.ResetSchema(specs...)
	keys := make([][]byte, n)
	var numBuf [32]byte
	for i := range n {
		id := int64(start + i)
		b.Cols[0].AppendInt64(id)
		if id%29 == 0 {
			b.Cols[1].AppendNull()
		} else if id%11 == 0 {
			b.Cols[1].AppendString(fmt.Sprintf("https://cdn.example.net/assets/widget-%d/img.webp", id%200))
		} else {
			b.Cols[1].AppendString(fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", id))
		}
		if id%23 == 0 {
			b.Cols[2].AppendNull()
		} else {
			b.Cols[2].AppendString(hosts[rng.Intn(len(hosts))])
		}
		if id%19 == 0 {
			b.Cols[3].AppendNull()
		} else {
			b.Cols[3].AppendString(fmt.Sprintf("SKU-%06d", id%2500))
		}
		h := uint64(id)*0x9e3779b97f4a7c15 ^ 0x517cc1b727220a95
		l := uint64(id)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
		u := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", uint32(h>>32), uint16(h>>16), uint16(h), uint16(l>>48), l&0xffffffffffff)
		if id%97 == 0 {
			u = strings.ToUpper(u)
		}
		b.Cols[4].AppendString(u)
		b.Cols[5].AppendInt64((id % 1000) * 10)
		b.Cols[6].AppendInt64(id % int64(len(hosts)))
		b.Rows++
		k, _ := orderedkey.AppendNumber(nil, append(numBuf[:0], fmt.Sprintf("%d", id)...), orderedkey.Ascending)
		keys[i] = k
	}
	return keys, b
}

func TestColumnarEncodeFitAndRetryBounds(t *testing.T) {
	// Verify columnarFit targets columnarLeafTarget (63/64) and avoids runt splits.
	if got := (columnarFit{rows: 1000, bytes: storeio.ColumnarPrimaryLeafMaxPayload}).fill(2000); got <= 0 || got >= 1000 {
		t.Fatalf("expected fill < 1000 for full leaf sample, got %d", got)
	}
	if got := (columnarFit{rows: 1000, bytes: storeio.ColumnarPrimaryLeafMaxPayload / 2}).fill(2000); got != 2000 {
		t.Fatalf("expected fill == 2000 when est is within 1/16 of n, got %d", got)
	}
	if got := (columnarFit{rows: 1000, bytes: storeio.ColumnarPrimaryLeafMaxPayload / 2}).fill(3000); got <= 1900 || got >= 2000 {
		t.Fatalf("expected fill in (1900, 2000) for half leaf sample of 3000, got %d", got)
	}

	// Verify multi-leaf encode preserves exact rows across overflow retries and
	// remainder swaps (3500 textbench-shaped rows spans multiple 64 KiB leaves).
	keys, batch := makeTextbenchBatch(1, 3500)
	defer columnbatch.PutBatch(batch)

	w := acquireColumnarRewrite()
	defer w.release()

	var nextLocal uint16
	alloc := func() (uint16, storeio.BucketID, error) {
		nextLocal++
		bkt, ok := storeio.MakeTabletLocalIdentityBucket(1, uint32(nextLocal))
		if !ok {
			return 0, 0, storeio.ErrSegmentedTabletRouterCorrupt
		}
		return nextLocal, storeio.BucketID(bkt), nil
	}
	bkt0, ok := storeio.MakeTabletLocalIdentityBucket(1, 0)
	if !ok {
		t.Fatal("failed to make bucket 0")
	}

	var storeID [16]byte
	storeID[0] = 7
	inSrc := columnarRowSource{batches: []*columnbatch.Batch{batch}, offsets: []int{0, batch.Rows}, schema: batch}
	encoded, inserted, err := mergeAndEncodeColumnarLeaf(
		nil, nil,
		keys, columnarOrder{}, &inSrc,
		w.outputKeys(batch.Rows), &w.batches[1], &w.batches[2],
		storeID, 1,
		storeio.BucketID(bkt0), 0, nil,
		alloc, w,
	)
	if err != nil {
		t.Fatalf("mergeAndEncodeColumnarLeaf: %v", err)
	}
	if inserted != 3500 {
		t.Fatalf("inserted=%d, want 3500", inserted)
	}
	if len(encoded) < 2 {
		t.Fatalf("expected multiple leaves for 3500 textbench rows, got %d", len(encoded))
	}

	// Decode every leaf and verify total rows and exact key/value round-trip.
	decodedRows := 0
	checkBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(checkBatch)
	var decKeys [][]byte
	var decArena []byte
	for li, enc := range encoded {
		logicalID, okID := storeio.CommonPrimaryLeafLogicalID(enc.bucket)
		if !okID {
			t.Fatalf("leaf %d CommonPrimaryLeafLogicalID failed", li)
		}
		view, err := storeio.OpenColumnarPrimaryLeaf(
			enc.image, storeID, enc.bucket,
			storeio.PageRef{Offset: 1 << 20, Length: uint32(len(enc.image)), Generation: 1, LogicalID: logicalID, Kind: storeio.PagePrimaryLeaf},
			1, storeio.CommonPrimaryLeafBounds{
				FileEnd:           4 << 20,
				NextLogicalID:     storeio.PrimaryFirstDynamicLogicalID + 16,
				AllocationQuantum: 4096,
			},
		)
		if err != nil {
			t.Fatalf("leaf %d OpenColumnarPrimaryLeaf: %v", li, err)
		}
		decKeys, decArena, ok = view.DecodeKeysInto(decKeys[:0], decArena[:0])
		if !ok {
			t.Fatalf("leaf %d DecodeKeysInto failed", li)
		}
		if err := view.DecodeInto(checkBatch); err != nil {
			t.Fatalf("leaf %d DecodeInto: %v", li, err)
		}
		if checkBatch.Rows != len(decKeys) {
			t.Fatalf("leaf %d rows=%d keys=%d", li, checkBatch.Rows, len(decKeys))
		}
		for r := range checkBatch.Rows {
			idx := decodedRows + r
			if string(decKeys[r]) != string(keys[idx]) {
				t.Fatalf("leaf %d row %d key mismatch", li, r)
			}
			if checkBatch.Cols[0].I64[r] != int64(idx+1) {
				t.Fatalf("leaf %d row %d id=%d want %d", li, r, checkBatch.Cols[0].I64[r], idx+1)
			}
		}
		decodedRows += checkBatch.Rows
	}
	if decodedRows != 3500 {
		t.Fatalf("decodedRows=%d, want 3500", decodedRows)
	}
}

func TestColumnarEncodeRuntDoesNotPoisonFit(t *testing.T) {
	keys, batch := makeTextbenchBatch(1, 3000)
	defer columnbatch.PutBatch(batch)

	w := acquireColumnarRewrite()
	defer w.release()

	var storeID [16]byte
	storeID[0] = 9
	bkt0, _ := storeio.MakeTabletLocalIdentityBucket(1, 0)
	// Seed w.fit with a realistic full-leaf sample.
	seedFit := columnarFit{rows: 1800, bytes: storeio.ColumnarPrimaryLeafMaxPayload * 31 / 32}
	w.fit = seedFit

	// Encode a small 50-row runt leaf.
	sub := columnbatch.GetBatch()
	defer columnbatch.PutBatch(sub)
	if err := batch.SliceRowsInto(sub, 0, 50); err != nil {
		t.Fatal(err)
	}
	enc, consumed, err := encodeOneColumnarLeafFitting(
		keys[:50], sub, &w.batches[2],
		storeID, 1, storeio.BucketID(bkt0), 0, nil, w,
	)
	if err != nil {
		t.Fatalf("encodeOneColumnarLeafFitting(50): %v", err)
	}
	if consumed != 50 || len(enc.image) == 0 {
		t.Fatalf("unexpected result: consumed=%d imgLen=%d", consumed, len(enc.image))
	}
	if w.fit != seedFit {
		t.Fatalf("small runt leaf poisoned w.fit: got %+v, want %+v", w.fit, seedFit)
	}
}
