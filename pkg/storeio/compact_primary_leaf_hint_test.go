package storeio

import (
	"fmt"
	"strings"
	"testing"
)

func build64ColCompactView(t testing.TB, storeID [16]byte, gen uint64, bucket BucketID, baseID int, rows int) CompactPrimaryStripeView {
	t.Helper()
	recs := make([]CommonPrimaryLeafRecord, rows)
	for i := range rows {
		var sb strings.Builder
		id := baseID + i
		fmt.Fprintf(&sb, `{"id":%d`, id)
		for c := 1; c < 64; c++ {
			if c%2 == 0 {
				fmt.Fprintf(&sb, `,"c%d":%d`, c, id*10+c)
			} else {
				fmt.Fprintf(&sb, `,"c%d":"s%d_%d"`, c, id, c)
			}
		}
		sb.WriteByte('}')
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", id),
			Value: CommonPrimaryLeafValue{Inline: []byte(sb.String())},
		}
	}
	var builder UnifiedPrimaryLeafBuilder
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	page, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: gen, Bucket: bucket},
		storeID,
		recs,
		&builder,
	)
	if err != nil {
		t.Fatalf("EncodeBestCompactPrimaryStripe: %v", err)
	}
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		t.Fatalf("CommonPrimaryLeafLogicalID(%d) failed", bucket)
	}
	bounds := unifiedTestBounds()
	bounds.FileEnd = max(bounds.FileEnd, 4096+uint64(len(page))*2)
	ref := PageRef{Offset: 4096, LogicalID: logicalID, Generation: gen, Length: uint32(len(page)), Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripe(page, storeID, bucket, ref, gen, bounds)
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe: %v", err)
	}
	return view
}

func TestCompact64ColLastLeafHintParityAndInvalidation(t *testing.T) {
	storeA := [16]byte{1, 2, 3}
	storeB := [16]byte{4, 5, 6}
	viewA1 := build64ColCompactView(t, storeA, 1, 1, 0, 32)
	viewA2 := build64ColCompactView(t, storeA, 1, 2, 1000, 32)
	viewAGen2 := build64ColCompactView(t, storeA, 2, 1, 5000, 32)
	viewB := build64ColCompactView(t, storeB, 1, 1, 9000, 32)

	keyFor := func(sid [16]byte, gen uint64, bucket BucketID, off uint64) CompactPointLeafKey {
		return CompactPointLeafKey{
			StoreID:    sid,
			Generation: gen,
			LogicalID:  1,
			Bucket:     bucket,
			Offset:     off,
			PageSize:   4096,
			PayloadLen: 1000,
		}
	}

	var sc CompactPointScratch
	var dst [2]CompactPointValue
	proj1 := []string{"c62", "c63"}
	proj2 := []string{"c60", "c61"}

	// First hit populates hint; second hit reuses hint.
	wv, wf, sup := viewA1.ProjectPointFieldsWithPage(7, keyFor(storeA, 1, 1, 0), "id", proj1, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 7 || dst[0].IntVal != 7*10+62 || string(dst[1].Text) != "s7_63" {
		t.Fatalf("initial hit mismatch: wv=%+v wf=%v sup=%v dst=%+v", wv, wf, sup, dst)
	}
	if !sc.lastLeafValid || sc.lastLeafHintCount != 3 {
		t.Fatalf("expected valid hint with 3 entries, got valid=%v count=%d", sc.lastLeafValid, sc.lastLeafHintCount)
	}
	wv, wf, sup = viewA1.ProjectPointFieldsWithPage(15, keyFor(storeA, 1, 1, 0), "id", proj1, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 15 || dst[0].IntVal != 15*10+62 || string(dst[1].Text) != "s15_63" {
		t.Fatalf("hint hit mismatch: wv=%+v wf=%v sup=%v dst=%+v", wv, wf, sup, dst)
	}

	// Zero-alloc gate on warm hint hit.
	allocs := testing.AllocsPerRun(500, func() {
		w, ok, s := viewA1.ProjectPointFieldsWithPage(19, keyFor(storeA, 1, 1, 0), "id", proj1, dst[:], &sc)
		if !s || !ok || w.IntVal != 19 || dst[0].IntVal != 19*10+62 {
			t.Fatalf("warm mismatch: %+v %v %v %+v", w, ok, s, dst)
		}
	})
	if allocs != 0 {
		t.Fatalf("ProjectPointFieldsWithPage warm allocs=%.2f, want 0", allocs)
	}

	// Switch leaf (bucket change).
	wv, wf, sup = viewA2.ProjectPointFieldsWithPage(5, keyFor(storeA, 1, 2, 4096), "id", proj1, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 1005 || dst[0].IntVal != 1005*10+62 || string(dst[1].Text) != "s1005_63" {
		t.Fatalf("leaf switch mismatch: wv=%+v dst=%+v", wv, dst)
	}

	// Generation bump.
	wv, wf, sup = viewAGen2.ProjectPointFieldsWithPage(3, keyFor(storeA, 2, 1, 0), "id", proj1, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 5003 || dst[0].IntVal != 5003*10+62 {
		t.Fatalf("generation bump mismatch: wv=%+v dst=%+v", wv, dst)
	}

	// StoreID change.
	wv, wf, sup = viewB.ProjectPointFieldsWithPage(2, keyFor(storeB, 1, 1, 0), "id", proj1, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 9002 || dst[0].IntVal != 9002*10+62 {
		t.Fatalf("store switch mismatch: wv=%+v dst=%+v", wv, dst)
	}

	// Projection change invalidates hints cleanly.
	wv, wf, sup = viewB.ProjectPointFieldsWithPage(2, keyFor(storeB, 1, 1, 0), "id", proj2, dst[:], &sc)
	if !sup || !wf || wv.IntVal != 9002 || dst[0].IntVal != 9002*10+60 || string(dst[1].Text) != "s9002_61" {
		t.Fatalf("projection change mismatch: wv=%+v dst=%+v", wv, dst)
	}
}

func BenchmarkCompact64ColLastLeafHint(b *testing.B) {
	storeID := [16]byte{7, 8, 9}
	view := build64ColCompactView(b, storeID, 1, 1, 0, 64)
	lk := CompactPointLeafKey{StoreID: storeID, Generation: 1, LogicalID: 1, Bucket: 1, Offset: 0, PageSize: 4096, PayloadLen: 1000}
	proj := []string{"c62", "c63"}
	var dst [2]CompactPointValue

	b.Run("WithoutHint", func(b *testing.B) {
		var sc CompactPointScratch
		view.ProjectPointFields(1, "id", proj, dst[:], &sc)
		b.ReportAllocs()
		b.ResetTimer()
		i := 0
		for b.Loop() {
			row := i & 63
			i++
			wv, wf, sup := view.ProjectPointFields(row, "id", proj, dst[:], &sc)
			if !sup || !wf || wv.IntVal != int64(row) {
				b.Fatalf("bad result: %+v %v %v", wv, wf, sup)
			}
		}
	})
	b.Run("WithLastLeafHint", func(b *testing.B) {
		var sc CompactPointScratch
		view.ProjectPointFieldsWithPage(1, lk, "id", proj, dst[:], &sc)
		b.ReportAllocs()
		b.ResetTimer()
		i := 0
		for b.Loop() {
			row := i & 63
			i++
			wv, wf, sup := view.ProjectPointFieldsWithPage(row, lk, "id", proj, dst[:], &sc)
			if !sup || !wf || wv.IntVal != int64(row) {
				b.Fatalf("bad result: %+v %v %v", wv, wf, sup)
			}
		}
	})
}
