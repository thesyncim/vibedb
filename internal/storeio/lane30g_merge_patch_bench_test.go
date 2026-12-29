package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
)

func makeLane30GTypedIngestBatch(rows int) ([]TypedIngestColumn, func([]byte, int) []byte, []string) {
	quotedKeys := []string{`"active":`, `"id":`, `"label":`, `"score":`}
	active := make([]bool, rows)
	ids := make([]int64, rows)
	scores := make([]float64, rows)
	data := make([]byte, 0, rows*24)
	offs := make([]uint32, rows+1)
	offs[0] = 0
	labels := [4]string{"alpha-region", "beta-region", "gamma-region", "delta-region"}
	for i := range rows {
		active[i] = i&3 != 0
		ids[i] = int64(100000 + i*3)
		scores[i] = float64(i%512) * 0.25
		data = append(data, labels[i&3]...)
		offs[i+1] = uint32(len(data))
	}
	cols := []TypedIngestColumn{
		{Kind: TypedIngestBool, Bools: active},
		{Kind: TypedIngestInt64, Ints: ids},
		{Kind: TypedIngestBytes, Data: data, Offsets: offs},
		{Kind: TypedIngestFloat64, Floats: scores},
	}
	keyAt := func(dst []byte, i int) []byte {
		return AppendOrderedInt64Key(dst, ids[i])
	}
	return cols, keyAt, quotedKeys
}

func makeLane30GDateMergeFixture(tb testing.TB, rows int) (*CompactPrimaryStripeView, []CompactPrimaryChange, [16]byte) {
	tb.Helper()
	dates := make([]string, 365)
	for i := range dates {
		m := 1 + (i % 12)
		d := 1 + (i % 28)
		dates[i] = fmt.Sprintf("2024-%02d-%02d", m, d)
	}
	tiers := []string{"free", "pro", "team", "enterprise", "starter", "growth"}
	records := make([]CommonPrimaryLeafRecord, rows)
	for i := range rows {
		key := binary.BigEndian.AppendUint64([]byte{1}, uint64(i)^1<<63)
		h := (uint32(i)*2654435761 + 12345) >> 16
		doc := fmt.Appendf(nil, `{"date":"%s","id":%d,"score":%d,"tier":"%s"}`,
			dates[int(h)%len(dates)], i, int(h%10000), tiers[i%len(tiers)])
		records[i] = CommonPrimaryLeafRecord{
			Key:   key,
			Value: CommonPrimaryLeafValue{Inline: doc},
		}
	}
	storeID := [16]byte{3, 0, 7, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}
	builder := NewUnifiedPrimaryLeafBuilder()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 4},
		storeID, records, builder,
	)
	if err != nil {
		tb.Fatal(err)
	}
	view, ok := AdmittedCompactPrimaryStripe(page, storeID, 4)
	if !ok {
		tb.Fatal("not admitted")
	}
	changes := make([]CompactPrimaryChange, 0, 16)
	for i := 5; i < rows; i += rows / 16 {
		key := binary.BigEndian.AppendUint64([]byte{1}, uint64(i)^1<<63)
		doc := fmt.Appendf(nil, `{"date":"2024-06-15","id":%d,"score":%d,"tier":"%s"}`,
			i, (i*13)%10000, tiers[(i+1)%len(tiers)])
		changes = append(changes, CompactPrimaryChange{
			Key:   key,
			Value: CommonPrimaryLeafValue{Inline: doc},
		})
	}
	return &view, changes, storeID
}

func BenchmarkLane30G(b *testing.B) {
	b.Run("TypedIngest_EncodeLeaf_512", func(b *testing.B) {
		cols, keyAt, quotedKeys := makeLane30GTypedIngestBatch(512)
		var enc CompactPrimaryTypedIngestEncoder
		if err := enc.Reset(quotedKeys); err != nil {
			b.Fatal(err)
		}
		keys := make([][]byte, 512)
		var keyArena []byte
		ends := make([]int, 512)
		for i := range 512 {
			keyArena = keyAt(keyArena, i)
			ends[i] = len(keyArena)
		}
		start := 0
		for i, end := range ends {
			keys[i] = keyArena[start:end]
			start = end
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, err := enc.EncodeLeaf(keys, cols, 0, 512); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("TypedIngest_FitLeaf_1024", func(b *testing.B) {
		cols, keyAt, quotedKeys := makeLane30GTypedIngestBatch(1024)
		var enc CompactPrimaryTypedIngestEncoder
		if err := enc.Reset(quotedKeys); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, _, err := enc.FitLeaf(keyAt, cols, 0, 1024, 1024); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("MergeKeep_DateDictInt_1024", func(b *testing.B) {
		base, changes, _ := makeLane30GDateMergeFixture(b, 1024)
		builder := NewUnifiedPrimaryLeafBuilder()
		builder.SetKeepCodecs(true)
		dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		hdr := base.Header()
		hdr.Generation = 3 // avoid 1-in-16 refresh check for stable microbench
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, err := MergeCompactPrimaryStripe(dst, hdr, base, changes, CompactPrimaryStripeMaxRows, builder); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestLane30GMergeKeepDateDictIntParity(t *testing.T) {
	base, changes, storeID := makeLane30GDateMergeFixture(t, 512)
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	fresh := NewUnifiedPrimaryLeafBuilder()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	wantDst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	for gen := uint64(2); gen <= 20; gen++ {
		hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: gen, Bucket: 4}
		got, gotN, err := MergeCompactPrimaryStripe(dst, hdr, base, changes, CompactPrimaryStripeMaxRows, builder)
		if err != nil {
			t.Fatalf("gen %d keep merge: %v", gen, err)
		}
		want, wantN, err := MergeCompactPrimaryStripe(wantDst, hdr, base, changes, CompactPrimaryStripeMaxRows, fresh)
		if err != nil {
			t.Fatalf("gen %d fresh merge: %v", gen, err)
		}
		if gotN != wantN {
			t.Fatalf("gen %d rows: got=%d want=%d", gen, gotN, wantN)
		}
		gv, ok1 := AdmittedCompactPrimaryStripe(got, storeID, 4)
		wv, ok2 := AdmittedCompactPrimaryStripe(want, storeID, 4)
		if !ok1 || !ok2 {
			t.Fatalf("gen %d admit failed: %v %v", gen, ok1, ok2)
		}
		var gk, wk, gval, wval []byte
		for r := range wantN {
			gk, _ = gv.AppendKey(gk[:0], r)
			wk, _ = wv.AppendKey(wk[:0], r)
			gval, _ = gv.AppendValue(gval[:0], r)
			wval, _ = wv.AppendValue(wval[:0], r)
			if !bytes.Equal(gk, wk) || !bytes.Equal(gval, wval) {
				t.Fatalf("gen %d row %d mismatch:\n  got  %s=%s\n  want %s=%s", gen, r, gk, gval, wk, wval)
			}
		}
	}
}

func TestLane30GMergeKeepDateDictIntInsertDeleteParity(t *testing.T) {
	base, _, storeID := makeLane30GDateMergeFixture(t, 256)
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	fresh := NewUnifiedPrimaryLeafBuilder()

	// Mix of deletes, in-place updates (existing & new dict values), and inserts.
	changes := make([]CompactPrimaryChange, 0, 20)
	for i := 0; i < 20; i++ {
		id := i * 11
		key := binary.BigEndian.AppendUint64([]byte{1}, uint64(id)^1<<63)
		switch i % 4 {
		case 0:
			changes = append(changes, CompactPrimaryChange{Key: key, Remove: true})
		case 1:
			// Update with existing dict tier
			doc := fmt.Appendf(nil, `{"date":"2024-03-10","id":%d,"score":42,"tier":"pro"}`, id)
			changes = append(changes, CompactPrimaryChange{Key: key, Value: CommonPrimaryLeafValue{Inline: doc}})
		case 2:
			// Update with brand-new dict tier
			doc := fmt.Appendf(nil, `{"date":"2024-11-20","id":%d,"score":99,"tier":"custom-tier"}`, id)
			changes = append(changes, CompactPrimaryChange{Key: key, Value: CommonPrimaryLeafValue{Inline: doc}})
		case 3:
			// Insert new key
			insKey := binary.BigEndian.AppendUint64([]byte{1}, uint64(1000+id)^1<<63)
			doc := fmt.Appendf(nil, `{"date":"2024-08-08","id":%d,"score":77,"tier":"team"}`, 1000+id)
			changes = append(changes, CompactPrimaryChange{Key: insKey, Value: CommonPrimaryLeafValue{Inline: doc}})
		}
	}
	slices.SortFunc(changes, func(a, b CompactPrimaryChange) int { return bytes.Compare(a.Key, b.Key) })
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 3, Bucket: 4}
	got, gotN, err := MergeCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), hdr, base, changes, CompactPrimaryStripeMaxRows, builder)
	if err != nil {
		t.Fatal(err)
	}
	want, wantN, err := MergeCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), hdr, base, changes, CompactPrimaryStripeMaxRows, fresh)
	if err != nil {
		t.Fatal(err)
	}
	if gotN != wantN {
		t.Fatalf("rows mismatch: got=%d want=%d", gotN, wantN)
	}
	gv, ok1 := AdmittedCompactPrimaryStripe(got, storeID, 4)
	wv, ok2 := AdmittedCompactPrimaryStripe(want, storeID, 4)
	if !ok1 || !ok2 {
		t.Fatalf("admit failed: %v %v", ok1, ok2)
	}
	var gk, wk, gval, wval []byte
	for r := range wantN {
		gk, _ = gv.AppendKey(gk[:0], r)
		wk, _ = wv.AppendKey(wk[:0], r)
		gval, _ = gv.AppendValue(gval[:0], r)
		wval, _ = wv.AppendValue(wval[:0], r)
		if !bytes.Equal(gk, wk) || !bytes.Equal(gval, wval) {
			t.Fatalf("row %d mismatch:\n  got  %s=%s\n  want %s=%s", r, gk, gval, wk, wval)
		}
	}
}
