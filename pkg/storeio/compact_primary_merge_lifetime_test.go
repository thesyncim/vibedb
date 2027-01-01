package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func compactMergeFixture(tb testing.TB) (CompactPrimaryStripeView, []CompactPrimaryChange, CommonPrimaryLeafHeader, []byte) {
	tb.Helper()
	const rows = 512
	records := make([]CommonPrimaryLeafRecord, rows)
	changes := make([]CompactPrimaryChange, rows)
	for i := range records {
		records[i].Key = fmt.Appendf(nil, "k%07d", i)
		records[i].Value.Inline = fmt.Appendf(nil, `{"id":%d,"v":%d}`, i, i%129)
		changes[i].Key = records[i].Key
		changes[i].Value.Inline = fmt.Appendf(nil, `{"id":%d,"v":%d}`, i, (i+1)%129)
	}
	h := CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 1, Bucket: 3}
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), h, h.StoreID, records, NewUnifiedPrimaryLeafBuilder())
	if err != nil {
		tb.Fatal(err)
	}
	base, ok := AdmittedCompactPrimaryStripe(page, h.StoreID, h.Bucket)
	if !ok {
		tb.Fatal("base rejected")
	}
	h.Generation++
	return base, changes, h, make([]byte, CommonPrimaryLeafMaxExtentBytes)
}

func BenchmarkCompactMergeCheckpoint(b *testing.B) {
	b.Run("keep", func(b *testing.B) { benchmarkCompactMerge(b, true) })
	b.Run("search", func(b *testing.B) { benchmarkCompactMerge(b, false) })
}

func benchmarkCompactMerge(b *testing.B, keep bool) {
	for _, cold := range []bool{false, true} {
		b.Run(fmt.Sprintf("cold=%t", cold), func(b *testing.B) {
			base, changes, header, dst := compactMergeFixture(b)
			builder := NewUnifiedPrimaryLeafBuilder()
			builder.SetKeepCodecs(keep)
			if !cold {
				if _, _, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder); err != nil {
					b.Fatal(err)
				}
				builder.ClearBorrowed()
			}
			b.ReportAllocs()
			for b.Loop() {
				if cold {
					builder = NewUnifiedPrimaryLeafBuilder()
					builder.SetKeepCodecs(keep)
				}
				if _, n, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder); err != nil || n != len(changes) {
					b.Fatal(n, err)
				}
				builder.ClearBorrowed()
			}
		})
	}
}

func TestCompactMergeClearBorrowed(t *testing.T) {
	base, changes, header, dst := compactMergeFixture(t)
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	for i := range changes {
		changes[i].Value.Inline = append([]byte("VRT1\x01\x00\x00\x00"), changes[i].Value.Inline...)
	}
	builder.SetTypedDocument(func(dst, row []byte) ([]byte, error) {
		return append(dst, row[8:]...), nil
	})
	checkReleased := func() {
		t.Helper()
		if builder.records != nil || builder.planner.Records != nil || builder.planner.GraphRecords != nil || builder.merge.from != nil || builder.merge.keptKey != nil || builder.MergedKey(0) != nil {
			t.Fatal("builder retained input records")
		}
		for _, r := range builder.plannerRecords[:cap(builder.plannerRecords)] {
			if r.Key != nil || r.Value.Inline != nil {
				t.Fatal("planner retained an overlay row")
			}
		}
		for _, s := range builder.planner.Shapes[:cap(builder.planner.Shapes)] {
			if s.Template != nil {
				t.Fatal("planner retained a stored template")
			}
		}
		for _, s := range builder.merge.columns[:cap(builder.merge.columns)] {
			if s.data != nil || s.dictData != nil || s.dictDir != nil || s.dict != nil {
				t.Fatal("builder retained a stored column")
			}
		}
		for _, v := range builder.compact.streamValues[:cap(builder.compact.streamValues)] {
			if v != nil {
				t.Fatal("stream retained a changed spelling")
			}
		}
		if !builder.merge.keep || builder.planner.TypedDocument == nil {
			t.Fatal("clear discarded configuration")
		}
	}
	var image []byte
	merge := func() {
		var n int
		var err error
		image, n, err = MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder)
		if err != nil || n != len(changes) {
			t.Fatal(n, err)
		}
		if !bytes.Equal(builder.MergedKey(0), changes[0].Key) {
			t.Fatal("missing merged key")
		}
		builder.ClearBorrowed()
	}
	merge()
	if cap(builder.merge.columns) == 0 {
		t.Fatal("fixture did not reuse stored columns")
	}
	checkReleased()
	if got := testing.AllocsPerRun(25, merge); got != 0 {
		t.Fatalf("warm replacement and release allocated %g times", got)
	}
	// A smaller merge follows a larger one without clearing in between.
	// Closing that window must release the entire old descriptor range.
	if _, _, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder); err != nil {
		t.Fatal(err)
	}
	if _, _, err := MergeCompactPrimaryStripePart(dst, header, &base, changes, 1, 7, builder); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(builder.MergedKey(0), changes[1].Key) || builder.MergedKey(6) != nil {
		t.Fatal("partial key directory")
	}
	builder.ClearBorrowed()
	checkReleased()
	if _, _, err := MergeCompactPrimaryStripe(dst, header, &base, changes, 1, builder); !errors.Is(err, ErrCommonPrimaryLeafFull) || !bytes.Equal(builder.MergedKey(250), changes[250].Key) {
		t.Fatal("lost split key", err)
	}
	builder.ClearBorrowed()
	checkReleased()
	if _, _, err := MergeCompactPrimaryStripe(dst[:1], header, &base, changes, CompactPrimaryStripeMaxRows, builder); err == nil {
		t.Fatal("short destination accepted")
	}
	builder.ClearBorrowed()
	checkReleased()
	merge()
	want := bytes.Clone(changes[0].Value.Inline[8:])
	clear(base.page)
	for _, change := range changes {
		clear(change.Key)
		clear(change.Value.Inline)
	}
	out, ok := AdmittedCompactPrimaryStripe(image, header.StoreID, header.Bucket)
	if !ok {
		t.Fatal("released input invalidated result")
	}
	value, ok := out.AppendValue(nil, 0)
	if !ok || !bytes.Equal(value, want) {
		t.Fatalf("after recycle got %q want %q", value, want)
	}
}

func TestCompactMergeClearPreservesCallerRecords(t *testing.T) {
	records := []CommonPrimaryLeafRecord{{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte("1")}}}
	builder := NewUnifiedPrimaryLeafBuilder()
	if err := builder.extract(records); err != nil {
		t.Fatal(err)
	}
	builder.ClearBorrowed()
	if string(records[0].Key) != "a" || string(records[0].Value.Inline) != "1" {
		t.Fatal("clear wiped caller-owned input")
	}
	if err := builder.extract(records); err != nil {
		t.Fatal(err)
	}
	if !builder.resetForPool() {
		t.Fatal("unexpected oversized scratch")
	}
	if string(records[0].Key) != "a" || string(records[0].Value.Inline) != "1" {
		t.Fatal("pool reset wiped caller-owned input")
	}
}

func TestCompactMergeKeptScratch(t *testing.T) {
	base, changes, header, dst := compactMergeFixture(t)
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	merge := func(changes []CompactPrimaryChange) {
		if _, n, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder); err != nil || n != base.Len() {
			t.Fatal(n, err)
		}
		if len(builder.planner.Spans) != 2*len(changes) || cap(builder.merge.cpSpans) != 0 || cap(builder.compact.streamValues) != 0 {
			t.Fatalf("unexpected materialization of stored values: %d spans, %d stored offsets, %d descriptors",
				len(builder.planner.Spans), cap(builder.merge.cpSpans), cap(builder.compact.streamValues))
		}
		for _, c := range builder.merge.inlineColumns {
			if c.data != nil || c.dictDir != nil || c.dictData != nil || c.dict != nil {
				t.Fatal("inline column still borrows a page")
			}
		}
		builder.ClearBorrowed()
	}
	merge(changes)
	if got := testing.AllocsPerRun(25, func() {
		merge(changes[:1])
		merge(changes)
	}); got != 0 {
		t.Fatalf("alternating replacement batches allocated %g times", got)
	}
}

func TestCompactMergeDictionaryScratch(t *testing.T) {
	// Keep the first dictionary, add new spellings to the other two. Each
	// fallback must consume its own offsets before the following column.
	const rows = 256
	records := make([]CommonPrimaryLeafRecord, rows)
	for i := range records {
		records[i].Key = mergeKey(i)
		records[i].Value.Inline = fmt.Appendf(nil, `{"a":"code%d","b":"old","c":"prior"}`, i%2)
	}
	header := CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 1, Bucket: 3}
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), header, header.StoreID, records, NewUnifiedPrimaryLeafBuilder())
	if err != nil {
		t.Fatal(err)
	}
	base, ok := AdmittedCompactPrimaryStripe(page, header.StoreID, header.Bucket)
	if !ok {
		t.Fatal("base rejected")
	}
	header.Generation++
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	updates := []CompactPrimaryChange{{Key: records[0].Key, Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":"code1","b":"new","c":"changed"}`)}}}
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	out, n, err := MergeCompactPrimaryStripe(dst, header, &base, updates, CompactPrimaryStripeMaxRows, builder)
	if err != nil || n != rows {
		t.Fatal(n, err)
	}
	if len(builder.merge.cpSpans) != rows || len(builder.planner.Heap) != 0 {
		t.Fatalf("stored scratch retained %d offsets and %d heap bytes", len(builder.merge.cpSpans), len(builder.planner.Heap))
	}
	dict := builder.compact.stream.dict[3]
	if cap(dict) == 0 {
		t.Fatal("fixture did not keep a dictionary")
	}
	for _, v := range dict[:cap(dict)] {
		if v != nil {
			t.Fatal("dictionary retained a base page entry")
		}
	}
	want := bytes.Clone(updates[0].Value.Inline)
	builder.ClearBorrowed()
	clear(page)
	clear(updates[0].Value.Inline)
	view, ok := AdmittedCompactPrimaryStripe(out, header.StoreID, header.Bucket)
	if !ok {
		t.Fatal("result rejected after release")
	}
	var value []byte
	for i := range rows {
		if i != 0 {
			want = records[i].Value.Inline
		}
		value, ok = view.AppendValue(value[:0], i)
		if !ok || !bytes.Equal(value, want) {
			t.Fatalf("row %d got %q want %q", i, value, want)
		}
	}
}

func TestCompactMergeBulkHintsLifetime(t *testing.T) {
	idle, src, worker := NewUnifiedPrimaryLeafBuilder(), NewUnifiedPrimaryLeafBuilder(), NewUnifiedPrimaryLeafBuilder()
	idle.SetBulkFSSTHints(false)
	if idle.compact.bulkShapeHints != nil || idle.compact.bulkShapeSkipHi != nil {
		t.Fatal("reserved inactive bulk storage")
	}
	src.SetBulkFSSTHints(true)
	src.compact.bulkShapeSkipHi[0][0] = 42
	worker.CopyBulkFSSTHintsFrom(src)
	src.SetBulkFSSTHints(false)
	if worker.compact.bulkShapeSkipHi[0][0] != 42 {
		t.Fatal("copy retained source storage")
	}
	worker.CopyBulkFSSTHintsFrom(idle)
	if worker.compact.bulkFSSTEnabled || worker.compact.bulkShapeSkipHi[0][0] != 0 {
		t.Fatal("disabled source left stale worker hints")
	}
	if got := testing.AllocsPerRun(20, func() {
		worker.SetBulkFSSTHints(true)
		worker.SetBulkFSSTHints(false)
	}); got != 0 {
		t.Fatalf("re-enabling allocated %g times", got)
	}
}

// The periodic codec search (keep disabled) can use the incoming rows
// directly if no base value survives. The output must match a fresh encode.
func TestCompactMergeFullReplacement(t *testing.T) {
	base, changes, header, dst := compactMergeFixture(t)
	builder := NewUnifiedPrimaryLeafBuilder()
	records := make([]CommonPrimaryLeafRecord, len(changes))
	for i, change := range changes {
		records[i] = CommonPrimaryLeafRecord{Key: change.Key, Value: change.Value}
	}
	want, err := EncodeBestCompactPrimaryStripe(make([]byte, len(dst)), header, header.StoreID, records, NewUnifiedPrimaryLeafBuilder())
	if err != nil {
		t.Fatal(err)
	}
	merge := func() {
		got, n, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder)
		if err != nil || n != len(changes) || !bytes.Equal(got, want) || !bytes.Equal(builder.MergedKey(n-1), changes[n-1].Key) {
			t.Fatalf("full replacement mismatch: rows=%d err=%v", n, err)
		}
		builder.ClearBorrowed()
	}
	merge()
	if cap(builder.merge.cpSpans) != 0 || cap(builder.merge.shapeOf) != 0 || cap(builder.merge.rawEnds) != 0 {
		t.Fatal("decoded overwritten rows")
	}
	if got := testing.AllocsPerRun(25, merge); got != 0 {
		t.Fatalf("warm replacement allocated %g", got)
	}
	changes[3].Value.Inline = nil
	if _, _, err := MergeCompactPrimaryStripe(dst, header, &base, changes, CompactPrimaryStripeMaxRows, builder); err == nil {
		t.Fatal("empty replacement value accepted")
	}
	builder.ClearBorrowed()
}

func TestCompactMergeReplacementSearch(t *testing.T) {
	base, changes, h, dst := compactMergeFixture(t)
	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	// Cross the periodic search boundary repeatedly with all stored
	// values replaced. Only the original key stream remains live.
	for generation := uint64(2); generation < 66; generation++ {
		h.Generation = generation
		out, n, err := MergeCompactPrimaryStripe(dst, h, &base, changes, CompactPrimaryStripeMaxRows, builder)
		if err != nil || n != len(changes) {
			t.Fatal(generation, n, err)
		}
		builder.ClearBorrowed()
		if cap(builder.merge.cpSpans) != 0 || builder.merge.keptKey != nil {
			t.Fatal("materialized discarded rows or retained the key stream")
		}
		v, ok := AdmittedCompactPrimaryStripe(out, h.StoreID, h.Bucket)
		if !ok || !bytes.Equal(base.key.data, v.key.data) {
			t.Fatal("changed key stream", generation)
		}
		for _, row := range [...]int{0, 127, len(changes) - 1} {
			value, ok := v.AppendValue(nil, row)
			if !ok || !bytes.Equal(value, changes[row].Value.Inline) {
				t.Fatal("wrong value", generation, row)
			}
		}
	}
}
