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
	for _, cold := range []bool{false, true} {
		b.Run(fmt.Sprintf("cold=%t", cold), func(b *testing.B) {
			base, changes, header, dst := compactMergeFixture(b)
			builder := NewUnifiedPrimaryLeafBuilder()
			builder.SetKeepCodecs(true)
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
					builder.SetKeepCodecs(true)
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
		if builder.records != nil || builder.planner.Records != nil || builder.planner.GraphRecords != nil || builder.merge.from != nil || builder.MergedKey(0) != nil {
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
