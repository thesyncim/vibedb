package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"
)

// typedMergeRow is the key and document of a row (id bigint, v bigint, t text).
func typedMergeRow(id, v int64, text string) ([]byte, []byte) {
	key := binary.BigEndian.AppendUint64([]byte{1}, uint64(id)^1<<63)
	return key, fmt.Appendf(nil, `{"id":%d,"t":%q,"v":%d}`, id, text, v)
}

// typedMergeLeaf is an encoded leaf of rows with random ids, and changed rows
// for it: half updates and half inserts.
func typedMergeLeaf(tb testing.TB, rows, changed int, text func(i int64) string) ([]byte, []CompactPrimaryChange) {
	r := rand.New(rand.NewSource(7))
	records := make([]CommonPrimaryLeafRecord, rows)
	id := int64(400_009 * 5_000_000)
	ids := make([]int64, rows)
	for i := range records {
		id += 1 + r.Int63n(800_000)
		ids[i] = id
		records[i].Key, records[i].Value.Inline = typedMergeRow(id, id/400_009, text(id/400_009))
	}
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 1, Bucket: 3}, [16]byte{1}, records, NewUnifiedPrimaryLeafBuilder())
	if err != nil {
		tb.Fatal(err)
	}
	changes := make([]CompactPrimaryChange, changed)
	for i := range changes {
		at := ids[(2*i+1)*rows/(2*changed)]
		if i%2 == 0 {
			at++
		}
		changes[i].Key, changes[i].Value.Inline = typedMergeRow(at, at/400_009, text(r.Int63n(5_000_000)))
	}
	slices.SortFunc(changes, func(a, b CompactPrimaryChange) int { return slices.Compare(a.Key, b.Key) })
	return page, changes
}

var typedMergeTexts = []struct {
	name string
	text func(i int64) string
}{
	{"constant", func(int64) string { return "some text here" }},
	{"number", func(i int64) string { return fmt.Sprintf("row text %d", i) }},
	{"words", func(i int64) string {
		words := [...]string{"alpha", "customer", "of", "delivery", "late", "north", "a", "refund"}
		out := ""
		for ; i > 0; i /= 11 {
			out += words[i%8] + " "
		}
		return out
	}},
}

func BenchmarkMergeTypedLeaf(b *testing.B) {
	for _, tc := range typedMergeTexts {
		for _, changed := range []int{1, 8, 100} {
			b.Run(fmt.Sprintf("%s/changed=%d", tc.name, changed), func(b *testing.B) {
				page, changes := typedMergeLeaf(b, 280, changed, tc.text)
				base, ok := AdmittedCompactPrimaryStripe(page, [16]byte{1}, 3)
				if !ok {
					b.Fatal("not admitted")
				}
				builder := NewUnifiedPrimaryLeafBuilder()
				builder.SetKeepCodecs(true)
				dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
				size := 0
				b.ReportAllocs()
				for b.Loop() {
					got, _, err := MergeCompactPrimaryStripe(dst, base.Header(), &base, changes, CompactPrimaryStripeMaxRows, builder)
					if err != nil {
						b.Fatal(err)
					}
					v, _ := AdmittedCompactPrimaryStripe(got, [16]byte{1}, 3)
					size = len(v.payload)
				}
				b.ReportMetric(float64(size), "payload-bytes")
			})
		}
	}
}

// Merging typed rows must keep every row, and the FSST table that a merge takes
// over from its leaf must cost little next to one trained on the new rows.
func TestMergeTypedLeaf(t *testing.T) {
	logicalID, _ := CommonPrimaryLeafLogicalID(3)
	builder, fresh := NewUnifiedPrimaryLeafBuilder(), NewUnifiedPrimaryLeafBuilder()
	builder.SetKeepCodecs(true)
	store, header := [16]byte{1}, CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 1, Bucket: 3}
	for _, tc := range typedMergeTexts {
		for _, start := range []int{1, 3, 70, 280} {
			t.Run(fmt.Sprintf("%s/rows=%d", tc.name, start), func(t *testing.T) {
				r := rand.New(rand.NewSource(int64(start)))
				rows := map[string][]byte{}
				put := func(id int64) ([]byte, []byte) {
					key, row := typedMergeRow(id, r.Int63n(9000), tc.text(r.Int63n(5_000_000)>>r.Intn(20)))
					rows[string(key)] = row
					return key, row
				}
				for range start {
					put(r.Int63n(2000))
				}
				encode := func() []byte {
					records := make([]CommonPrimaryLeafRecord, 0, len(rows))
					for _, key := range slices.Sorted(maps.Keys(rows)) {
						records = append(records, CommonPrimaryLeafRecord{Key: []byte(key), Value: CommonPrimaryLeafValue{Inline: rows[key]}})
					}
					page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), header, store, records, fresh)
					if err != nil {
						t.Fatal(err)
					}
					return page
				}
				page := encode()
				for step := range 60 {
					header := header
					header.Generation = uint64(step + 2)
					base, ok := AdmittedCompactPrimaryStripe(page, store, 3)
					if !ok {
						t.Fatal("not admitted")
					}
					touched := map[int64]CompactPrimaryChange{}
					for range 1 + r.Intn(12) {
						id := r.Int63n(2000)
						key, row := put(id)
						change := CompactPrimaryChange{Key: key, Value: CommonPrimaryLeafValue{Inline: row}}
						if r.Intn(4) == 0 {
							delete(rows, string(key))
							change = CompactPrimaryChange{Key: key, Remove: true}
						}
						touched[id] = change
					}
					changes := make([]CompactPrimaryChange, 0, len(touched))
					for _, id := range slices.Sorted(maps.Keys(touched)) {
						changes = append(changes, touched[id])
					}
					merged, count, err := MergeCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), header, &base, changes, CompactPrimaryStripeMaxRows, builder)
					if err != nil || count != len(rows) {
						t.Fatal(step, count, len(rows), err)
					}
					view, err := OpenCompactPrimaryStripe(merged, store, 3, PageRef{
						LogicalID: logicalID, Generation: header.Generation, Offset: 4096, Length: uint32(len(merged)), Kind: PagePrimaryLeaf,
					}, header.Generation, unifiedTestBounds())
					if err != nil {
						t.Fatal(step, err)
					}
					for row, key := range slices.Sorted(maps.Keys(rows)) {
						gotKey, _ := view.AppendKey(nil, row)
						got, ok := view.AppendValue(nil, row)
						if !ok || string(gotKey) != key || !bytes.Equal(got, rows[key]) {
							t.Fatalf("step %d row %d: %x %q, want %x %q", step, row, gotKey, got, key, rows[key])
						}
					}
					full, _ := AdmittedCompactPrimaryStripe(encode(), store, 3)
					if got, want := len(view.payload), len(full.payload); got > want+want/8+64 {
						t.Fatalf("step %d: %d payload bytes for %d rows, a full encode takes %d", step, got, len(rows), want)
					}
					page = merged
				}
			})
		}
	}
}
