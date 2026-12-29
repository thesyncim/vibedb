package storeio

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

var compactPrefixIntBenchSink int

func compactPrefixIntBenchStripe(b *testing.B, keys [][]byte) CompactPrimaryStripeView {
	b.Helper()
	records := make([]CommonPrimaryLeafRecord, len(keys))
	for row, key := range keys {
		records[row] = CommonPrimaryLeafRecord{
			Key:   key,
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"r":%d}`, row)},
		}
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		b.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		b.Fatal(err)
	}
	if view.key.kind != compactStreamPrefixInt || view.key.data[0]&2 != 0 {
		b.Fatalf("key stream kind %d flags %d, want a restart-block prefix-integer stream",
			view.key.kind, view.key.data[0])
	}
	return view
}

// BenchmarkCompactPrimaryFindKeyPrefixInt measures point lookup on prefix +
// integer + suffix keys whose integers vary in width ("@k-13" sorts before
// "@k-2") or are zero-padded to one width, cycling through every stored key.
func BenchmarkCompactPrimaryFindKeyPrefixInt(b *testing.B) {
	for _, rows := range []int{64, 1000} {
		for _, width := range []string{"variable", "fixed"} {
			b.Run(fmt.Sprintf("%s-%d", width, rows), func(b *testing.B) {
				keys := make([][]byte, rows)
				for at := range keys {
					id := (at*7919)%100000 + 1
					if width == "fixed" {
						keys[at] = fmt.Appendf(nil, "@k-%06d", id)
					} else {
						keys[at] = fmt.Appendf(nil, "@k-%d", id)
					}
				}
				slices.SortFunc(keys, bytes.Compare)
				view := compactPrefixIntBenchStripe(b, keys)
				order := make([]int, rows)
				for at := range order {
					order[at] = (at * 37) % rows
				}
				for row, key := range keys {
					if got, ok := view.FindKey(key); !ok || got != row {
						b.Fatalf("FindKey(%q) = %d/%v, want %d/true", key, got, ok, row)
					}
				}
				found := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, ok := view.FindKey(keys[order[i%rows]]); ok {
						found++
					}
				}
				compactPrefixIntBenchSink = found
			})
		}
	}
}

// BenchmarkOpenCompactPrimaryStripePrefixInt measures leaf admission of a
// 1000-row leaf keyed by a restart-block prefix-integer stream, which decodes
// and admits every stored integer.
func BenchmarkOpenCompactPrimaryStripePrefixInt(b *testing.B) {
	for _, width := range []string{"variable", "fixed"} {
		b.Run(width, func(b *testing.B) {
			keys := make([][]byte, 1000)
			for at := range keys {
				id := (at*7919)%100000 + 1
				if width == "fixed" {
					keys[at] = fmt.Appendf(nil, "@k-%06d", id)
				} else {
					keys[at] = fmt.Appendf(nil, "@k-%d", id)
				}
			}
			slices.SortFunc(keys, bytes.Compare)
			records := make([]CommonPrimaryLeafRecord, len(keys))
			for row, key := range keys {
				records[row] = CommonPrimaryLeafRecord{
					Key: key, Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"r":%d}`, row)},
				}
			}
			storeID := unifiedTestStoreID()
			page, err := EncodeBestCompactPrimaryStripe(
				make([]byte, CommonPrimaryLeafMaxExtentBytes),
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
				storeID, records, NewUnifiedPrimaryLeafBuilder(),
			)
			if err != nil {
				b.Fatal(err)
			}
			logicalID, _ := CommonPrimaryLeafLogicalID(0)
			ref := PageRef{
				Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
				Generation: 1, Kind: PagePrimaryLeaf,
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, unifiedTestBounds()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
