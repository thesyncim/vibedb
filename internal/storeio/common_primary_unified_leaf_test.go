package storeio

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibejson"
)

func unifiedTestBounds() CommonPrimaryLeafBounds {
	return CommonPrimaryLeafBounds{
		FileEnd:           1 << 20,
		NextLogicalID:     PrimaryFirstDynamicLogicalID + 1000,
		AllocationQuantum: 4096,
	}
}

func unifiedTestStoreID() [16]byte {
	var storeID [16]byte
	for i := range storeID {
		storeID[i] = byte(i + 1)
	}
	return storeID
}

// unifiedTestCorpus builds a mixed corpus that exercises every token class and
// both row forms: corpus-shaped documents with varying tags arity (several
// templates per leaf), non-canonical spellings (unsorted keys, interstitial
// whitespace, over-escaping), typed values (ints of both signs, bools, null,
// floats that must stay literals), dictionary-worthy repeats, a >120-byte
// string (long literal), and occasional structurally unique documents that
// degrade to trivial rows.
func unifiedTestCorpus(n int) ([]CommonPrimaryLeafRecord, [][]byte) {
	records := make([]CommonPrimaryLeafRecord, n)
	want := make([][]byte, n)
	longNote := bytes.Repeat([]byte("steady state with a very long note "), 4)
	for i := range n {
		key := fmt.Appendf(nil, "doc:%08d", i)
		var doc []byte
		switch {
		case i%17 == 0:
			// Structurally unique nested shape: unique member names force a
			// singleton skeleton, which the amortization predicate makes trivial.
			doc = fmt.Appendf(nil,
				`{"unique-%d":{"deep":[%d,{"x-%d":null}]},"f":%d.5,"e":1e%d}`,
				i, i, i, i, 1+i%7)
		case i%11 == 0:
			// Non-canonical spelling: unsorted keys, whitespace, over-escaping.
			doc = fmt.Appendf(nil,
				"{ \"zz\" : \"\\u0041-%d\" ,\n \"aa\" : [ true , false , null ] , \"mm\" : -%d }",
				i, i%100000)
		default:
			nTags := 2 + i%3
			var b bytes.Buffer
			fmt.Fprintf(&b,
				`{"active":%t,"country":"%s","id":%d,"name":"user-%d","note":"%s","profile":{"joined":"20%02d-01-02","region":"eu-west-1","tier":"%s"},"score":%d,"tags":[`,
				i%3 == 0, []string{"PT", "US", "DE", "FR"}[i%4], i, i,
				longNote, i%25, []string{"free", "pro", "team"}[i%3], i%1000)
			for t := range nTags {
				if t > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, `"%s"`, []string{"alpha", "beta", "gamma", "delta"}[(i+t)%4])
			}
			b.WriteString(`]}`)
			doc = append([]byte(nil), b.Bytes()...)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key: key, Value: CommonPrimaryLeafValue{Inline: doc},
		}
		canonical, err := vibejson.AppendCanonicalize(nil, doc)
		if err != nil {
			panic(err)
		}
		want[i] = canonical
	}
	return records, want
}

func unifiedScalarCanonicalIndex(
	t testing.TB, value []byte,
) CanonicalSpanIndex {
	t.Helper()
	entries := make([]vibejson.IndexEntry, 2048)
	index, err := vibejson.BuildIndex(value, entries)
	if err != nil {
		t.Fatalf("BuildIndex: %v", err)
	}
	workspace := NewCanonicalWorkspace(2048, 64<<10)
	certificate, canonical := CanonicalSpanIndexOf(
		index, &workspace, make([]UnifiedTokenSpan, 0, 2048),
	)
	if !canonical {
		t.Fatalf("fixture value is not canonical: %q", value)
	}
	return certificate
}
