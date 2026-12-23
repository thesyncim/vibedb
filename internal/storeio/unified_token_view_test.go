package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

// unifiedCompetitiveShapeRecords builds n documents in the competitive
// corpus's canonical shape (bench/competitive/corpus.go: 12-14 scalar leaves,
// tags arity 2-4, ~3 skeletons per leaf) already spelled canonically, for the
// token-view and filter benchmarks whose gates were measured on that shape.
func unifiedCompetitiveShapeRecords(n int) []CommonPrimaryLeafRecord {
	countries := []string{"PT", "US", "DE", "FR", "BR", "JP", "IN", "GB"}
	tiers := []string{"free", "pro", "team"}
	notes := []string{
		"steady state, no anomalies observed in the last reporting window",
		"processed by the current pipeline during the maintenance window",
	}
	tags := []string{"alpha", "beta", "gamma", "delta"}
	records := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var b bytes.Buffer
		fmt.Fprintf(&b,
			`{"active":%t,"country":"%s","id":%d,"name":"user-%d","note":"%s","profile":{"joined":"20%02d-01-02","region":"eu-west-1","tier":"%s"},"score":%d,"tags":[`,
			i%3 != 0, countries[i%len(countries)], i, i, notes[i%2],
			i%25, tiers[i%3], i%1000)
		for t := range 2 + i%3 {
			if t > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"%s"`, tags[(i+t)%4])
		}
		b.WriteString(`]}`)
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "doc:%08d", i),
			Value: CommonPrimaryLeafValue{Inline: append([]byte(nil), b.Bytes()...)},
		}
	}
	return records
}

// TestUnifiedPathSpanOf pins the render-path resolver on handcrafted
// documents: nested objects, array indexes, escaped keys, duplicate keys,
// container targets, and absences.
func TestUnifiedPathSpanOf(t *testing.T) {
	doc := []byte(`{"a":{"b":[10,{"c":"x"},null]},"a":2,"d e":true,"n":{},"\ttab":7,"":{"":9},"a/b":{"~key":"escaped"}}`)
	cases := []struct {
		path  string
		want  string
		found bool
	}{
		{"/a", `{"b":[10,{"c":"x"},null]}`, true}, // first duplicate wins
		{"/a/b", `[10,{"c":"x"},null]`, true},
		{"/a/b/0", `10`, true},
		{"/a/b/1/c", `"x"`, true},
		{"/a/b/2", `null`, true},
		{"/a/b/3", "", false},
		{"/a/b/01", "", false}, // non-canonical index spelling
		{"/d e", `true`, true},
		{"/n", `{}`, true},
		{"/\ttab", `7`, true}, // decoded-key comparison across escapes
		{"//", `9`, true},
		{"/a~1b/~0key", `"escaped"`, true},
		{"/missing", "", false},
		{"/a/b/0/deep", "", false},
	}
	var r UnifiedHoleResolver
	for _, tc := range cases {
		if err := r.SetPath([]byte(tc.path)); err != nil {
			t.Fatalf("SetPath(%q): %v", tc.path, err)
		}
		start, end, found, err := r.PathSpanOf(doc)
		if err != nil {
			t.Fatalf("PathSpanOf(%q): %v", tc.path, err)
		}
		if found != tc.found {
			t.Fatalf("PathSpanOf(%q) found=%v want %v", tc.path, found, tc.found)
		}
		if found && string(doc[start:end]) != tc.want {
			t.Fatalf("PathSpanOf(%q) = %q want %q", tc.path, doc[start:end], tc.want)
		}
	}
	if err := r.SetPath([]byte("")); err == nil {
		t.Fatal("empty path must be rejected")
	}
	if err := r.SetPath([]byte("/a/~2b")); err == nil {
		t.Fatal("invalid pointer escape must be rejected")
	}
}

// encodeUnifiedTestBench is encodeUnifiedTestLeaf for benchmarks.
func encodeUnifiedTestBench(
	b *testing.B, records []CommonPrimaryLeafRecord,
) ([]byte, int) {
	b.Helper()
	storeID := unifiedTestStoreID()
	builder := NewUnifiedPrimaryLeafBuilder()
	count, extent, err := planUnifiedLeaf(builder, storeID, records)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, extent)
	page, err := EncodeCommonPrimaryUnifiedLeaf(
		dst,
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent),
		},
		storeID, records[:count], unifiedTestBounds(), builder,
	)
	if err != nil {
		b.Fatal(err)
	}
	return page, count
}
