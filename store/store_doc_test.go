package store

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestStoreDocSOTAHelpersParity(t *testing.T) {
	// Verify tapeInt64 across short, 18-digit, 19-digit, MinInt64, MaxInt64, and overflow.
	cases := []struct {
		s    string
		want int64
		ok   bool
	}{
		{"", 0, false},
		{"-", 0, false},
		{"0", 0, true},
		{"-0", 0, true},
		{"42", 42, true},
		{"-42", -42, true},
		{"999999999999999999", 999999999999999999, true},
		{"-999999999999999999", -999999999999999999, true},
		{"9223372036854775807", math.MaxInt64, true},
		{"9223372036854775808", 0, false},
		{"-9223372036854775808", math.MinInt64, true},
		{"-9223372036854775809", 0, false},
		{"99999999999999999999", 0, false},
	}
	for _, tc := range cases {
		b := []byte(tc.s)
		var ptr *byte
		if len(b) > 0 {
			ptr = &b[0]
		}
		got, ok := tapeInt64(ptr, 0, uint32(len(b)))
		if ok != tc.ok || got != tc.want {
			t.Fatalf("tapeInt64(%q) = (%d, %v), want (%d, %v)", tc.s, got, ok, tc.want, tc.ok)
		}
	}

	// Verify storeRootSpan matches naive trim.
	for _, doc := range []string{"", " ", "{}", `  {"a":1}  `, "\t\n{\"a\":1}\r\n", `{"a":1}`} {
		b := []byte(doc)
		s, e := storeRootSpan(b)
		ws, we := uint32(0), uint32(len(b))
		for ws < we && (b[ws] == ' ' || b[ws] == '\t' || b[ws] == '\n' || b[ws] == '\r') {
			ws++
		}
		for we > ws && (b[we-1] == ' ' || b[we-1] == '\t' || b[we-1] == '\n' || b[we-1] == '\r') {
			we--
		}
		if s != ws || e != we {
			t.Fatalf("storeRootSpan(%q) = (%d,%d), want (%d,%d)", doc, s, e, ws, we)
		}
	}
}

func TestStoreDocumentTemplateHashAndBuckets(t *testing.T) {
	// Exercise both matching templates and hash-chain growth (>128 unique nested layouts).
	b, err := NewBuilder(Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		layout := i % 160
		key := fmt.Sprintf("k%d", i)
		doc := fmt.Sprintf(`{"nested_%d":{"id":%d,"name":"row-%d"},"ok":true}`, layout, i, i)
		if err := b.Append([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	tbl, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		layout := i % 160
		key := fmt.Sprintf("k%d", i)
		raw, ok := snap.GetRaw([]byte(key))
		if !ok {
			t.Fatalf("missing key %s", key)
		}
		want := fmt.Sprintf(`{"nested_%d":{"id":%d,"name":"row-%d"},"ok":true}`, layout, i, i)
		if string(raw.Bytes()) != want {
			t.Fatalf("key %s = %s, want %s", key, raw.Bytes(), want)
		}
	}
}

func TestStoreDocSOTAZeroAllocs(t *testing.T) {
	num := []byte("12345678901234567")
	doc := []byte(`{"id":123,"name":"alpha"}`)
	if allocs := testing.AllocsPerRun(100, func() {
		if v, ok := tapeInt64(&num[0], 0, uint32(len(num))); !ok || v != 12345678901234567 {
			t.Fatal("unexpected tapeInt64")
		}
		if s, e := storeRootSpan(doc); s != 0 || e != uint32(len(doc)) {
			t.Fatal("unexpected storeRootSpan")
		}
	}); allocs != 0 {
		t.Fatalf("helpers allocs=%v, want 0", allocs)
	}

	b, err := NewBuilder(Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		doc := fmt.Sprintf(`{"user":{"id":%d,"name":"u%d"},"score":%d}`, i, i, i*10)
		if err := b.Append([]byte(fmt.Sprintf("k-%03d", i)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	tbl, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var cache ShapeCache
	dst := make([]vibejson.RawValue, 0, 64)
	if allocs := testing.AllocsPerRun(50, func() {
		dst = snap.AppendField(dst[:0], "score", &cache)
		if len(dst) != 64 {
			t.Fatalf("got %d rows", len(dst))
		}
	}); allocs != 0 {
		t.Fatalf("AppendField allocs=%v, want 0", allocs)
	}
}

func BenchmarkStoreDocumentTemplateBuild(b *testing.B) {
	const count = 256
	chunks := make([]*Chunk, 0, count/MaxChunkDocuments)
	var cur *Chunk
	for i := 0; i < count; i++ {
		if cur == nil || cur.Docs.Len() == MaxChunkDocuments {
			cur = &Chunk{}
			chunks = append(chunks, cur)
		}
		layout := i % 32
		raw := fmt.Appendf(nil, `{"user_%d":{"id":%d,"email":"u%d@example.com","role":"member"},"meta":{"region":"us-east-1","tier":%d}}`, layout, i, i, i%4)
		slot, err := cur.Docs.Append(raw)
		if err != nil {
			b.Fatal(err)
		}
		cur.Live |= 1 << uint(slot)
	}
	var cv storeChunkVector
	for _, ch := range chunks {
		cv.appendTransient(ch)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tpls, layouts, _, err := buildStoreDocumentTemplates(cv, count)
		layouts.release()
		if err != nil || len(tpls) != 32 {
			b.Fatalf("buildStoreDocumentTemplates: tpls=%d err=%v", len(tpls), err)
		}
	}
}

func BenchmarkStoreTapeInt64(b *testing.B) {
	nums := [][]byte{
		[]byte("42"),
		[]byte("-123456789"),
		[]byte("987654321012345"),
		[]byte("9223372036854775807"),
		[]byte("-9223372036854775808"),
		[]byte("0"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	sink := int64(0)
	for i := 0; i < b.N; i++ {
		nb := nums[i%len(nums)]
		v, ok := tapeInt64(&nb[0], 0, uint32(len(nb)))
		if !ok {
			b.Fatal("unexpected parse failure")
		}
		sink += v
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}
