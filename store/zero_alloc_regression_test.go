package store

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func TestZeroAllocShapeColumnAppendFields(t *testing.T) {
	names4 := []string{"f00", "f01", "f02", "f03"}
	names16 := make([]string, 16)
	for i := range names16 {
		names16[i] = fmt.Sprintf("f%02d", i)
	}
	doc := []byte(`{"f00":0,"f01":1,"f02":2,"f03":3,"f04":4,"f05":5,"f06":6,"f07":7,"f08":8,"f09":9,"f10":10,"f11":11,"f12":12,"f13":13,"f14":14,"f15":15}`)

	for _, shapeTapes := range []bool{false, true} {
		mode := "classic"
		if shapeTapes {
			mode = "shape"
		}
		t.Run(mode, func(t *testing.T) {
			seg := &Segment{ShapeTapes: shapeTapes}
			for range 64 {
				if _, err := seg.Append(doc); err != nil {
					t.Fatal(err)
				}
			}
			var cache ShapeCache
			dst4 := make([][]vibejson.RawValue, 4)
			for i := range dst4 {
				dst4[i] = make([]vibejson.RawValue, 0, seg.Len())
			}
			// Warm shape cache outside measurement.
			dst4 = cache.AppendFields(dst4, seg, names4...)
			if allocs := testing.AllocsPerRun(50, func() {
				for i := range dst4 {
					dst4[i] = dst4[i][:0]
				}
				dst4 = cache.AppendFields(dst4, seg, names4...)
			}); allocs != 0 {
				t.Fatalf("AppendFields(4) on %s allocated %v allocs/op, want 0", mode, allocs)
			}

			dst16 := make([][]vibejson.RawValue, 16)
			for i := range dst16 {
				dst16[i] = make([]vibejson.RawValue, 0, seg.Len())
			}
			dst16 = cache.AppendFields(dst16, seg, names16...)
			if allocs := testing.AllocsPerRun(50, func() {
				for i := range dst16 {
					dst16[i] = dst16[i][:0]
				}
				dst16 = cache.AppendFields(dst16, seg, names16...)
			}); allocs != 0 {
				t.Fatalf("AppendFields(16) on %s allocated %v allocs/op, want 0", mode, allocs)
			}
		})
	}
}

func TestZeroAllocNarrowShapePointerMultiToken(t *testing.T) {
	// Nested object/array values inside a narrow shape-taped segment previously
	// caused wide entries to escape to the heap in AppendPointer/AppendPointerRows.
	seg := &Segment{ShapeTapes: true}
	docs := [][]byte{
		[]byte(`{"id":1,"meta":{"role":"admin","tags":["a","b"]},"arr":[]}`),
		[]byte(`{"id":2,"meta":{"role":"user","tags":["c"]},"arr":[1,2]}`),
		[]byte(`{"id":3,"meta":{"role":"guest","tags":[]},"arr":[]}`),
	}
	for range 20 {
		for _, d := range docs {
			if _, err := seg.Append(d); err != nil {
				t.Fatal(err)
			}
		}
	}
	ptr, err := vibejson.CompilePointer("/arr/0")
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]vibejson.RawValue, 0, seg.Len())
	dst, err = seg.AppendPointer(dst[:0], ptr)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		dst, err = seg.AppendPointer(dst[:0], ptr)
	}); allocs != 0 {
		t.Fatalf("AppendPointer on narrow shape-taped segment allocated %v allocs/op, want 0", allocs)
	}
	if err != nil {
		t.Fatal(err)
	}

	rows := []int{0, 1, 2, 10, 20, 30, 40, 50}
	dstRows := make([]vibejson.RawValue, 0, len(rows))
	dstRows, err = seg.AppendPointerRows(dstRows[:0], rows, ptr)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		dstRows, err = seg.AppendPointerRows(dstRows[:0], rows, ptr)
	}); allocs != 0 {
		t.Fatalf("AppendPointerRows on narrow shape-taped segment allocated %v allocs/op, want 0", allocs)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestZeroAllocSnapshotReadsScansAndIndexes(t *testing.T) {
	const count = 256
	buildFixture := func(t *testing.T, compacted bool) *Table {
		t.Helper()
		if compacted {
			b, err := NewBuilder(Options{ShapeTapes: true})
			if err != nil {
				t.Fatal(err)
			}
			for i := range count {
				doc := fmt.Appendf(nil, `{"id":%d,"tag":"t%d","score":%d.5,"active":%t,"meta":{"k":"v%d"}}`,
					i, i%8, i, i%2 == 0, i%4)
				if err := b.Append([]byte(fmt.Sprintf("k%04d", i)), doc); err != nil {
					t.Fatal(err)
				}
			}
			c, err := b.Build()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.CreateIndex(IndexDefinition{Name: "by_tag", Paths: []string{"/tag"}}); err != nil {
				t.Fatal(err)
			}
			for {
				info, err := c.BackfillIndex("by_tag", 0)
				if err != nil {
					t.Fatal(err)
				}
				if info.State == IndexReady {
					break
				}
			}
			return c
		}
		c := &Table{Options: Options{ShapeTapes: true}}
		for i := range count {
			doc := fmt.Appendf(nil, `{"id":%d,"tag":"t%d","score":%d.5,"active":%t,"meta":{"k":"v%d"}}`,
				i, i%8, i, i%2 == 0, i%4)
			if _, err := c.Put(fmt.Appendf(nil, "k%04d", i), doc); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.CreateIndex(IndexDefinition{Name: "by_tag", Paths: []string{"/tag"}}); err != nil {
			t.Fatal(err)
		}
		for {
			info, err := c.BackfillIndex("by_tag", 0)
			if err != nil {
				t.Fatal(err)
			}
			if info.State == IndexReady {
				break
			}
		}
		// Mutate one row on heap fixture so delta+base merge path is also exercised.
		if _, err := c.Put([]byte("k0000"), []byte(`{"id":0,"tag":"t3","score":0.5,"active":true,"meta":{"k":"v0"}}`)); err != nil {
			t.Fatal(err)
		}
		return c
	}

	ptr, err := vibejson.CompilePointer("/meta/k")
	if err != nil {
		t.Fatal(err)
	}
	needle, err := vibejson.BuildIndex([]byte(`"t3"`), make([]vibejson.IndexEntry, 0, 8))
	if err != nil {
		t.Fatal(err)
	}

	for _, compacted := range []bool{false, true} {
		label := "heap"
		if compacted {
			label = "compacted"
		}
		t.Run(label, func(t *testing.T) {
			c := buildFixture(t, compacted)
			snap, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			hitKey := []byte("k0123")
			missKey := []byte("missing")
			compiledHit := snap.CompileKey(hitKey)
			compiledMiss := snap.CompileKey(missKey)
			var cache ShapeCache
			rawDst := make([]vibejson.RawValue, 0, count)
			floatDst := make([]float64, 0, count)
			validDst := make([]bool, 0, count)
			keysDst := make([]string, 0, count)
			locsDst := make([]Location, 0, count)
			masksDst := make([]Mask, 0, 16)

			// Warm cache and collect valid row locations.
			rawDst = snap.AppendField(rawDst[:0], "tag", &cache)
			floatDst, validDst = snap.AppendFieldFloat64(floatDst[:0], validDst[:0], "score", &cache)
			_ = snap.ReduceFieldFloat64("score", &cache)
			locsDst, err = snap.AppendIndexRows(locsDst[:0], "by_tag", needle)
			if err != nil || len(locsDst) == 0 {
				t.Fatalf("AppendIndexRows warmup: len=%d err=%v", len(locsDst), err)
			}
			rows := append([]Location(nil), locsDst...)

			checks := []struct {
				name string
				fn   func()
			}{
				{"GetRaw_hit", func() { _, _ = snap.GetRaw(hitKey) }},
				{"GetRaw_miss", func() { _, _ = snap.GetRaw(missKey) }},
				{"GetRawKey_hit", func() { _, _ = snap.GetRawKey(compiledHit) }},
				{"GetRawKey_miss", func() { _, _ = snap.GetRawKey(compiledMiss) }},
				{"Chunks", func() { _ = snap.Chunks() }},
				{"AppendRowKeys", func() { keysDst = snap.AppendRowKeys(keysDst[:0], rows) }},
				{"AppendField", func() { rawDst = snap.AppendField(rawDst[:0], "tag", &cache) }},
				{"AppendFieldRows", func() { rawDst = snap.AppendFieldRows(rawDst[:0], rows, "tag", &cache) }},
				{"AppendFieldFloat64", func() { floatDst, validDst = snap.AppendFieldFloat64(floatDst[:0], validDst[:0], "score", &cache) }},
				{"ReduceFieldFloat64", func() { _ = snap.ReduceFieldFloat64("score", &cache) }},
				{"AppendPointer", func() { rawDst, _ = snap.AppendPointer(rawDst[:0], ptr) }},
				{"AppendPointerRows", func() { rawDst, _ = snap.AppendPointerRows(rawDst[:0], rows, ptr) }},
				{"AppendIndexKeys", func() { keysDst, _ = snap.AppendIndexKeys(keysDst[:0], "by_tag", needle) }},
				{"AppendIndexRows", func() { locsDst, _ = snap.AppendIndexRows(locsDst[:0], "by_tag", needle) }},
				{"AppendIndexMasks", func() { masksDst, _ = snap.AppendIndexMasks(masksDst[:0], "by_tag", needle) }},
				{"AppendIndexCandidateMasks", func() { masksDst, _ = snap.AppendIndexCandidateMasks(masksDst[:0], "by_tag", needle) }},
			}
			for _, tc := range checks {
				if allocs := testing.AllocsPerRun(50, tc.fn); allocs != 0 {
					t.Errorf("%s/%s allocated %v allocs/op, want 0", label, tc.name, allocs)
				}
			}
		})
	}
}

func TestZeroAllocKeyAndValueInterners(t *testing.T) {
	doc := []byte(`{"id":1,"name":"alice","region":"us-east-1","status":"active","tier":"enterprise"}`)
	for _, hashKeys := range []bool{false, true} {
		idx, err := vibejson.BuildIndexOptions(doc, make([]vibejson.IndexEntry, 0, len(doc)+2), document.IndexOptions{HashKeys: hashKeys})
		if err != nil {
			t.Fatal(err)
		}
		var ki KeyInterner
		ids := make([]uint32, 0, len(idx.Entries))
		ids = ki.AppendKeyIDs(ids[:0], idx)
		if allocs := testing.AllocsPerRun(100, func() {
			ids = ki.AppendKeyIDs(ids[:0], idx)
		}); allocs != 0 {
			t.Fatalf("KeyInterner.AppendKeyIDs(hashKeys=%v) allocated %v allocs/op, want 0", hashKeys, allocs)
		}
	}

	var vi ValueInterner
	rawVal := []byte(`"enterprise"`)
	_ = vi.Intern(rawVal)
	_ = vi.InternString(`"us-east-1"`)
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = vi.Lookup(rawVal)
		_ = vi.Intern(rawVal)
		_ = vi.InternString(`"us-east-1"`)
	}); allocs != 0 {
		t.Fatalf("ValueInterner warm lookup/intern allocated %v allocs/op, want 0", allocs)
	}
}

func TestCompactStructSizes(t *testing.T) {
	if reflect.TypeOf(uintptr(0)).Size() != 8 {
		t.Skip("64-bit size budgets only")
	}
	checks := []struct {
		name string
		got  uintptr
		max  uintptr
	}{
		{"Segment", reflect.TypeOf(Segment{}).Size(), 304},
		{"Chunk", reflect.TypeOf(Chunk{}).Size(), 448},
		{"StateOptions", reflect.TypeOf(StateOptions{}).Size(), 32},
		{"storeChunkLeaf", reflect.TypeOf(storeChunkLeaf{}).Size(), 128},
		{"storeIndexPostingNode", reflect.TypeOf(storeIndexPostingNode{}).Size(), 256},
	}
	for _, tc := range checks {
		t.Logf("sizeof(%s) = %d B (budget <= %d B)", tc.name, tc.got, tc.max)
		if tc.got > tc.max {
			t.Errorf("sizeof(%s) = %d B, exceeds compact budget %d B", tc.name, tc.got, tc.max)
		}
	}
}

func BenchmarkStoreMappedKeyLookup(b *testing.B) {
	const count = 4096
	builder, err := NewBuilder(Options{ShapeTapes: true})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, count)
	keyBytes := make([][]byte, count)
	for i := range count {
		keys[i] = fmt.Sprintf("user:%06d", i)
		keyBytes[i] = []byte(keys[i])
		if err := builder.Append(keyBytes[i], fmt.Appendf(nil, `{"id":%d,"score":%d,"active":true}`, i, i*3)); err != nil {
			b.Fatal(err)
		}
	}
	c, err := builder.Build()
	if err != nil {
		b.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for i := 0; i < b.N; i++ {
		if raw, ok := snap.GetRaw(keyBytes[i&(count-1)]); ok {
			sink += len(raw.Bytes())
		}
	}
	_ = sink
}

func BenchmarkStoreTemplateFieldScan(b *testing.B) {
	const count = 2048
	builder, err := NewBuilder(Options{})
	if err != nil {
		b.Fatal(err)
	}
	for i := range count {
		doc := fmt.Appendf(nil, `{"id":%d,"name":"u%04d","score":%d.25,"meta":{"region":"us-%d"}}`, i, i, i, i%8)
		if err := builder.Append([]byte(fmt.Sprintf("k:%06d", i)), doc); err != nil {
			b.Fatal(err)
		}
	}
	c, err := builder.Build()
	if err != nil {
		b.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	ptr, err := vibejson.CompilePointer("/meta/region")
	if err != nil {
		b.Fatal(err)
	}
	b.Run("AppendField", func(b *testing.B) {
		var cache ShapeCache
		dst := make([]vibejson.RawValue, 0, count)
		dst = snap.AppendField(dst[:0], "name", &cache)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst = snap.AppendField(dst[:0], "name", &cache)
		}
	})
	b.Run("AppendFieldFloat64", func(b *testing.B) {
		var cache ShapeCache
		dst := make([]float64, 0, count)
		valid := make([]bool, 0, count)
		dst, valid = snap.AppendFieldFloat64(dst[:0], valid[:0], "score", &cache)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, valid = snap.AppendFieldFloat64(dst[:0], valid[:0], "score", &cache)
		}
	})
	b.Run("AppendPointer", func(b *testing.B) {
		dst := make([]vibejson.RawValue, 0, count)
		dst, _ = snap.AppendPointer(dst[:0], ptr)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, _ = snap.AppendPointer(dst[:0], ptr)
		}
	})
}

func BenchmarkStorePackedIndexLookup(b *testing.B) {
	const count = 4096
	builder, err := NewBuilder(Options{ShapeTapes: true})
	if err != nil {
		b.Fatal(err)
	}
	for i := range count {
		doc := fmt.Appendf(nil, `{"id":%d,"bucket":"b%04d"}`, i, i)
		if err := builder.Append([]byte(fmt.Sprintf("k:%06d", i)), doc); err != nil {
			b.Fatal(err)
		}
	}
	c, err := builder.Build()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := c.CreateIndex(IndexDefinition{Name: "by_bucket", Paths: []string{"/bucket"}}); err != nil {
		b.Fatal(err)
	}
	for {
		info, err := c.BackfillIndex("by_bucket", 0)
		if err != nil {
			b.Fatal(err)
		}
		if info.State == IndexReady {
			break
		}
	}
	snap, err := c.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	needles := make([]vibejson.Index, 64)
	for i := range needles {
		idx, err := vibejson.BuildIndex(fmt.Appendf(nil, `"b%04d"`, i*63), make([]vibejson.IndexEntry, 0, 8))
		if err != nil {
			b.Fatal(err)
		}
		needles[i] = idx
	}
	b.Run("CandidateMasks", func(b *testing.B) {
		dst := make([]Mask, 0, 8)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, err = snap.AppendIndexCandidateMasks(dst[:0], "by_bucket", needles[i&63])
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Rows", func(b *testing.B) {
		dst := make([]Location, 0, 8)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, err = snap.AppendIndexRows(dst[:0], "by_bucket", needles[i&63])
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkStoreTinIncrementalUpdate(b *testing.B) {
	const count = 512
	c := &Table{}
	for i := range count {
		doc := fmt.Appendf(nil, `{"body":"document %d alpha beta gamma delta epsilon zeta"}`, i)
		if _, err := c.Put(fmt.Appendf(nil, "d%04d", i), doc); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := c.CreateIndex(IndexDefinition{Name: "body_tin", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		b.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := c.TinIndex(snap, "body_tin"); err != nil {
		b.Fatal(err)
	}
	docs := [][]byte{
		[]byte(`{"body":"updated needle alpha beta"}`),
		[]byte(`{"body":"revised target gamma delta"}`),
	}
	key := []byte("d0000")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Put(key, docs[i&1]); err != nil {
			b.Fatal(err)
		}
		snap, err = c.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := c.TinIndex(snap, "body_tin"); err != nil {
			b.Fatal(err)
		}
	}
}
