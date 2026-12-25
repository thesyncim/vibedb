package query

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestFlatScanMatchesGetRawTrusted(t *testing.T) {
	docs := [][]byte{
		[]byte(`{"id":1,"grp":42,"val":999,"body":"hello \"world\" \\ end"}`),
		[]byte(`{ "id" : 2 , "a" : [1,{"x":true},null] , "a" : 77 }`),
		[]byte(`{"0":"zero","neg":-123.45e+2,"ok":false,"nil":null}`),
		[]byte(`{}`),
		[]byte(`{"a\u0062":123,"ab":456}`),
		[]byte(`["zero","one"]`),
		[]byte(`"primitive"`),
		[]byte(`{"broken":`),
		[]byte(`{"nested":{"k":1},"k":"top"}`),
		[]byte(`{"k":1,"k":2,"k":3}`),
	}
	keys := []string{"id", "grp", "val", "body", "a", "ab", "0", "neg", "ok", "nil", "k", "missing"}
	ptrs := make([]vibejson.CompiledPointer, len(keys))
	for i, k := range keys {
		p, err := vibejson.CompilePointer("/" + k)
		if err != nil {
			t.Fatal(err)
		}
		ptrs[i] = p
	}
	for di, doc := range docs {
		for ki, key := range keys {
			want, wantOK, wantErr := ptrs[ki].GetRawTrusted(doc)
			if wantErr != nil {
				continue
			}
			got, gotFound, ok := flatScanSingleKey(doc, key)
			if !ok {
				continue
			}
			if gotFound != wantOK || string(got.Src) != string(want.Src) {
				t.Fatalf("doc[%d]=%q key=%q: got=(%q,%v) want=(%q,%v)",
					di, doc, key, got.Src, gotFound, want.Src, wantOK)
			}
		}
		// Multi-key scan check.
		subKeys := []string{"id", "grp", "val", "body", "a", "k", "missing"}
		subPtrs := make([]vibejson.CompiledPointer, len(subKeys))
		for i, k := range subKeys {
			p, _ := vibejson.CompilePointer("/" + k)
			subPtrs[i] = p
		}
		out := make([]vibejson.RawValue, len(subKeys))
		if flatScanMultiKeys(doc, subKeys, out) {
			for i, p := range subPtrs {
				want, wantOK, err := p.GetRawTrusted(doc)
				if err != nil {
					continue
				}
				if !wantOK {
					want = vibejson.RawValue{}
				}
				if string(out[i].Src) != string(want.Src) {
					t.Fatalf("multi doc[%d]=%q key=%q: got=%q want=%q",
						di, doc, subKeys[i], out[i].Src, want.Src)
				}
			}
		}
	}
}

func TestFlatScanZeroAllocs(t *testing.T) {
	doc := []byte(`{"id":42,"grp":7,"val":9999,"body":"distributed consensus raft log"}`)
	keys := []string{"id", "grp", "val", "body"}
	out := make([]vibejson.RawValue, len(keys))
	if allocs := alloctest.PerRun(100, func() {
		if _, found, ok := flatScanSingleKey(doc, "val"); !ok || !found {
			t.Fatal(found, ok)
		}
	}); allocs != 0 {
		t.Fatalf("flatScanSingleKey allocated %.2f times per run, want 0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		if !flatScanMultiKeys(doc, keys, out) {
			t.Fatal("expected flat multi scan ok")
		}
	}); allocs != 0 {
		t.Fatalf("flatScanMultiKeys allocated %.2f times per run, want 0", allocs)
	}
}

func buildJSONSpool(tb testing.TB, docs [][]byte) relationSpool {
	tb.Helper()
	var s relationSpool
	if err := s.beginGrow(len(docs), 1); err != nil {
		tb.Fatal(err)
	}
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		tb.Fatal(err)
	}
	for i, doc := range docs {
		slabID, off, dst := s.allocGrowSpan(len(doc), &frame)
		copy(dst, doc)
		s.columns[0].cells[i] = s.makeCell(kindContainer, len(doc) != 0, slabID, off, uint32(len(doc)))
	}
	s.rows = len(docs)
	s.plannedData = s.dataBytes()
	return s
}

func BenchmarkRelationExecuteDirect(b *testing.B) {
	rng := rand.New(rand.NewPCG(42, 99))
	const itemN = 10_000
	const catN = 200
	const joinN = 20_000

	items := make([][]byte, itemN)
	for i := range itemN {
		items[i] = fmt.Appendf(nil,
			`{"id":%d,"grp":%d,"val":%d,"body":"distributed consensus raft linearizable log"}`,
			i+1, i%catN, rng.IntN(1_000_000),
		)
	}
	cats := make([][]byte, catN)
	for i := range catN {
		cats[i] = fmt.Appendf(nil, `{"id":%d,"region":"r%d"}`, i, i%8)
	}
	itemSpool := buildJSONSpool(b, items)
	catSpool := buildJSONSpool(b, cats)

	// Simulate join indirection over categories (20,000 rows referencing 200 cats).
	var joinCatSpool relationSpool
	catRows := make([]int32, joinN)
	for i := range joinN {
		catRows[i] = int32(i % catN)
	}
	joinCatSpool.columns = []spoolColumn{{owner: &catSpool}}
	joinCatSpool.pairs.from = []pairedColumn{{
		values:  catSpool.columns[0].cells,
		owner:   &catSpool,
		rows:    catRows,
		pending: true,
	}}
	joinCatSpool.rows = joinN

	keys := []string{"id", "grp", "val", "body"}
	ptrs := make([]vibejson.CompiledPointer, len(keys))
	for i, k := range keys {
		p, err := vibejson.CompilePointer("/" + k)
		if err != nil {
			b.Fatal(err)
		}
		ptrs[i] = p
	}
	regionPtr, err := vibejson.CompilePointer("/region")
	if err != nil {
		b.Fatal(err)
	}
	dsts := make([][]vibejson.RawValue, len(keys))
	for i := range dsts {
		dsts[i] = make([]vibejson.RawValue, itemN)
	}
	metas := make([]relationColMeta, len(keys))
	grpIdx := make([]int, len(keys))
	for i := range keys {
		metas[i] = relationColMeta{col: i, ordinal: 0, suffix: ptrs[i], flatKey: keys[i], isFlat: true}
		grpIdx[i] = i
	}

	b.Run("4cols_10k/GetRawTrusted_4passes", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for k := range keys {
				for row := range itemN {
					val, ok, err := ptrs[k].GetRawTrusted(items[row])
					if err != nil || !ok {
						b.Fatal(err, ok)
					}
					dsts[k][row] = val
				}
			}
		}
	})
	b.Run("4cols_10k/extractRelationFlatGroup_1pass", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := extractRelationFlatGroup(&itemSpool, 0, keys, dsts, metas, grpIdx, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	joinDst := make([]vibejson.RawValue, joinN)
	b.Run("join_cat_20kx200/GetRawTrusted", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for row := range joinN {
				val, ok, err := regionPtr.GetRawTrusted(cats[catRows[row]])
				if err != nil || !ok {
					b.Fatal(err, ok)
				}
				joinDst[row] = val
			}
		}
	})
	b.Run("join_cat_20kx200/appendRelationPathColumn_cached", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			joinDst, err = appendRelationPathColumn(joinDst[:0], &joinCatSpool, 0, regionPtr, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
