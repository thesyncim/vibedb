package pgfts

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
)

func TestBP128DeltaOverlayBufferOverwriteSafe(t *testing.T) {
	d := NewBP128DeltaOverlay(10)
	var v TSVector
	ToTSVectorBytesInto(&v, ConfigSimple, []byte("alpha bravo charlie delta"))
	id := d.AddTSVector(&v)
	if id != 10 {
		t.Fatalf("AddTSVector id=%d want 10", id)
	}

	// Overwrite every byte of the caller's TSVector arena in place.
	for i := range v.Arena {
		v.Arena[i] = 'z'
	}
	// Also reuse v for a completely different document.
	ToTSVectorBytesInto(&v, ConfigSimple, []byte("quebec yankee zulu"))
	d.AddTSVector(&v)

	if tid := d.lookupTerm([]byte("alpha")); tid < 0 {
		t.Fatal("expected alpha to remain indexed after caller arena overwrite")
	}
	if tid := d.lookupTerm([]byte("charlie")); tid < 0 {
		t.Fatal("expected charlie to remain indexed after caller arena overwrite")
	}
	if got := d.lookupTerm([]byte("zzzzz")); got >= 0 {
		t.Fatalf("unexpected corrupted term zzzzz in overlay: tid=%d", got)
	}

	// Merge into an empty base and verify exact counts survive arena mutation.
	base := NewBP128Builder(ConfigSimple).Build()
	merged := MergeBP128Delta(base, d)
	var sc BP128Scratch
	for _, term := range []string{"alpha", "bravo", "charlie", "delta", "quebec", "yankee", "zulu"} {
		q := mustParseTSQuery(t, term)
		cnt, ok, err := merged.CountExactInto(q, &sc, nil)
		if err != nil || !ok || cnt != 1 {
			t.Fatalf("term %q: count=%d ok=%v err=%v, want 1", term, cnt, ok, err)
		}
	}
	if got := merged.TermDF([]byte("zzzzz")); got != 0 {
		t.Fatalf("TermDF(zzzzz)=%d want 0", got)
	}
}

func TestBP128PostingNodeOverflowRoundTrip(t *testing.T) {
	var overflow []bp128Posting
	cases := []struct {
		baseDocs uint32
		docID    uint32
		tf       uint32
	}{
		{0, 0, 1},
		{100, 105, 4095},             // max inline tf
		{100, 105, 4096},             // overflow tf
		{100, 105, 100000},           // large overflow tf
		{0, bp128PostMaxSlot, 7},     // max inline slot
		{0, bp128PostMaxSlot + 1, 7}, // overflow slot
		{500, 500 + bp128PostMaxSlot + 99, 50000},
		{100, 100, 0}, // overflow tf=0
	}
	for i, tc := range cases {
		var node bp128DeltaPostingNode
		node, overflow = encodeBP128PostingNode(tc.baseDocs, tc.docID, tc.tf, overflow)
		gotDoc, gotTF := decodeBP128PostingNode(node, tc.baseDocs, overflow)
		if gotDoc != tc.docID || gotTF != tc.tf {
			t.Fatalf("case %d: got (%d, %d), want (%d, %d)", i, gotDoc, gotTF, tc.docID, tc.tf)
		}
	}

	// End-to-end AddTSVector + search + merge with high TF (> 4095).
	d := NewBP128DeltaOverlay(0)
	highPos := make([]PosEntry, 4200)
	for i := range highPos {
		highPos[i] = MakePosEntry(uint16(i+1), WeightD)
	}
	v := &TSVector{
		Arena: []byte("burst"),
		Entries: []LexemeEntry{{
			ArenaOff: 0,
			ArenaLen: 5,
			PosOff:   0,
			PosLen:   uint32(len(highPos)),
		}},
		Positions: highPos,
	}
	docID := d.AddTSVector(v)
	if docID != 0 {
		t.Fatalf("docID=%d want 0", docID)
	}
	if len(d.postOverflow) != 1 {
		t.Fatalf("expected 1 overflow posting, got %d", len(d.postOverflow))
	}
	base := NewBP128Builder(ConfigSimple).Build()
	merged := MergeBP128Delta(base, d)
	if merged.DocLen(0) != uint32(len(highPos)) {
		t.Fatalf("DocLen(0)=%d want %d", merged.DocLen(0), len(highPos))
	}
	var sc BP128Scratch
	cnt, ok, err := merged.CountExactInto(mustParseTSQuery(t, "burst"), &sc, nil)
	if err != nil || !ok || cnt != 1 {
		t.Fatalf("burst count=%d ok=%v err=%v want 1", cnt, ok, err)
	}
	// Verify overflow list is cleared on Reset.
	d.Reset(merged.NumDocs())
	if len(d.postOverflow) != 0 {
		t.Fatalf("postOverflow not reset: len=%d", len(d.postOverflow))
	}
}

func TestBP128TermDictInternResetAndGrow(t *testing.T) {
	var dict bp128TermDict
	const n = 4096
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf("term_%05d", i))
	}
	for i, k := range keys {
		tid, added := dict.Intern(k)
		if !added || tid != i {
			t.Fatalf("Intern(%q) = (%d, %v), want (%d, true)", k, tid, added, i)
		}
	}
	// Duplicate interning returns existing ID without growing.
	for i, k := range keys {
		tid, added := dict.Intern(k)
		if added || tid != i {
			t.Fatalf("re-Intern(%q) = (%d, %v), want (%d, false)", k, tid, added, i)
		}
		if !bytes.Equal(dict.Get(tid), k) {
			t.Fatalf("Get(%d)=%q want %q", tid, dict.Get(tid), k)
		}
	}
	dict.Reset()
	if dict.Len() != 0 {
		t.Fatalf("Len after Reset = %d, want 0", dict.Len())
	}
	allocs := testing.AllocsPerRun(5, func() {
		dict.Reset()
		for _, k := range keys[:256] {
			dict.Intern(k)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm bp128TermDict Reset+Intern allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestBP128DeltaOverlayRetainedHeap(t *testing.T) {
	const docs = DefaultBP128DeltaMaxDocs
	ftsDocs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
		"secondary index postings delta encoding prefix dictionary lookup btree",
		"full text ranking inverted list block max wand topk fusion scoring",
		"sparse lexical retrieval learned weights inverted posting list query",
		"memory pool slab allocator pointer free garbage collection pause latency",
	}
	vecs := make([]TSVector, docs)
	for i := range docs {
		txt := fmt.Sprintf("%s u%d t%d k%d", ftsDocs[i%len(ftsDocs)], i, i%500, i%200)
		ToTSVectorBytesInto(&vecs[i], ConfigSimple, []byte(txt))
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	d := NewBP128DeltaOverlay(0)
	for i := range vecs {
		d.AddTSVector(&vecs[i])
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("BP128DeltaOverlay(%d highcard docs, %d unique terms, %d postings): HeapAlloc delta=%d B (%.1f KiB)",
		docs, d.termDict.Len(), len(d.postPool), retained, float64(retained)/1024.0)
	runtime.KeepAlive(d)
}

func BenchmarkBP128DeltaOverlayIngestWarm(b *testing.B) {
	const docs = DefaultBP128DeltaMaxDocs
	ftsDocs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
	}
	vecs := make([]TSVector, docs)
	for i := range docs {
		txt := fmt.Sprintf("%s u%d t%d", ftsDocs[i%len(ftsDocs)], i, i%500)
		ToTSVectorBytesInto(&vecs[i], ConfigSimple, []byte(txt))
	}
	d := NewBP128DeltaOverlay(0)
	for i := range vecs {
		d.AddTSVector(&vecs[i])
	}
	d.Reset(0)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		d.Reset(0)
		for i := range vecs {
			d.AddTSVector(&vecs[i])
		}
	}
}

func BenchmarkBP128BuilderBuild(b *testing.B) {
	const docs = 1000
	ftsDocs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
	}
	vecs := make([]TSVector, docs)
	for i := range docs {
		txt := fmt.Sprintf("%s u%d t%d", ftsDocs[i%len(ftsDocs)], i, i%250)
		ToTSVectorBytesInto(&vecs[i], ConfigSimple, []byte(txt))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		builder := NewBP128Builder(ConfigSimple)
		for i := range vecs {
			builder.AddTSVector(&vecs[i])
		}
		idx := builder.Build()
		benchIntSink = idx.NumTerms()
	}
}
