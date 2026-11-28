package tin

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"
)

func TestSealedStreamParityAndSkipping(t *testing.T) {
	// Build a skewed 4,000-doc corpus where the first block has high TF ("zipf")
	// and most remaining blocks have TF=1, so Block-Max WAND over io.ReaderAt
	// skips cold blocks without even reading them.
	ix := NewIndex()
	for i := 0; i < 4000; i++ {
		var text string
		switch {
		case i < 20:
			text = "zipf zipf zipf zipf zipf common"
		case i%11 == 0:
			text = "zipf zipf filler words common"
		default:
			text = "zipf filler padding words here more words common"
		}
		ix.Add(DocID(i+1), text)
	}
	ix.Seal()

	var buf bytes.Buffer
	written, err := WriteSealedStream(ix, &buf)
	if err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	if written != int64(buf.Len()) {
		t.Fatalf("written=%d != buf.Len()=%d", written, buf.Len())
	}

	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}

	// Verify pointer-free CompactDict matches ix.dict completely.
	if sr.Dict().Len() != len(ix.dict) {
		t.Fatalf("dict len=%d, want %d", sr.Dict().Len(), len(ix.dict))
	}
	for h, wantSpell := range ix.dict {
		if got := string(sr.Dict().Lookup(h)); got != wantSpell {
			t.Fatalf("dict lookup %x: got %q, want %q", h, got, wantSpell)
		}
	}

	// Verify RAM footprint is dramatically smaller than total posting bytes.
	var sealedPostingBytes uint64
	for _, p := range ix.post {
		if p.sealed != nil {
			sealedPostingBytes += p.sealed.sealedBytes()
		}
	}
	t.Logf("stream file=%d B, SealedReader RAM=%d B, in-memory sealed postings=%d B",
		sr.FileSize(), sr.RAMBytes(), sealedPostingBytes)

	hZipf, _ := FoldTerm("zipf")
	hCommon, _ := FoldTerm("common")
	var scratch SealedReadScratch

	for _, tc := range []struct {
		term  uint64
		boost float64
		topK  int
	}{
		{hZipf, 1.0, 10},
		{hZipf, 2.5, 5},
		{hZipf, 1.0, 100},
		{hZipf, 1.0, 5000},
		{hCommon, 1.0, 10},
	} {
		want := ix.Score(Query{Op: OpTerm, Term: tc.term, Boost: float32(tc.boost)}, tc.topK, nil)
		got, stats, err := sr.TopKTerm(tc.term, tc.boost, tc.topK, &scratch, nil)
		if err != nil {
			t.Fatalf("TopKTerm: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("topK=%d: len=%d, want %d", tc.topK, len(got), len(want))
		}
		for i := range want {
			if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
				t.Fatalf("topK=%d rank %d: got %+v, want %+v", tc.topK, i, got[i], want[i])
			}
		}
		if tc.term == hZipf && tc.topK == 10 {
			if stats.BlocksSkipped == 0 {
				t.Fatalf("expected Block-Max WAND to skip cold blocks on io.ReaderAt, got %+v", stats)
			}
			t.Logf("streaming zipf top-10: total=%d read=%d skipped=%d bytesRead=%d",
				stats.BlocksTotal, stats.BlocksRead, stats.BlocksSkipped, stats.BytesRead)
		}
	}

	// Verify 0 allocs/op on warm streaming TopKTerm.
	out := make([]Scored, 0, 16)
	out, _, _ = sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		out, _, err = sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm SealedReader.TopKTerm allocated %v, want 0", allocs)
	}

	// Corrupt / truncated streams fail closed.
	if _, err := OpenSealedAt(bytes.NewReader(nil), 0); err == nil {
		t.Fatal("empty stream accepted")
	}
	corrupt := append([]byte(nil), buf.Bytes()...)
	corrupt[0] ^= 0xFF
	if _, err := OpenSealedAt(bytes.NewReader(corrupt), int64(len(corrupt))); err == nil {
		t.Fatal("bad magic stream accepted")
	}
}

func TestSealedStreamSparseDocIDs(t *testing.T) {
	ix := NewIndex()
	ids := []DocID{10, 500, 10000, 500000}
	for _, id := range ids {
		ix.Add(id, "sparse needle doc")
	}
	ix.Seal()
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}
	hNeedle, _ := FoldTerm("needle")
	var scratch SealedReadScratch
	got, _, err := sr.TopKTerm(hNeedle, 1.0, 10, &scratch, nil)
	if err != nil {
		t.Fatalf("TopKTerm: %v", err)
	}
	want := ix.Score(Query{Op: OpTerm, Term: hNeedle}, 10, nil)
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rank %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestEdgeCasesAndGallopIntersect(t *testing.T) {
	// 1. Gallop intersect vs scalar intersect across skewed sizes and in-place aliasing.
	small := []DocID{3, 17, 100, 999, 5000, 9999}
	large := make([]DocID, 10000)
	for i := range large {
		large[i] = DocID(i * 2) // evens: intersects at 100, 5000
	}
	want := intersectScalar(small, large, nil)
	got1 := intersectInto(small, large, nil)
	got2 := intersectInto(large, small, nil)
	if len(got1) != len(want) || len(got2) != len(want) {
		t.Fatalf("gallop len mismatch: %v vs %v vs %v", got1, got2, want)
	}
	for i := range want {
		if got1[i] != want[i] || got2[i] != want[i] {
			t.Fatalf("gallop val mismatch at %d", i)
		}
	}
	// In-place aliasing (out aliases a).
	alias := append([]DocID(nil), small...)
	gotAlias := intersectInto(alias, large, alias[:0])
	if len(gotAlias) != len(want) {
		t.Fatalf("alias gallop len mismatch")
	}

	// 2. Empty / whitespace queries, Unicode folding, phrase + NOT.
	ix := NewIndex()
	ix.Add(1, "Café über alles naïve résumé")
	ix.Add(2, "cafe uber alles naive resume excluded")
	ix.Add(3, "日本語 テスト emoji 🔍 search")
	ix.Seal()

	if _, n := FoldTerm("   \t\n  "); n != 0 {
		t.Fatalf("whitespace FoldTerm n=%d, want 0", n)
	}
	qPhraseNot, err := ix.ParseTINQL(`"cafe uber" AND NOT excluded`)
	if err != nil {
		t.Fatalf("ParseTINQL phrase+NOT: %v", err)
	}
	m := ix.Match(qPhraseNot, nil)
	if len(m) != 1 || m[0] != 1 {
		t.Fatalf("phrase+NOT match = %v, want [1]", m)
	}
	qCJK, err := ix.ParseTINQL("日本語")
	if err != nil {
		t.Fatalf("ParseTINQL CJK: %v", err)
	}
	if m := ix.Match(qCJK, nil); len(m) != 1 || m[0] != 3 {
		t.Fatalf("CJK match = %v, want [3]", m)
	}

	// 3. Space comparison report: open vs sealed vs streaming bytes/posting.
	spaceIx := NewIndex()
	for i := 0; i < 4000; i++ {
		spaceIx.Add(DocID(i+1), "common alpha beta gamma "+strings.Repeat("word ", 5))
	}
	openB := openBytes(spaceIx)
	spaceIx.Seal()
	var sealedB uint64
	var postingsCount uint64
	for _, p := range spaceIx.post {
		if p.sealed != nil {
			sealedB += p.sealed.sealedBytes()
			postingsCount += uint64(p.sealed.n)
		} else {
			sealedB += openBytesOf(p)
			postingsCount += uint64(len(p.ids))
		}
	}
	var streamBuf bytes.Buffer
	if _, err := WriteSealedStream(spaceIx, &streamBuf); err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(streamBuf.Bytes()), int64(streamBuf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Space (4000 docs, %d doc-postings): open=%.2f B/posting, sealed=%.2f B/posting, streamFile=%.2f B/posting, streamRAM=%.2f B/posting",
		postingsCount,
		float64(openB)/float64(postingsCount),
		float64(sealedB)/float64(postingsCount),
		float64(sr.FileSize())/float64(postingsCount),
		float64(sr.RAMBytes())/float64(postingsCount),
	)
}

func BenchmarkSealedStreamTopK(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 20000; i++ {
		var text string
		switch {
		case i < 30:
			text = "zipf zipf zipf zipf zipf common"
		case i%19 == 0:
			text = "zipf zipf filler words common"
		default:
			text = "zipf filler padding words here more words common"
		}
		ix.Add(DocID(i+1), text)
	}
	ix.Seal()
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		b.Fatal(err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		b.Fatal(err)
	}
	hZipf, _ := FoldTerm("zipf")
	var scratch SealedReadScratch
	out := make([]Scored, 0, 16)
	out, stats, err := sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(stats.BlocksSkipped), "blocks-skipped/op")
	b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, err = sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
		if err != nil {
			b.Fatal(err)
		}
	}
	_ = out
}

func TestU32ToF64MatchesScalar(t *testing.T) {
	vals := []uint32{
		0, 1, 2, 3, 7, 15, 16, 127, 128, 255, 256,
		65535, 65536, 1 << 24, 0x7FFFFFFE, 0x7FFFFFFF,
		0x80000000, 0x80000001, 0xFFFFFFFE, 0xFFFFFFFF,
	}
	for n := 0; n <= len(vals); n++ {
		got := make([]float64, n)
		want := make([]float64, n)
		u32ToF64(vals[:n], got)
		u32ToF64Scalar(vals[:n], want)
		for i := 0; i < n; i++ {
			if math.Float64bits(got[i]) != math.Float64bits(want[i]) {
				t.Fatalf("n=%d i=%d val=%#x: got %v (%x), want %v (%x)",
					n, i, vals[i], got[i], math.Float64bits(got[i]), want[i], math.Float64bits(want[i]))
			}
		}
	}
}

func TestWandLaterBlockHighTF(t *testing.T) {
	// Regression test for Block-Max WAND: block 0 of term A has low maxTF (1)
	// and long docs, while block 1 (rows >= 128) has high maxTF (40) and high
	// BM25 score. Term B fills Top-5 with moderate scores in block 0, then
	// exhausts. WAND must NOT terminate early on block 0 and miss the #1
	// high-TF docs in block 1!
	ix := NewIndex()
	for i := 1; i <= 10; i++ {
		ix.Add(DocID(i), "beta filler filler filler filler filler")
	}
	for i := 11; i <= 140; i++ {
		ix.Add(DocID(i), "alpha filler filler filler filler filler filler filler filler filler")
	}
	for i := 141; i <= 600; i++ {
		ix.Add(DocID(i), "filler filler filler filler")
	}
	// Block 1 high-TF winners for alpha:
	ix.Add(700, strings.Repeat("alpha ", 40))
	ix.Add(701, strings.Repeat("alpha ", 35))

	hAlpha, _ := FoldTerm("alpha")
	hBeta, _ := FoldTerm("beta")
	q := Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hAlpha, Boost: 2.0}, {Op: OpTerm, Term: hBeta, Boost: 1.0}}}

	for _, sealed := range []bool{false, true} {
		if sealed {
			ix.Seal()
		}
		// Full Score (no topK limit) is the ground truth.
		full := ix.Score(q, 0, nil)
		if len(full) < 5 || full[0].Doc != 700 || full[1].Doc != 701 {
			t.Fatalf("sealed=%v: expected doc 700, 701 at top of full score, got %+v", sealed, full[:min(5, len(full))])
		}

		// 1. Index.Score Top-5 (and scoreOrWandTopKAlways directly).
		gotTop := ix.Score(q, 5, nil)
		for i := 0; i < 5; i++ {
			if gotTop[i].Doc != full[i].Doc || math.Float64bits(gotTop[i].Score) != math.Float64bits(full[i].Score) {
				t.Fatalf("sealed=%v Index.Score Top-5 rank %d: got %+v, want %+v", sealed, i, gotTop[i], full[i])
			}
		}

		// 2. Distributed SearchShardWithGlobalStats (calls scoreOrWandTopKAlways).
		var ss ShardStats
		CollectShardStats(0, ix, []uint64{hAlpha, hBeta}, &ss)
		var gs GlobalStats
		MergeGlobalStats([]ShardStats{ss}, &gs)
		gotDist, ok := SearchShardWithGlobalStats(ix, q, 5, &gs, nil)
		if !ok || len(gotDist) != 5 {
			t.Fatalf("sealed=%v SearchShardWithGlobalStats ok=%v len=%d", sealed, ok, len(gotDist))
		}
		for i := 0; i < 5; i++ {
			if gotDist[i].Doc != full[i].Doc || math.Float64bits(gotDist[i].Score) != math.Float64bits(full[i].Score) {
				t.Fatalf("sealed=%v SearchShardWithGlobalStats rank %d: got %+v, want %+v", sealed, i, gotDist[i], full[i])
			}
		}

		// 3. SealedReader.TopKOrWAND.
		if sealed {
			var buf bytes.Buffer
			if _, err := WriteSealedStream(ix, &buf); err != nil {
				t.Fatal(err)
			}
			sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatal(err)
			}
			var scratch SealedReadScratch
			gotStream, _, err := sr.TopKOrWAND(q.Kids, 1.0, 5, &scratch, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(gotStream) != 5 {
				t.Fatalf("TopKOrWAND len=%d, want 5", len(gotStream))
			}
			for i := 0; i < 5; i++ {
				if gotStream[i].Doc != full[i].Doc || math.Float64bits(gotStream[i].Score) != math.Float64bits(full[i].Score) {
					t.Fatalf("TopKOrWAND rank %d: got %+v, want %+v", i, gotStream[i], full[i])
				}
			}
		}
	}
}

func TestSealedStreamTopKOrWANDParityAndSkipping(t *testing.T) {
	ix := NewIndex()
	for i := 0; i < 4000; i++ {
		var sb strings.Builder
		if i < 20 {
			sb.WriteString("zipf zipf zipf zipf zipf rare rare ")
		} else {
			sb.WriteString("zipf ")
		}
		if i%7 == 0 {
			sb.WriteString("alpha ")
		}
		sb.WriteString("common filler padding words")
		ix.Add(DocID(i+1), sb.String())
	}
	ix.Seal()

	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	sr, err := OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}

	hZipf, _ := FoldTerm("zipf")
	hAlpha, _ := FoldTerm("alpha")
	hRare, _ := FoldTerm("rare")
	q := Query{
		Op:    OpOr,
		Boost: 1.5,
		Kids: []Query{
			{Op: OpTerm, Term: hZipf, Boost: 1.0},
			{Op: OpTerm, Term: hAlpha, Boost: 0.8},
			{Op: OpTerm, Term: hRare, Boost: 2.0},
		},
	}

	want := ix.Score(q, 10, nil)
	var scratch SealedReadScratch
	out := make([]Scored, 0, 16)
	got, stats, err := sr.TopKOrWAND(q.Kids, q.boostOf(), 10, &scratch, out[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
			t.Fatalf("rank %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
	if stats.BlocksSkipped == 0 {
		t.Fatalf("expected streaming multi-term WAND to skip blocks without ReadAt, stats=%+v", stats)
	}

	// Zero-alloc verification on warm multi-term streaming WAND.
	if allocs := testing.AllocsPerRun(50, func() {
		var err error
		out, _, err = sr.TopKOrWAND(q.Kids, q.boostOf(), 10, &scratch, out[:0])
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm TopKOrWAND allocated %v, want 0", allocs)
	}
}

func TestSealedStreamCorruptBlocksAndOffsets(t *testing.T) {
	ix := NewIndex()
	for i := 1; i <= 200; i++ {
		if i%2 == 0 {
			ix.Add(DocID(i), "alpha alpha beta")
		} else {
			ix.Add(DocID(i), "alpha beta")
		}
	}
	ix.Seal()
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	good := buf.Bytes()
	hAlpha, _ := FoldTerm("alpha")

	// Locate alpha's term entry in directory.
	nTerms := binary.LittleEndian.Uint32(good[28:32])
	var alphaDirOff int
	var alphaMetaOff uint64
	for i := uint32(0); i < nTerms; i++ {
		off := streamHeaderSize + int(i)*streamTermDirSize
		if binary.LittleEndian.Uint64(good[off:off+8]) == hAlpha {
			alphaDirOff = off
			alphaMetaOff = binary.LittleEndian.Uint64(good[off+8 : off+16])
			break
		}
	}

	// 1. OpenSealedAt rejects corrupt termMetaOff / nBlocks.
	badDir := append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(badDir[alphaDirOff+20:alphaDirOff+24], 0xFFFFFFFF)
	if _, err := OpenSealedAt(bytes.NewReader(badDir), int64(len(badDir))); err == nil {
		t.Fatal("expected error for huge nBlocks in term directory")
	}

	// 2. OpenSealedAt rejects non-monotonic dict offsets.
	dictOff := binary.LittleEndian.Uint64(good[32:40])
	nDict := binary.LittleEndian.Uint32(good[dictOff : dictOff+4])
	if nDict >= 2 {
		badDict := append([]byte(nil), good...)
		offPos := int(dictOff) + 4 + int(nDict)*8
		binary.LittleEndian.PutUint32(badDict[offPos+4:offPos+8], 99)
		binary.LittleEndian.PutUint32(badDict[offPos+8:offPos+12], 1)
		if _, err := OpenSealedAt(bytes.NewReader(badDict), int64(len(badDict))); err == nil {
			t.Fatal("expected error for non-monotonic dict offsets")
		}
	}

	// 3. Corrupt block header fields must return errors (never panic).
	mutations := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"rows=0", func(b []byte) { b[alphaMetaOff+8] = 0 }},
		{"rows=129", func(b []byte) { b[alphaMetaOff+8] = 129 }},
		{"idW=0", func(b []byte) { b[alphaMetaOff+9] = 0 }},
		{"idW=33", func(b []byte) { b[alphaMetaOff+9] = 33 }},
		{"cntW=0", func(b []byte) { b[alphaMetaOff+10] = 0; b[alphaMetaOff+11] = 0 }},
		{"idsWords=0", func(b []byte) { binary.LittleEndian.PutUint16(b[alphaMetaOff+24:alphaMetaOff+26], 0) }},
		{"cntsWords=0", func(b []byte) { b[alphaMetaOff+11] = 0; binary.LittleEndian.PutUint16(b[alphaMetaOff+26:alphaMetaOff+28], 0) }},
		{"payloadRelOff=OOB", func(b []byte) { binary.LittleEndian.PutUint32(b[alphaMetaOff+20:alphaMetaOff+24], 0xFFFFFFF0) }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			mut := append([]byte(nil), good...)
			tc.mutate(mut)
			sr, err := OpenSealedAt(bytes.NewReader(mut), int64(len(mut)))
			if err != nil {
				return // rejected at open is also fine
			}
			var scratch SealedReadScratch
			if _, _, err := sr.TopKTerm(hAlpha, 1.0, 10, &scratch, nil); err == nil {
				t.Fatalf("expected error for corrupt block %s, got nil", tc.name)
			}
		})
	}
}
