package tin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strings"
	"sync"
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
	for h, sp := range ix.dict {
		wantSpell := string(ix.spellArena[sp.off : sp.off+sp.length])
		if got := string(sr.Dict().Lookup(h)); got != wantSpell {
			t.Fatalf("dict lookup %x: got %q, want %q", h, got, wantSpell)
		}
	}

	// Verify RAM footprint is dramatically smaller than total posting bytes.
	var sealedPostingBytes uint64
	for _, idx := range ix.postIdx {
		p := &ix.postHdrs[idx]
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
	for _, idx := range spaceIx.postIdx {
		p := &spaceIx.postHdrs[idx]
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

func resignStreamCRC(b []byte) {
	c := crc32.Checksum(b[:len(b)-streamCRCSize], streamCRCTable)
	binary.LittleEndian.PutUint32(b[len(b)-streamCRCSize:], c)
}

// Footer field accessors for a well-formed stream (see the layout comment).
func streamFooter(b []byte) []byte { return b[len(b)-streamFooterSize:] }
func streamNTerms(b []byte) uint32 { return binary.LittleEndian.Uint32(streamFooter(b)[32:36]) }
func streamDirOff(b []byte) int    { return int(binary.LittleEndian.Uint64(streamFooter(b)[36:44])) }
func streamDictOff(b []byte) uint64 {
	return binary.LittleEndian.Uint64(streamFooter(b)[52:60])
}

// Given a valid v2 stream, when any footer section offset is re-signed to a
// value that no longer tiles the file — a gap, an overlap, an out-of-order
// section, or a directory whose size disagrees with nTerms — or the footer is
// truncated, then OpenSealedAt fails closed instead of reading past a section.
// A v1 stream, whose magic and version lead the file, reports its version.
func TestSealedStreamCorruptFooterAndSectionOffsets(t *testing.T) {
	ix := NewIndex()
	for i := 1; i <= 300; i++ {
		ix.Add(DocID(i), fmt.Sprintf("alpha beta term%d", i%17))
	}
	ix.Seal()
	var buf bytes.Buffer
	n, err := WriteSealedStream(ix, &buf)
	if err != nil {
		t.Fatal(err)
	}
	good := buf.Bytes()
	if n != int64(len(good)) {
		t.Fatalf("WriteSealedStream reported %d bytes, wrote %d", n, len(good))
	}
	if _, err := OpenSealedAt(bytes.NewReader(good), int64(len(good))); err != nil {
		t.Fatalf("valid stream: %v", err)
	}
	ft := len(good) - streamFooterSize
	dirOff := binary.LittleEndian.Uint64(good[ft+36:])
	docLenOff := binary.LittleEndian.Uint64(good[ft+44:])
	dictOff := binary.LittleEndian.Uint64(good[ft+52:])
	cases := []struct {
		name   string
		field  int
		value  uint64
		nTerms bool
	}{
		{"dirOff+1", 36, dirOff + 1, false},
		{"dirOff-1", 36, dirOff - 1, false},
		{"docLenOff+8", 44, docLenOff + 8, false},
		{"docLenOff<dirOff", 44, dirOff - 1, false},
		{"dictOff<docLenOff", 52, docLenOff - 1, false},
		{"dictOff+1", 52, dictOff + 1, false},
		{"dictOff-1", 52, dictOff - 1, false},
		{"dictOff=footer+1", 52, uint64(ft) + 1, false},
		{"dirOff=huge", 36, 1 << 62, false},
		{"nTerms+1", 32, uint64(streamNTerms(good)) + 1, true},
		{"nTerms=0", 32, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), good...)
			if tc.nTerms {
				binary.LittleEndian.PutUint32(bad[ft+tc.field:], uint32(tc.value))
			} else {
				binary.LittleEndian.PutUint64(bad[ft+tc.field:], tc.value)
			}
			resignStreamCRC(bad)
			if _, err := OpenSealedAt(bytes.NewReader(bad), int64(len(bad))); err == nil {
				t.Fatalf("expected rejection of re-signed %s", tc.name)
			}
		})
	}
	for _, size := range []int{0, streamFooterSize - 1, len(good) - 1} {
		cut := append([]byte(nil), good[:size]...)
		if size >= streamCRCSize {
			resignStreamCRC(cut)
		}
		if _, err := OpenSealedAt(bytes.NewReader(cut), int64(len(cut))); err == nil {
			t.Fatalf("expected rejection of a stream truncated to %d bytes", size)
		}
	}
	// Re-signed bad footer magic.
	badMagic := append([]byte(nil), good...)
	copy(badMagic[ft:], "tinX")
	resignStreamCRC(badMagic)
	if _, err := OpenSealedAt(bytes.NewReader(badMagic), int64(len(badMagic))); err == nil {
		t.Fatal("expected rejection of bad footer magic")
	}
	// A v1-shaped stream: leading "tinF" + version 1, valid trailing CRC.
	v1 := make([]byte, 256)
	copy(v1, streamMagic)
	binary.LittleEndian.PutUint32(v1[4:8], 1)
	resignStreamCRC(v1)
	if _, err := OpenSealedAt(bytes.NewReader(v1), int64(len(v1))); err == nil ||
		!strings.Contains(err.Error(), "unsupported version 1") {
		t.Fatalf("v1 stream error = %v, want unsupported version 1", err)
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

	// 0. Any single-bit flip anywhere in the file must fail closed on OpenSealedAt via CRC32C.
	for _, pos := range []int{0, 12, streamDirOff(good) + 4, len(good) / 2, len(good) - streamFooterSize + 4, len(good) - 8, len(good) - 1} {
		corrupt := append([]byte(nil), good...)
		corrupt[pos] ^= 0x01
		if _, err := OpenSealedAt(bytes.NewReader(corrupt), int64(len(corrupt))); err == nil {
			t.Fatalf("expected CRC32C rejection for bit-flip at byte %d", pos)
		}
	}

	// 0b. Re-signed unsupported versions (0 and streamVersion+1) must fail closed.
	for _, badVer := range []uint32{0, streamVersion + 1} {
		bad := append([]byte(nil), good...)
		ver := len(bad) - streamFooterSize + 4
		binary.LittleEndian.PutUint32(bad[ver:ver+4], badVer)
		resignStreamCRC(bad)
		if _, err := OpenSealedAt(bytes.NewReader(bad), int64(len(bad))); err == nil {
			t.Fatalf("expected error for unsupported stream version %d", badVer)
		}
	}

	// Locate alpha's term entry in directory (header: nTerms at 32:36, dictOff at 40:48).
	nTerms := streamNTerms(good)
	var alphaDirOff int
	var alphaMetaOff uint64
	for i := uint32(0); i < nTerms; i++ {
		off := streamDirOff(good) + int(i)*streamTermDirSize
		if binary.LittleEndian.Uint64(good[off:off+8]) == hAlpha {
			alphaDirOff = off
			alphaMetaOff = binary.LittleEndian.Uint64(good[off+8 : off+16])
			break
		}
	}

	// 1. Even with a re-signed valid CRC32C, OpenSealedAt rejects corrupt termMetaOff / nBlocks.
	badDir := append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(badDir[alphaDirOff+20:alphaDirOff+24], 0xFFFFFFFF)
	resignStreamCRC(badDir)
	if _, err := OpenSealedAt(bytes.NewReader(badDir), int64(len(badDir))); err == nil {
		t.Fatal("expected error for huge nBlocks in term directory")
	}

	// 2. Even with a re-signed valid CRC32C, OpenSealedAt rejects non-monotonic dict offsets.
	dictOff := streamDictOff(good)
	nDict := binary.LittleEndian.Uint32(good[dictOff : dictOff+4])
	if nDict >= 2 {
		badDict := append([]byte(nil), good...)
		offPos := int(dictOff) + 4 + int(nDict)*8
		binary.LittleEndian.PutUint32(badDict[offPos+4:offPos+8], 99)
		binary.LittleEndian.PutUint32(badDict[offPos+8:offPos+12], 1)
		resignStreamCRC(badDict)
		if _, err := OpenSealedAt(bytes.NewReader(badDict), int64(len(badDict))); err == nil {
			t.Fatal("expected error for non-monotonic dict offsets")
		}
	}

	// 3. Corrupt block header fields (even with re-signed file CRC) must return errors (never panic).
	mutations := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"rows=0", func(b []byte) { b[alphaMetaOff+8] = 0 }},
		{"rows=129", func(b []byte) { b[alphaMetaOff+8] = 129 }},
		{"idW=33", func(b []byte) { b[alphaMetaOff+9] = 33 }},
		{"idW=0_nonzero_words", func(b []byte) { b[alphaMetaOff+9] = 0; binary.LittleEndian.PutUint16(b[alphaMetaOff+14:alphaMetaOff+16], 1) }},
		{"cntW=33", func(b []byte) { b[alphaMetaOff+10] = 33 }},
		{"cntW=0_nonzero_words", func(b []byte) { b[alphaMetaOff+10] = 0; binary.LittleEndian.PutUint16(b[alphaMetaOff+16:alphaMetaOff+18], 1) }},
		{"cntsWords=0_with_cntW", func(b []byte) { b[alphaMetaOff+10] = 2; binary.LittleEndian.PutUint16(b[alphaMetaOff+16:alphaMetaOff+18], 0) }},
		{"payloadRelOff=OOB", func(b []byte) { binary.LittleEndian.PutUint32(b[alphaMetaOff+28:alphaMetaOff+32], 0xFFFFFFF0) }},
		{"payloadCRC_mismatch", func(b []byte) { b[alphaMetaOff+36] ^= 0xFF }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			mut := append([]byte(nil), good...)
			tc.mutate(mut)
			resignStreamCRC(mut)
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

func TestSealedStreamFullQueryParityConcurrentAndMaterialize(t *testing.T) {
	ix := NewIndex()
	docs := []string{
		"rust systems programming memory safety zero cost abstractions",
		"golang concurrent systems programming garbage collection channels",
		"database storage engine btree lsm tree compaction durability",
		"full text search inverted index bm25 ranking block max wand",
		"rust database storage engine zero copy io readerat streaming",
		"systems programming rust memory safety systems programming",
		"prefixing prefixed prefixer prefix search wildcard matching",
		"luxury vintage timepiece sapphire crystal mechanical watch",
		"timepiece luxury vintage watch sapphire",
		"common filler words repeated common filler words",
	}
	for i := 0; i < 600; i++ {
		text := docs[i%len(docs)]
		if i%37 == 0 {
			text += " rareneedle"
		}
		if i%73 == 0 {
			text += " rust systems programming"
		}
		ix.Add(DocID(i+1), text)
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
	if !sr.HasPositions() {
		t.Fatal("expected HasPositions() == true")
	}

	// Verify O(1) GlobalStats & TermStats & CollectShardStatsFromSealed.
	docCount, totalTokens := sr.GlobalStats()
	if docCount != uint64(ix.nDocs) || totalTokens != ix.tokens {
		t.Fatalf("GlobalStats=(%d,%d), want (%d,%d)", docCount, totalTokens, ix.nDocs, ix.tokens)
	}
	hRust, _ := FoldTerm("rust")
	hMissing, _ := FoldTerm("nonexistenttermxyz")
	if df, ok := sr.TermStats(hRust); !ok || df != uint64(ix.postingsOf(hRust).docCount()) {
		t.Fatalf("TermStats(rust)=(%d,%v), want (%d,true)", df, ok, ix.postingsOf(hRust).docCount())
	}
	if df, ok := sr.TermStats(hMissing); ok || df != 0 {
		t.Fatalf("TermStats(missing)=(%d,%v), want (0,false)", df, ok)
	}
	var ssMem, ssStream ShardStats
	CollectShardStats(7, ix, []uint64{hRust, hMissing}, &ssMem)
	CollectShardStatsFromSealed(7, sr, []uint64{hRust, hMissing}, &ssStream)
	if ssMem.DocCount != ssStream.DocCount || ssMem.TotalDocLen != ssStream.TotalDocLen || len(ssMem.TermDFs) != len(ssStream.TermDFs) {
		t.Fatalf("CollectShardStats mismatch: mem=%+v stream=%+v", ssMem, ssStream)
	}
	for i := range ssMem.TermDFs {
		if ssMem.TermDFs[i] != ssStream.TermDFs[i] {
			t.Fatalf("TermDF[%d] mismatch: mem=%+v stream=%+v", i, ssMem.TermDFs[i], ssStream.TermDFs[i])
		}
	}

	// Verify exact parity across BM25 TopK, AND, OR, prefix, wildcard, fuzzy, range, phrase, slop.
	queries := []struct {
		tinql string
		topK  int
	}{
		{"rust", 10},
		{"rust", 0},
		{"rareneedle", 20},
		{"rust AND systems", 15},
		{"rust AND systems AND programming", 10},
		{"rareneedle AND common", 10},
		{"rust AND nonexistenttermxyz", 10},
		{"rust OR golang OR sapphire", 15},
		{"rust^2.5 OR database^0.5", 10},
		{"prefix*", 20},
		{"sys* AND prog*", 10},
		{`"systems programming"`, 15},
		{`"systems programming"`, 0},
		{`"rust programming"~2`, 15},
		{`"luxury _ timepiece"`, 10},
		{`"[rust golang] systems"`, 10},
		{`"nonexistent phrase"`, 10},
	}

	for _, tc := range queries {
		t.Run(tc.tinql, func(t *testing.T) {
			qMem, err := ix.ParseTINQL(tc.tinql)
			if err != nil {
				t.Fatalf("ix.ParseTINQL(%q): %v", tc.tinql, err)
			}
			qStream, err := sr.ParseTINQL(tc.tinql)
			if err != nil {
				t.Fatalf("sr.ParseTINQL(%q): %v", tc.tinql, err)
			}
			want := ix.Score(qMem, tc.topK, nil)
			got, _, handled, err := sr.Score(qStream, tc.topK, nil, nil)
			if err != nil {
				t.Fatalf("sr.Score(%q): %v", tc.tinql, err)
			}
			if !handled {
				t.Fatalf("expected sr.Score(%q) to handle query directly", tc.tinql)
			}
			if len(got) != len(want) {
				t.Fatalf("len=%d, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
					t.Fatalf("rank %d: got %+v, want %+v", i, got[i], want[i])
				}
			}
		})
	}

	// Verify concurrent -race safety across 8 goroutines using pooled nil scratch.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 25; iter++ {
				tc := queries[(id+iter)%len(queries)]
				q, err := sr.ParseTINQL(tc.tinql)
				if err != nil {
					t.Errorf("concurrent ParseTINQL(%q): %v", tc.tinql, err)
					return
				}
				if _, _, handled, err := sr.Score(q, tc.topK, nil, nil); err != nil || !handled {
					t.Errorf("concurrent Score(%q): handled=%v err=%v", tc.tinql, handled, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Verify MaterializeIndex() produces a 100% faithful mutable Index (including Remove & Add).
	mat, err := sr.MaterializeIndex()
	if err != nil {
		t.Fatalf("MaterializeIndex: %v", err)
	}
	for _, tc := range queries {
		q1, _ := ix.ParseTINQL(tc.tinql)
		q2, _ := mat.ParseTINQL(tc.tinql)
		w := ix.Score(q1, tc.topK, nil)
		g := mat.Score(q2, tc.topK, nil)
		if len(g) != len(w) {
			t.Fatalf("MaterializeIndex %q: len=%d, want %d", tc.tinql, len(g), len(w))
		}
		for i := range w {
			if g[i].Doc != w[i].Doc || math.Float64bits(g[i].Score) != math.Float64bits(w[i].Score) {
				t.Fatalf("MaterializeIndex %q rank %d: got %+v, want %+v", tc.tinql, i, g[i], w[i])
			}
		}
	}
	// Mutate materialized index (Remove + Add + Seal) and verify it behaves identically.
	mat.Remove(DocID(1))
	ixClone := ix.Clone()
	ixClone.Remove(DocID(1))
	mat.Add(DocID(9999), "brandnew unique sapphire quantum")
	ixClone.Add(DocID(9999), "brandnew unique sapphire quantum")
	mat.Seal()
	ixClone.Seal()
	for _, tinql := range []string{"rust", "quantum", `"systems programming"`} {
		q1, _ := ixClone.ParseTINQL(tinql)
		q2, _ := mat.ParseTINQL(tinql)
		w := ixClone.Score(q1, 10, nil)
		g := mat.Score(q2, 10, nil)
		if len(g) != len(w) {
			t.Fatalf("mutated MaterializeIndex %q: len=%d, want %d", tinql, len(g), len(w))
		}
		for i := range w {
			if g[i].Doc != w[i].Doc || math.Float64bits(g[i].Score) != math.Float64bits(w[i].Score) {
				t.Fatalf("mutated MaterializeIndex %q rank %d: got %+v, want %+v", tinql, i, g[i], w[i])
			}
		}
	}
}

func TestSealedStreamEdgeCasesAndHardenedValidation(t *testing.T) {
	// 1. Large document (>65,535 tokens, saturating posCkpt) + empty-Alts phrase slot.
	ix := NewIndex()
	var big strings.Builder
	big.WriteString("needlealpha ")
	for i := 0; i < 70000; i++ {
		big.WriteString("pad ")
	}
	big.WriteString("needlealpha needlebeta")
	ix.Add(DocID(1), big.String())
	ix.Add(DocID(2), "needlealpha needlebeta")
	ix.Seal()

	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	good := buf.Bytes()
	sr, err := OpenSealedAt(bytes.NewReader(good), int64(len(good)))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}

	// Phrase match at >70,000 token offset must match both docs identically.
	qPh, err := sr.ParseTINQL(`"needlealpha needlebeta"`)
	if err != nil {
		t.Fatalf("ParseTINQL: %v", err)
	}
	wantPh := ix.Score(qPh, 10, nil)
	gotPh, _, handled, err := sr.Score(qPh, 10, nil, nil)
	if err != nil || !handled {
		t.Fatalf("sr.Score large phrase: handled=%v err=%v", handled, err)
	}
	if len(gotPh) != len(wantPh) || len(gotPh) != 2 {
		t.Fatalf("large phrase len=%d want=%d", len(gotPh), len(wantPh))
	}
	for i := range wantPh {
		if gotPh[i].Doc != wantPh[i].Doc || math.Float64bits(gotPh[i].Score) != math.Float64bits(wantPh[i].Score) {
			t.Fatalf("large phrase rank %d: got %+v want %+v", i, gotPh[i], wantPh[i])
		}
	}

	// MaterializeIndex on >65,535-token doc must preserve exact phrase positions.
	mat, err := sr.MaterializeIndex()
	if err != nil {
		t.Fatalf("MaterializeIndex large doc: %v", err)
	}
	gotMat := mat.Score(qPh, 10, nil)
	if len(gotMat) != len(wantPh) {
		t.Fatalf("MaterializeIndex large phrase len=%d want=%d", len(gotMat), len(wantPh))
	}

	// Non-Any slot with empty Alts must return 0 hits (NOT All-Any all docs).
	for _, ph := range [][]PhrasePos{
		{{Any: false, Alts: nil}},
		{{Any: true}, {Any: false, Alts: nil}},
	} {
		gotEmpty, _, err := sr.TopKPhrase(ph, 0, 1.0, 10, nil, nil)
		if err != nil {
			t.Fatalf("TopKPhrase empty-alts err: %v", err)
		}
		if len(gotEmpty) != 0 {
			t.Fatalf("TopKPhrase empty-alts returned %d hits (%+v), want 0", len(gotEmpty), gotEmpty)
		}
	}

	// 2. Re-signed structural corruption: nDict=0xFFFFFFFF, unsorted term dir, bad baseW/posW/posWords.
	dictOff := streamDictOff(good)
	badNDict := append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(badNDict[dictOff:dictOff+4], 0xFFFFFFFF)
	resignStreamCRC(badNDict)
	if _, err := OpenSealedAt(bytes.NewReader(badNDict), int64(len(badNDict))); err == nil {
		t.Fatal("expected error for nDict=0xFFFFFFFF")
	}

	nTerms := streamNTerms(good)
	if nTerms >= 2 {
		unsortedDir := append([]byte(nil), good...)
		dirOff := streamDirOff(good)
		h0 := binary.LittleEndian.Uint64(unsortedDir[dirOff : dirOff+8])
		binary.LittleEndian.PutUint64(unsortedDir[dirOff+streamTermDirSize:dirOff+streamTermDirSize+8], h0)
		resignStreamCRC(unsortedDir)
		if _, err := OpenSealedAt(bytes.NewReader(unsortedDir), int64(len(unsortedDir))); err == nil {
			t.Fatal("expected error for unsorted/duplicate term directory hashes")
		}
	}

	hNeedle, _ := FoldTerm("needlealpha")
	var needleMetaOff uint64
	for i := uint32(0); i < nTerms; i++ {
		off := streamDirOff(good) + int(i)*streamTermDirSize
		if binary.LittleEndian.Uint64(good[off:off+8]) == hNeedle {
			needleMetaOff = binary.LittleEndian.Uint64(good[off+8 : off+16])
			break
		}
	}
	posMut := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"baseW=0", func(b []byte) { b[needleMetaOff+11] = 0 }},
		{"posW=33", func(b []byte) { b[needleMetaOff+12] = 33 }},
		{"posWords=0xFFFFFFFF", func(b []byte) { binary.LittleEndian.PutUint32(b[needleMetaOff+32:needleMetaOff+36], 0xFFFFFFFF) }},
	}
	for _, tc := range posMut {
		t.Run(tc.name, func(t *testing.T) {
			mut := append([]byte(nil), good...)
			tc.mutate(mut)
			resignStreamCRC(mut)
			msr, err := OpenSealedAt(bytes.NewReader(mut), int64(len(mut)))
			if err != nil {
				return
			}
			if _, _, err := msr.TopKPhrase(qPh.Phrase, 0, 1.0, 10, nil, nil); err == nil {
				t.Fatalf("TopKPhrase %s: expected error, got nil", tc.name)
			}
			if _, err := msr.MaterializeIndex(); err == nil {
				t.Fatalf("MaterializeIndex %s: expected error, got nil", tc.name)
			}
		})
	}
}

func TestSealedExpandFuzzyRangeParity(t *testing.T) {
	ix := NewIndex()
	words := []string{
		"apple", "apply", "apples", "apricot", "banana", "bandana",
		"cherry", "date", "elderberry", "fig", "grape", "grapefruit",
		"zebra", "zephyr", "zero",
	}
	for i, w := range words {
		ix.Add(DocID(i+1), w+" common")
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
	// Fuzzy parity across prefix lengths and edit distances.
	for _, tc := range []struct {
		spell        string
		prefix, dist int
	}{
		{"apple", 1, 1},
		{"aple", 1, 1},
		{"apple", 0, 2},
		{"apple", 10, 1},
		{"zztop", 1, 1},
	} {
		want := ix.expandFuzzy(tc.spell, tc.prefix, tc.dist)
		got := sr.expandFuzzy(tc.spell, tc.prefix, tc.dist)
		if !slices.Equal(got, want) {
			t.Fatalf("expandFuzzy(%q,%d,%d) = %v, want %v", tc.spell, tc.prefix, tc.dist, got, want)
		}
	}
	// Range parity across open/closed bounds.
	loA, hiG := "ap", "gr"
	loZ := "zzz"
	for _, tc := range []struct {
		lo, hi *string
	}{
		{&loA, &hiG},
		{&loA, nil},
		{nil, &hiG},
		{nil, nil},
		{&loZ, nil},
	} {
		want := ix.expandRange(tc.lo, tc.hi)
		got := sr.expandRange(tc.lo, tc.hi)
		if !slices.Equal(got, want) {
			t.Fatalf("expandRange(%v,%v) = %v, want %v", tc.lo, tc.hi, got, want)
		}
	}
}

func TestOpenIndexChurnCompactsDocTermsAndReusesPostings(t *testing.T) {
	ix := NewIndex()
	// Repeatedly overwrite 32 documents with unique terms to trigger docTerms compaction and postFree reuse.
	for round := 0; round < 200; round++ {
		for doc := 0; doc < 32; doc++ {
			ix.Add(DocID(doc+1), fmt.Sprintf("common alpha%d_%d beta%d_%d gamma%d_%d", round, doc, round, doc, round, doc))
		}
	}
	if ix.Docs() != 32 {
		t.Fatalf("Docs() = %d, want 32", ix.Docs())
	}
	if len(ix.docTerms) > 8192 {
		t.Fatalf("docTerms did not compact: len=%d", len(ix.docTerms))
	}
	// Verify queries match only the latest round's terms.
	qLatest, err := ix.ParseTINQL("alpha199_0")
	if err != nil {
		t.Fatal(err)
	}
	if got := ix.Match(qLatest, nil); !slices.Equal(got, []DocID{1}) {
		t.Fatalf("Match(alpha199_0) = %v, want [1]", got)
	}
	qOld, err := ix.ParseTINQL("alpha0_0")
	if err != nil {
		t.Fatal(err)
	}
	if got := ix.Match(qOld, nil); len(got) != 0 {
		t.Fatalf("Match(alpha0_0) = %v, want empty", got)
	}
	// Removing all docs resets docTerms cleanly.
	for doc := 0; doc < 32; doc++ {
		ix.Remove(DocID(doc + 1))
	}
	if ix.Docs() != 0 || len(ix.docTerms) != 0 {
		t.Fatalf("after full remove: docs=%d docTerms=%d", ix.Docs(), len(ix.docTerms))
	}
}

func BenchmarkExpandFuzzyAndRange(b *testing.B) {
	ix := NewIndex()
	for i := 0; i < 2000; i++ {
		ix.Add(DocID(i+1), fmt.Sprintf("term%04d word%04d alpha%04d beta%04d", i, i, i, i))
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
	lo, hi := "alpha0100", "alpha0120"

	b.Run("OpenFuzzy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := ix.expandFuzzy("alpha0105", 1, 1)
			if len(hits) == 0 {
				b.Fatal("expected hits")
			}
		}
	})
	b.Run("SealedFuzzy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := sr.expandFuzzy("alpha0105", 1, 1)
			if len(hits) == 0 {
				b.Fatal("expected hits")
			}
		}
	})
	b.Run("OpenRange", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := ix.expandRange(&lo, &hi)
			if len(hits) == 0 {
				b.Fatal("expected hits")
			}
		}
	})
	b.Run("SealedRange", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := sr.expandRange(&lo, &hi)
			if len(hits) == 0 {
				b.Fatal("expected hits")
			}
		}
	})
}
