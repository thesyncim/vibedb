package tin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func TestInlineHapaxEncodingZeroReadAtAndParity(t *testing.T) {
	ix := NewIndex()
	// Normal docs with multi-doc terms, single-doc multi-occ terms, and hapax terms.
	for i := 0; i < 300; i++ {
		text := fmt.Sprintf("common alpha unique%03da unique%03db", i, i)
		if i == 10 {
			text += " repeatonce repeatonce"
		}
		if i == 25 {
			// Large position > 65535 for an inline hapax.
			text = strings.Repeat("pad ", 66000) + "farhapaxa farhapaxb"
		}
		ix.Add(DocID(i+1), text)
	}
	// Hapax whose DocID exceeds uint32 must stay out-of-line (never truncated).
	highDoc := DocID(uint64(math.MaxUint32) + 7)
	ix.Add(highDoc, "highdochapax common")

	// Open and sealed serialization must be bit-for-bit identical.
	var openBuf bytes.Buffer
	if _, err := WriteSealedStream(ix, &openBuf); err != nil {
		t.Fatalf("WriteSealedStream open: %v", err)
	}
	ix.Seal()
	var sealedBuf bytes.Buffer
	if _, err := WriteSealedStream(ix, &sealedBuf); err != nil {
		t.Fatalf("WriteSealedStream sealed: %v", err)
	}
	if !bytes.Equal(openBuf.Bytes(), sealedBuf.Bytes()) {
		t.Fatalf("open stream (%d B) != sealed stream (%d B)", openBuf.Len(), sealedBuf.Len())
	}
	raw := sealedBuf.Bytes()

	cr := &countingReaderAt{r: bytes.NewReader(raw)}
	sr, err := OpenSealedAt(cr, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}

	// Verify inline eligibility classification.
	checkInline := func(word string, wantInline bool) {
		t.Helper()
		h, _ := FoldTerm(word)
		e, ok := sr.findTerm(h)
		if !ok {
			t.Fatalf("term %q missing", word)
		}
		if e.isInlineHapax() != wantInline {
			t.Fatalf("term %q isInlineHapax=%v, want %v (entry=%+v)", word, e.isInlineHapax(), wantInline, e)
		}
	}
	checkInline("unique042a", true)
	checkInline("unique042b", true)
	checkInline("farhapaxa", true)
	checkInline("farhapaxb", true)
	checkInline("repeatonce", false)   // df==1, occ==2
	checkInline("highdochapax", false) // docID > MaxUint32
	checkInline("common", false)       // df > 1

	// Every hapax-only query must issue ZERO ReadAt syscalls and match ix bit-for-bit.
	hapaxQueries := []string{
		`unique042a`,
		`farhapaxa`,
		`unique042a OR unique099a`,
		`unique042a AND unique042b`,
		`unique042a AND unique099a`,
		`"unique042a unique042b"`,
		`"farhapaxa farhapaxb"`,
		`"unique042b unique042a"`,
		`unique042a NEAR/1 unique042b`,
		`unique042a IN FIRST 5 WORDS`,
		`unique042a AND NOT unique099a`,
		`AT LEAST 2 OF [unique042a unique042b unique099a]`,
	}
	var sc SealedReadScratch
	for _, input := range hapaxQueries {
		q, err := sr.ParseTINQL(input)
		if err != nil {
			t.Fatalf("ParseTINQL(%q): %v", input, err)
		}
		cr.calls.Store(0)
		gotScore, stats, err := sr.Score(q, 10, &sc, nil)
		if err != nil {
			t.Fatalf("Score(%q): %v", input, err)
		}
		if cr.calls.Load() != 0 {
			t.Fatalf("Score(%q): issued %d ReadAt calls, want 0", input, cr.calls.Load())
		}
		if stats.BytesRead != 0 || stats.BlocksRead != 0 {
			t.Fatalf("Score(%q): stats=%+v, want 0 I/O", input, stats)
		}
		if d := scoredBitsEqual(gotScore, ix.Score(q, 10, nil)); d != "" {
			t.Fatalf("Score(%q): %s", input, d)
		}

		cr.calls.Store(0)
		gotMatch, err := sr.Match(q, &sc, nil)
		if err != nil {
			t.Fatalf("Match(%q): %v", input, err)
		}
		if cr.calls.Load() != 0 {
			t.Fatalf("Match(%q): issued %d ReadAt calls, want 0", input, cr.calls.Load())
		}
		if !slices.Equal(gotMatch, ix.Match(q, nil)) {
			t.Fatalf("Match(%q) = %v, want %v", input, gotMatch, ix.Match(q, nil))
		}

		cr.calls.Store(0)
		gotSt, err := sr.RefreshScoreStats(q, nil, &sc)
		if err != nil {
			t.Fatalf("RefreshScoreStats(%q): %v", input, err)
		}
		if cr.calls.Load() != 0 {
			t.Fatalf("RefreshScoreStats(%q): issued %d ReadAt calls, want 0", input, cr.calls.Load())
		}
		wantSt := ix.RefreshScoreStats(q, nil)
		if gotSt.nDocs != wantSt.nDocs || math.Float64bits(gotSt.avg) != math.Float64bits(wantSt.avg) || len(gotSt.idfs) != len(wantSt.idfs) {
			t.Fatalf("RefreshScoreStats(%q): got %+v, want %+v", input, gotSt, wantSt)
		}
	}

	// Mixed hapax + multi-block + highDocID + occ==2 queries must match ix bit-for-bit.
	mixedQueries := []string{
		`unique042a OR common`,
		`unique042a AND common`,
		`common AND unique042a`,
		`"alpha unique042a"`,
		`repeatonce`,
		`repeatonce AND common`,
		`highdochapax`,
		`highdochapax AND common`,
		`highdochapax OR unique042a`,
	}
	for _, input := range mixedQueries {
		q, err := sr.ParseTINQL(input)
		if err != nil {
			t.Fatalf("ParseTINQL(%q): %v", input, err)
		}
		checkSourceParity(t, input, ix, sr, q, nil)
	}

	// Layered tombstoning & delta over inline hapax must issue 0 ReadAt on hapax terms.
	dead := (*Tombstones)(nil).Derive()
	lay := NewLayered(sr).Derive(dead)
	TombstoneLayers(dead, []*Layered{lay}, DocID(43)) // kills unique042a/b
	lay.Add(DocID(999), "unique042a brandnew")
	lay.Freeze()
	ixLay := ix.Clone()
	ixLay.Remove(DocID(43))
	ixLay.Add(DocID(999), "unique042a brandnew")
	ixLay.Seal()
	for _, input := range []string{`unique042a`, `unique042b`, `unique010a`, `unique042a OR unique010a`, `unique042b AND unique010a`} {
		q, err := lay.ParseTINQL(input)
		if err != nil {
			t.Fatalf("lay.ParseTINQL(%q): %v", input, err)
		}
		cr.calls.Store(0)
		checkViewParity(t, "layered "+input, ixLay, lay, q, &sc)
		if cr.calls.Load() != 0 {
			t.Fatalf("layered %q issued %d ReadAt calls, want 0", input, cr.calls.Load())
		}
	}

	// MaterializeIndex preserves hapax, high-docID, and large-pos terms identically.
	mat, err := sr.MaterializeIndex()
	if err != nil {
		t.Fatalf("MaterializeIndex: %v", err)
	}
	for _, input := range append(hapaxQueries, mixedQueries...) {
		q, err := mat.ParseTINQL(input)
		if err != nil {
			t.Fatalf("mat.ParseTINQL(%q): %v", input, err)
		}
		if d := scoredBitsEqual(mat.Score(q, 10, nil), ix.Score(q, 10, nil)); d != "" {
			t.Fatalf("MaterializeIndex %q: %s", input, d)
		}
	}
}

// buildV1OutOfLineStream writes ix as a legacy v1 .tinF stream without
// streamFileFlagInlineHapax so backward-compatibility with v1 files is tested.
func buildV1OutOfLineStream(t *testing.T, ix *Index) []byte {
	t.Helper()
	ix.rlockSorted()
	defer ix.mu.RUnlock()

	termHashes := make([]uint64, 0, ix.postIdx.Len())
	ix.postIdx.ForEach(func(h uint64, idx uint32) {
		if ix.postHdrs[idx].docCount() > 0 {
			termHashes = append(termHashes, h)
		}
	})
	slices.Sort(termHashes)

	var buf bytes.Buffer
	sw := &streamWriter{w: &buf, buf: make([]byte, 0, streamWriteChunk)}
	entries := make([]streamTermEntry, len(termHashes))
	enc := &streamTermEncoder{}
	for ti, h := range termHashes {
		p := ix.postingsOf(h)
		if err := enc.encodeOpen(p.ids, p.off, p.pos, ix.docLength); err != nil {
			t.Fatalf("encodeOpen: %v", err)
		}
		entries[ti] = enc.writeTerm(sw, h, len(p.ids))
	}
	docIDs := make([]DocID, 0, ix.docs.Len())
	ix.docs.ForEach(func(id uint64, _ docMeta) {
		docIDs = append(docIDs, DocID(id))
	})
	slices.Sort(docIDs)
	docLens := make([]uint32, len(docIDs))
	for i, id := range docIDs {
		meta, _ := ix.docs.Get(uint64(id))
		docLens[i] = meta.length
	}
	dictHashes := make([]uint64, 0, ix.dict.Len())
	ix.dict.ForEach(func(h uint64, _ spellSpan) {
		if ix.posted(h) {
			dictHashes = append(dictHashes, h)
		}
	})
	slices.Sort(dictHashes)
	if _, err := sw.writeTail(&buf, entries, docIDs, docLens, dictHashes, func(h uint64) []byte {
		sp, _ := ix.dict.Get(h)
		return ix.spellArena[sp.off : sp.off+sp.length]
	}, ix.minDocLen, uint64(ix.nDocs), ix.tokens); err != nil {
		t.Fatalf("writeTail: %v", err)
	}
	return buf.Bytes()
}

func TestInlineHapaxBackwardCompatV1AndCorruptionFailClosed(t *testing.T) {
	ix := NewIndex()
	ix.Add(1, "common alpha hapaxone")
	ix.Add(2, "common beta hapaxtwo")
	ix.Add(3, "common alpha beta")

	// 1. Legacy v1 stream (no inline hapax flag, out-of-line df==1 block) reads cleanly.
	v1Raw := buildV1OutOfLineStream(t, ix)
	if flags := binary.LittleEndian.Uint32(streamFooter(v1Raw)[8:12]); flags != streamFileFlagHasPositions {
		t.Fatalf("v1 flags = %#x, want %#x", flags, streamFileFlagHasPositions)
	}
	v1SR, err := OpenSealedAt(bytes.NewReader(v1Raw), int64(len(v1Raw)))
	if err != nil {
		t.Fatalf("OpenSealedAt v1: %v", err)
	}
	hHapax1, _ := FoldTerm("hapaxone")
	if e, ok := v1SR.findTerm(hHapax1); !ok || e.isInlineHapax() {
		t.Fatalf("v1 hapax entry = %+v ok=%v, want out-of-line", e, ok)
	}
	for _, qStr := range []string{`hapaxone`, `"alpha hapaxone"`, `hapaxone OR hapaxtwo`, `common AND hapaxtwo`} {
		q, err := v1SR.ParseTINQL(qStr)
		if err != nil {
			t.Fatalf("v1 ParseTINQL(%q): %v", qStr, err)
		}
		checkSourceParity(t, "v1 "+qStr, ix, v1SR, q, nil)
	}

	// Rewriting v1 through WriteLayeredStream promotes the hapax to inline.
	var upgraded bytes.Buffer
	if _, err := WriteLayeredStream(NewLayered(v1SR), nil, &upgraded); err != nil {
		t.Fatalf("WriteLayeredStream v1 upgrade: %v", err)
	}
	if upgraded.Len() >= len(v1Raw) {
		t.Fatalf("upgraded stream (%d B) did not shrink vs v1 (%d B)", upgraded.Len(), len(v1Raw))
	}
	upSR, err := OpenSealedAt(bytes.NewReader(upgraded.Bytes()), int64(upgraded.Len()))
	if err != nil {
		t.Fatalf("OpenSealedAt upgraded: %v", err)
	}
	if e, ok := upSR.findTerm(hHapax1); !ok || !e.isInlineHapax() {
		t.Fatalf("upgraded hapax entry = %+v ok=%v, want inline", e, ok)
	}
	for _, qStr := range []string{`hapaxone`, `"alpha hapaxone"`, `hapaxone OR hapaxtwo`, `common AND hapaxtwo`} {
		q, _ := upSR.ParseTINQL(qStr)
		checkSourceParity(t, "upgraded "+qStr, ix, upSR, q, nil)
	}

	// 2. Corruption cases (with re-signed CRC32C) must all fail closed on OpenSealedAt.
	good := upgraded.Bytes()
	nTerms := streamNTerms(good)
	dirOff := streamDirOff(good)
	hapaxDirOff := -1
	for i := uint32(0); i < nTerms; i++ {
		off := dirOff + int(i)*streamTermDirSize
		if binary.LittleEndian.Uint64(good[off:off+8]) == hHapax1 {
			hapaxDirOff = off
			break
		}
	}
	if hapaxDirOff < 0 {
		t.Fatal("hapaxone missing from upgraded term directory")
	}

	ft := len(good) - streamFooterSize
	corruptCases := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"unknown_file_flag", func(b []byte) {
			binary.LittleEndian.PutUint32(b[ft+8:ft+12], streamFileFlagsKnown|0x4)
		}},
		{"inline_without_feature_flag", func(b []byte) {
			binary.LittleEndian.PutUint32(b[ft+8:ft+12], streamFileFlagHasPositions)
		}},
		{"inline_docfreq_2", func(b []byte) {
			binary.LittleEndian.PutUint32(b[hapaxDirOff+16:hapaxDirOff+20], 2)
		}},
		{"inline_docfreq_0", func(b []byte) {
			binary.LittleEndian.PutUint32(b[hapaxDirOff+16:hapaxDirOff+20], 0)
		}},
		{"inline_extra_low_bits_in_nblocks", func(b []byte) {
			binary.LittleEndian.PutUint32(b[hapaxDirOff+20:hapaxDirOff+24], streamTermInlineHapax|1)
		}},
		{"inline_unknown_docid", func(b []byte) {
			binary.LittleEndian.PutUint64(b[hapaxDirOff+8:hapaxDirOff+16], uint64(999)|(uint64(0)<<32))
		}},
		{"inline_pos_oob_doclen", func(b []byte) {
			binary.LittleEndian.PutUint64(b[hapaxDirOff+8:hapaxDirOff+16], uint64(1)|(uint64(3)<<32))
		}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), good...)
			tc.mutate(bad)
			resignStreamCRC(bad)
			if _, err := OpenSealedAt(bytes.NewReader(bad), int64(len(bad))); err == nil {
				t.Fatalf("expected OpenSealedAt to reject %s", tc.name)
			}
		})
	}

	// Sparse doc-length table (mode=1) must also reject inline hapax referencing an unknown docID.
	sparseIx := NewIndex()
	sparseIx.Add(10, "common sparsehapax")
	sparseIx.Add(50, "common other")
	var spBuf bytes.Buffer
	if _, err := WriteSealedStream(sparseIx, &spBuf); err != nil {
		t.Fatal(err)
	}
	spRaw := spBuf.Bytes()
	hSp, _ := FoldTerm("sparsehapax")
	spDir := streamDirOff(spRaw)
	for i := uint32(0); i < streamNTerms(spRaw); i++ {
		off := spDir + int(i)*streamTermDirSize
		if binary.LittleEndian.Uint64(spRaw[off:off+8]) == hSp {
			binary.LittleEndian.PutUint64(spRaw[off+8:off+16], uint64(25)) // gap between 10 and 50
			resignStreamCRC(spRaw)
			if _, err := OpenSealedAt(bytes.NewReader(spRaw), int64(len(spRaw))); err == nil {
				t.Fatal("expected sparse doc-length table to reject inline hapax with missing docID")
			}
			break
		}
	}
}

func TestSealedReaderSharedDictHashesAndOpenOptions(t *testing.T) {
	docs, _ := buildZipfCorpus(2000)
	ix := freshIndex(docs)
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	crFull := &countingReaderAt{r: bytes.NewReader(raw)}
	sr, err := OpenSealedAt(crFull, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}
	if !sr.dictSharedHashes {
		t.Fatal("expected dictSharedHashes == true on standard stream")
	}
	if len(sr.termHashes) == 0 || unsafe.SliceData(sr.dict.Hashes) != unsafe.SliceData(sr.termHashes) {
		t.Fatal("expected sr.dict.Hashes to alias sr.termHashes backing array")
	}
	wantRAM := uint64(len(sr.termHashes))*8 +
		uint64(len(sr.termMeta))*16 +
		uint64(len(sr.lenIDs))*8 +
		uint64(len(sr.lenVals))*4 +
		uint64(len(sr.dict.Offsets))*4 +
		uint64(len(sr.dict.Arena))
	if sr.RAMBytes() != wantRAM {
		t.Fatalf("RAMBytes() = %d, want %d", sr.RAMBytes(), wantRAM)
	}

	// OpenSealedAtWithOptions(SkipFileCRC: true) skips the full-file CRC read
	// while retaining structural validation and per-block payloadCRC checks.
	crSkip := &countingReaderAt{r: bytes.NewReader(raw)}
	srSkip, err := OpenSealedAtWithOptions(crSkip, int64(len(raw)), OpenSealedOptions{SkipFileCRC: true})
	if err != nil {
		t.Fatalf("OpenSealedAtWithOptions(SkipFileCRC): %v", err)
	}
	if crSkip.bytes.Load() >= crFull.bytes.Load() {
		t.Fatalf("SkipFileCRC read %d bytes, expected strictly less than full %d bytes", crSkip.bytes.Load(), crFull.bytes.Load())
	}
	if srSkip.Docs() != sr.Docs() || srSkip.Tokens() != sr.Tokens() || srSkip.RAMBytes() != sr.RAMBytes() {
		t.Fatalf("SkipFileCRC metadata mismatch")
	}
	for _, qStr := range []string{`database`, `hapax000010a`, `database AND engine`, `"hapax000010a hapax000010b"`} {
		q, err := srSkip.ParseTINQL(qStr)
		if err != nil {
			t.Fatal(err)
		}
		checkSourceParity(t, "skipCRC "+qStr, ix, srSkip, q, nil)
	}

	// Even with SkipFileCRC: true, structural corruption fails at open and
	// block payload corruption fails closed via per-block payloadCRC on query.
	badFooter := append([]byte(nil), raw...)
	copy(badFooter[len(badFooter)-streamFooterSize:], "tinX")
	if _, err := OpenSealedAtWithOptions(bytes.NewReader(badFooter), int64(len(badFooter)), OpenSealedOptions{SkipFileCRC: true}); err == nil {
		t.Fatal("SkipFileCRC accepted bad magic")
	}
	badBlk := append([]byte(nil), raw...)
	hDB, _ := FoldTerm("database")
	entry, ok := srSkip.findTerm(hDB)
	if !ok || entry.isInlineHapax() {
		t.Fatalf("expected non-inline term database")
	}
	_, hdrs, _, err := srSkip.readBlockHeaders(entry, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	payOff := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize + uint64(hdrs[0].payloadRelOff)
	badBlk[payOff] ^= 0xFF
	srBadBlk, err := OpenSealedAtWithOptions(bytes.NewReader(badBlk), int64(len(badBlk)), OpenSealedOptions{SkipFileCRC: true})
	if err != nil {
		t.Fatalf("unexpected open error with SkipFileCRC: %v", err)
	}
	if _, _, err := srBadBlk.TopKTerm(hDB, 1.0, 10, nil, nil); err == nil || !strings.Contains(err.Error(), "crc mismatch") {
		t.Fatalf("expected block payloadCRC mismatch with SkipFileCRC, got %v", err)
	}

	// Synthetic stream whose dict has an extra unposted hash falls back cleanly to unshared hashes.
	diffDict := buildStreamWithExtraDictHash(t)
	srDiff, err := OpenSealedAt(bytes.NewReader(diffDict), int64(len(diffDict)))
	if err != nil {
		t.Fatalf("OpenSealedAt unshared dict: %v", err)
	}
	if srDiff.dictSharedHashes {
		t.Fatal("expected dictSharedHashes == false when dict differs from term dir")
	}
	if srDiff.Dict().Len() != len(srDiff.termHashes)+1 {
		t.Fatalf("dict len=%d, want %d", srDiff.Dict().Len(), len(srDiff.termHashes)+1)
	}
}

func buildStreamWithExtraDictHash(t *testing.T) []byte {
	t.Helper()
	ix := NewIndex()
	ix.Add(1, "alpha beta")
	ix.Add(2, "alpha")
	ix.rlockSorted()
	defer ix.mu.RUnlock()

	termHashes := make([]uint64, 0, ix.postIdx.Len())
	ix.postIdx.ForEach(func(h uint64, idx uint32) {
		if ix.postHdrs[idx].docCount() > 0 {
			termHashes = append(termHashes, h)
		}
	})
	slices.Sort(termHashes)

	var buf bytes.Buffer
	sw := &streamWriter{w: &buf, buf: make([]byte, 0, streamWriteChunk)}
	entries := make([]streamTermEntry, len(termHashes))
	enc := &streamTermEncoder{}
	for ti, h := range termHashes {
		p := ix.postingsOf(h)
		if len(p.ids) == 1 && len(p.pos) == 1 {
			entries[ti] = makeInlineHapaxEntry(h, p.ids[0], p.pos[0])
			continue
		}
		if err := enc.encodeOpen(p.ids, p.off, p.pos, ix.docLength); err != nil {
			t.Fatal(err)
		}
		entries[ti] = enc.writeTerm(sw, h, len(p.ids))
	}
	extraHash, _ := FoldTerm("unpostedghost")
	dictHashes := append([]uint64(nil), termHashes...)
	dictHashes = append(dictHashes, extraHash)
	slices.Sort(dictHashes)
	if _, err := sw.writeTail(&buf, entries, []DocID{1, 2}, []uint32{2, 1}, dictHashes, func(h uint64) []byte {
		if h == extraHash {
			return []byte("unpostedghost")
		}
		sp, _ := ix.dict.Get(h)
		return ix.spellArena[sp.off : sp.off+sp.length]
	}, 1, 2, 3); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestWriteLayeredStreamRawPassthroughExactBitEquivalence(t *testing.T) {
	// Build a rich corpus with hapax terms, single-block rare terms (df=2..64),
	// multi-block frequent terms (df>256), single-doc multi-occ terms, and both
	// contiguous and sparse base DocIDs.
	for _, sparseBase := range []bool{false, true} {
		baseDocs := make(map[DocID]string, 800)
		for i := 0; i < 800; i++ {
			id := DocID(i)
			if sparseBase {
				id = DocID(i*3 + 10)
			}
			var sb strings.Builder
			fmt.Fprintf(&sb, "common bucket%02d pair%03d hapax%04d", i%4, i/4, i)
			if i%5 == 0 {
				sb.WriteString(" multi multi")
			}
			if i == 77 {
				sb.WriteString(" singlemulti singlemulti")
			}
			if i < 200 {
				sb.WriteString(" earlyblock")
			} else if i >= 500 {
				sb.WriteString(" lateblock")
			}
			baseDocs[id] = sb.String()
		}
		baseIx := freshIndex(baseDocs)
		var baseBuf bytes.Buffer
		if _, err := WriteSealedStream(baseIx, &baseBuf); err != nil {
			t.Fatal(err)
		}
		baseRaw := baseBuf.Bytes()
		baseSR, err := OpenSealedAt(bytes.NewReader(baseRaw), int64(len(baseRaw)))
		if err != nil {
			t.Fatal(err)
		}

		// Test 5 regimes exercising Tier 0 (inline hapax), Tier 1 (range-clean
		// whole-term raw copy, shift==0 and shift!=0), Tier 2 (1-block ID-verified
		// raw copy with scattered dead docs), and merged/decoded fallback.
		type regime struct {
			name      string
			killIDs   []DocID
			addDocs   map[DocID]string
			denseRank bool
		}
		idAt := func(i int) DocID {
			if sparseBase {
				return DocID(i*3 + 10)
			}
			return DocID(i)
		}
		regimes := []regime{
			{
				name:    "append_only_nil_remap",
				addDocs: map[DocID]string{idAt(800) + 1: "common newterm0", idAt(800) + 2: "newterm1 newterm2"},
			},
			{
				name:      "append_only_dense_remap",
				addDocs:   map[DocID]string{idAt(800) + 1: "common newterm0", idAt(800) + 2: "newterm1 newterm2"},
				denseRank: true,
			},
			{
				name:      "clustered_middle_dead_dense_remap",
				killIDs:   []DocID{idAt(300), idAt(301), idAt(302), idAt(303)},
				addDocs:   map[DocID]string{idAt(300): "common rewritten300", idAt(800) + 5: "common appended"},
				denseRank: true,
			},
			{
				name:    "scattered_dead_nil_remap",
				killIDs: []DocID{idAt(15), idAt(140), idAt(280), idAt(420), idAt(610), idAt(755)},
				addDocs: map[DocID]string{idAt(140): "common updated140", idAt(800) + 9: "freshonly"},
			},
			{
				name:      "scattered_dead_dense_remap",
				killIDs:   []DocID{idAt(15), idAt(140), idAt(280), idAt(420), idAt(610), idAt(755)},
				addDocs:   map[DocID]string{idAt(140): "common updated140", idAt(800) + 9: "freshonly"},
				denseRank: true,
			},
		}

		for _, tc := range regimes {
			name := fmt.Sprintf("sparse=%v/%s", sparseBase, tc.name)
			t.Run(name, func(t *testing.T) {
				dead := (*Tombstones)(nil).Derive()
				l := NewLayered(baseSR).Derive(dead)
				live := copyDocs(baseDocs)
				for _, id := range tc.killIDs {
					TombstoneLayers(dead, []*Layered{l}, id)
					delete(live, id)
				}
				for id, text := range tc.addDocs {
					l.Add(id, text)
					live[id] = text
				}
				l.Freeze()

				var remap func(DocID) DocID
				remapped := live
				if tc.denseRank {
					order := make([]DocID, 0, len(live))
					for id := range live {
						order = append(order, id)
					}
					slices.Sort(order)
					rank := make(map[DocID]DocID, len(order))
					remapped = make(map[DocID]string, len(live))
					for i, id := range order {
						rank[id] = DocID(i)
						remapped[DocID(i)] = live[id]
					}
					remap = func(id DocID) DocID { return rank[id] }
				}

				var gotBuf bytes.Buffer
				n, err := WriteLayeredStream(l, remap, &gotBuf)
				if err != nil {
					t.Fatalf("WriteLayeredStream: %v", err)
				}
				if n != int64(gotBuf.Len()) {
					t.Fatalf("written=%d != buf.Len()=%d", n, gotBuf.Len())
				}

				var wantBuf bytes.Buffer
				if _, err := WriteSealedStream(freshIndex(remapped), &wantBuf); err != nil {
					t.Fatalf("WriteSealedStream(fresh): %v", err)
				}
				if !bytes.Equal(gotBuf.Bytes(), wantBuf.Bytes()) {
					t.Fatalf("WriteLayeredStream output (%d B) differs from fresh WriteSealedStream (%d B)",
						gotBuf.Len(), wantBuf.Len())
				}
			})
		}
	}
}

func TestWriteLayeredStreamRawPassthroughCorruptBaseFailsClosed(t *testing.T) {
	// Verify that corrupting a base-only term's payloadCRC (with re-signed file
	// CRC) causes WriteLayeredStream to fail closed on BOTH Tier 1 (0 dead) and
	// Tier 2 (scattered dead, 1-block term).
	docs := make(map[DocID]string, 400)
	for i := 0; i < 400; i++ {
		if i%3 == 0 {
			docs[DocID(i)] = "common multiword alpha"
		} else {
			docs[DocID(i)] = "common filler"
		}
		if i == 10 || i == 250 {
			docs[DocID(i)] += " rarepair"
		}
	}
	var buf bytes.Buffer
	if _, err := WriteSealedStream(freshIndex(docs), &buf); err != nil {
		t.Fatal(err)
	}
	baseRaw := buf.Bytes()

	corruptTermPayload := func(term string) *SealedReader {
		raw := append([]byte(nil), baseRaw...)
		sr, err := OpenSealedAt(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatal(err)
		}
		h, _ := FoldTerm(term)
		e, ok := sr.findTerm(h)
		if !ok || e.isInlineHapax() {
			t.Fatalf("expected non-inline term %q", term)
		}
		_, hdrs, _, err := sr.readBlockHeaders(e, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		payOff := e.termMetaOff + uint64(e.nBlocks)*streamBlkHdrSize + uint64(hdrs[0].payloadRelOff)
		raw[payOff] ^= 0x55
		// Re-sign file CRC only; block payloadCRC stays mismatched.
		c := crc32c.Checksum(raw[:len(raw)-streamCRCSize])
		binary.LittleEndian.PutUint32(raw[len(raw)-streamCRCSize:], c)
		srBad, err := OpenSealedAt(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("re-signed stream open: %v", err)
		}
		return srBad
	}

	// Tier 1 fail-closed (0 dead, multi-block base-only term "alpha").
	sr1 := corruptTermPayload("alpha")
	l1 := NewLayered(sr1).Derive((*Tombstones)(nil).Derive())
	l1.Add(500, "deltaonly")
	l1.Freeze()
	if _, err := WriteLayeredStream(l1, nil, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "crc mismatch") {
		t.Fatalf("Tier 1 raw passthrough failed to reject corrupt payload: %v", err)
	}

	// Tier 2 fail-closed (dead doc at 100 sits inside rarepair's [10, 250] span,
	// missing both actual docs 10 and 250).
	sr2 := corruptTermPayload("rarepair")
	dead2 := (*Tombstones)(nil).Derive()
	l2 := NewLayered(sr2).Derive(dead2)
	TombstoneLayers(dead2, []*Layered{l2}, DocID(100))
	l2.Freeze()
	if _, err := WriteLayeredStream(l2, nil, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "crc mismatch") {
		t.Fatalf("Tier 2 raw passthrough failed to reject corrupt payload: %v", err)
	}
}
