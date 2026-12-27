package tin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func resignStreamCRC(b []byte) {
	c := crc32c.Checksum(b[:len(b)-streamCRCSize])
	binary.LittleEndian.PutUint32(b[len(b)-streamCRCSize:], c)
}

// Footer field accessors for a well-formed stream (see the layout comment).
func streamFooter(b []byte) []byte { return b[len(b)-streamFooterSize:] }
func streamNTerms(b []byte) uint32 { return binary.LittleEndian.Uint32(streamFooter(b)[32:36]) }
func streamDirOff(b []byte) int    { return int(binary.LittleEndian.Uint64(streamFooter(b)[36:44])) }
func streamDictOff(b []byte) uint64 {
	return binary.LittleEndian.Uint64(streamFooter(b)[52:60])
}

// Given a valid stream, when any footer section offset is re-signed to a
// value that no longer tiles the file — a gap, an overlap, an out-of-order
// section, or a directory whose size disagrees with nTerms — or the footer is
// truncated, then OpenSealedAt fails closed instead of reading past a section.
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
		{"idW=0_nonzero_words", func(b []byte) {
			b[alphaMetaOff+9] = 0
			binary.LittleEndian.PutUint16(b[alphaMetaOff+14:alphaMetaOff+16], 1)
		}},
		{"cntW=33", func(b []byte) { b[alphaMetaOff+10] = 33 }},
		{"cntW=0_nonzero_words", func(b []byte) {
			b[alphaMetaOff+10] = 0
			binary.LittleEndian.PutUint16(b[alphaMetaOff+16:alphaMetaOff+18], 1)
		}},
		{"cntsWords=0_with_cntW", func(b []byte) {
			b[alphaMetaOff+10] = 2
			binary.LittleEndian.PutUint16(b[alphaMetaOff+16:alphaMetaOff+18], 0)
		}},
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
	gotPh, _, err := sr.Score(qPh, 10, nil, nil)
	if err != nil {
		t.Fatalf("sr.Score large phrase: %v", err)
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
