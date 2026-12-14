package delta

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/corpus/manifest"
)

func resignImage(buf []byte) {
	if uint64(len(buf)) < HeaderSize {
		return
	}
	bodyHash := computeBodyXXH64(buf[HeaderSize:])
	binary.LittleEndian.PutUint64(buf[headerBodyHashOff:headerBodyHashOff+8], bodyHash)
	hdrHash := computeHeaderXXH64(buf[:HeaderSize])
	binary.LittleEndian.PutUint64(buf[headerHashOff:headerHashEnd], hdrHash)
}

func makeRichFloat32Delta(t *testing.T, baseGen, deltaSeq uint64) ([]byte, DeltaSummary) {
	t.Helper()
	b, err := NewBuilder(baseGen, deltaSeq, BuilderConfig{
		SourceTag:  "feed-primary",
		MinOrdinal: 1000,
		VectorDim:  4,
		QuantKind:  QuantFloat32,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	// Odd number of base ordinals exercises 4-byte alignment padding in Section 1.
	for _, ord := range []uint32{500, 12, 12, 64, 65, 191, 999} {
		if err := b.ShadowBaseOrdinal(ord); err != nil {
			t.Fatalf("ShadowBaseOrdinal(%d): %v", ord, err)
		}
	}
	for _, ext := range []uint64{0xdeadbeef0002, 0xdeadbeef0001, 0xdeadbeef0002, 0xdeadbeef0009} {
		if err := b.TombstoneExternalID(ext); err != nil {
			t.Fatalf("TombstoneExternalID: %v", err)
		}
	}
	if err := b.RecordShadowedTermDF("alpha", 2); err != nil {
		t.Fatalf("RecordShadowedTermDF: %v", err)
	}
	if err := b.RecordShadowedTermDF("alpha", 1); err != nil {
		t.Fatalf("RecordShadowedTermDF accumulate: %v", err)
	}
	if err := b.RecordShadowedTermDF("gamma", 4); err != nil {
		t.Fatalf("RecordShadowedTermDF gamma: %v", err)
	}
	if err := b.RecordShadowedTermDF("ignored", 0); err != nil {
		t.Fatalf("RecordShadowedTermDF zero: %v", err)
	}

	docs := []DeltaDocInput{
		{
			ExternalID: 101,
			Flags:      0x01,
			TokenCount: 15,
			Payload:    []byte("payload-doc-0"),
			Terms: []TermFreq{
				{Term: "alpha", TF: 2},
				{Term: "beta", TF: 1},
				{Term: "alpha", TF: 3}, // duplicate term in same doc sums to TF=5
			},
			Vector: []float32{0.5, -1.25, 3.75, 0.0},
		},
		{
			ExternalID: 202,
			Flags:      0x02,
			TokenCount: 8,
			Payload:    nil, // empty payload
			Terms: []TermFreq{
				{Term: "beta", TF: 4},
				{Term: "delta", TF: 1},
			},
			Vector: nil, // doc without vector (VectorIndex == -1)
		},
		{
			ExternalID: 303,
			Flags:      0x04,
			TokenCount: 22,
			Payload:    []byte("payload-doc-2-longer-metadata"),
			Terms: []TermFreq{
				{Term: "alpha", TF: 1},
				{Term: "gamma", TF: 7},
				{Term: "omega", TF: 2},
			},
			Vector: []float32{-4.0, 2.5, 1.0, 8.25},
		},
	}
	for i, d := range docs {
		if err := b.AddDoc(d); err != nil {
			t.Fatalf("AddDoc[%d]: %v", i, err)
		}
	}
	raw, summary, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	return raw, summary
}

func TestEmptyDeltaRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.vdelta")

	b, err := NewBuilder(7, 1, BuilderConfig{SourceTag: "stream-empty"})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	summary, err := b.WriteFile(path)
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if summary.SizeBytes != int64(HeaderSize) {
		t.Fatalf("empty delta SizeBytes = %d, want %d", summary.SizeBytes, HeaderSize)
	}
	if summary.DocCount != 0 || summary.TombstoneCount != 0 || summary.TermCount != 0 || summary.VectorCount != 0 {
		t.Fatalf("unexpected non-zero counts in empty summary: %+v", summary)
	}
	if err := manifest.ValidateSHA256(summary.SHA256); err != nil {
		t.Fatalf("manifest.ValidateSHA256(%q): %v", summary.SHA256, err)
	}

	seg, err := Open(path, WithExpectedBaseGen(7), WithExpectedSourceTag("stream-empty"))
	if err != nil {
		t.Fatalf("Open empty: %v", err)
	}
	defer func() { _ = seg.Close() }()

	if seg.BaseGen() != 7 || seg.DeltaSeq() != 1 || seg.SourceTag() != "stream-empty" {
		t.Fatalf("unexpected header metadata: gen=%d seq=%d tag=%q", seg.BaseGen(), seg.DeltaSeq(), seg.SourceTag())
	}
	if seg.IsShadowed(0) || seg.IsExternalIDShadowed(0) {
		t.Fatal("empty delta unexpectedly reported shadowed")
	}
	if _, ok := seg.Doc(0); ok {
		t.Fatal("empty delta unexpectedly returned doc 0")
	}
	if _, ok := seg.LookupExternalID(1); ok {
		t.Fatal("empty delta unexpectedly found extID")
	}
	if seg.TermDF("alpha") != 0 || seg.ShadowedTermDF("alpha") != 0 {
		t.Fatal("empty delta unexpectedly returned non-zero DF")
	}
	if err := seg.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("second Close (idempotent): %v", err)
	}
	if !seg.Closed() {
		t.Fatal("expected seg.Closed() == true")
	}
}

func TestFullSegmentFloat32RoundTripAndManifestCompat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "delta-0001.vdelta")

	raw, buildSum := makeRichFloat32Delta(t, 42, 10)

	// Verify WriteFile matches BuildBytes byte-for-byte and produces manifest.DeltaRef-valid metadata.
	b, err := NewBuilder(42, 10, BuilderConfig{
		SourceTag:  "feed-primary",
		MinOrdinal: 1000,
		VectorDim:  4,
		QuantKind:  QuantFloat32,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for _, ord := range []uint32{500, 12, 64, 65, 191, 999} {
		if err := b.ShadowBaseOrdinal(ord); err != nil {
			t.Fatalf("ShadowBaseOrdinal: %v", err)
		}
	}
	for _, ext := range []uint64{0xdeadbeef0002, 0xdeadbeef0001, 0xdeadbeef0009} {
		if err := b.TombstoneExternalID(ext); err != nil {
			t.Fatalf("TombstoneExternalID: %v", err)
		}
	}
	if err := b.RecordShadowedTermDF("alpha", 3); err != nil {
		t.Fatalf("RecordShadowedTermDF: %v", err)
	}
	if err := b.RecordShadowedTermDF("gamma", 4); err != nil {
		t.Fatalf("RecordShadowedTermDF: %v", err)
	}
	for _, d := range []DeltaDocInput{
		{
			ExternalID: 101, Flags: 0x01, TokenCount: 15, Payload: []byte("payload-doc-0"),
			Terms:  []TermFreq{{Term: "alpha", TF: 5}, {Term: "beta", TF: 1}},
			Vector: []float32{0.5, -1.25, 3.75, 0.0},
		},
		{
			ExternalID: 202, Flags: 0x02, TokenCount: 8,
			Terms: []TermFreq{{Term: "beta", TF: 4}, {Term: "delta", TF: 1}},
		},
		{
			ExternalID: 303, Flags: 0x04, TokenCount: 22, Payload: []byte("payload-doc-2-longer-metadata"),
			Terms:  []TermFreq{{Term: "alpha", TF: 1}, {Term: "gamma", TF: 7}, {Term: "omega", TF: 2}},
			Vector: []float32{-4.0, 2.5, 1.0, 8.25},
		},
	} {
		if err := b.AddDoc(d); err != nil {
			t.Fatalf("AddDoc: %v", err)
		}
	}
	fileSum, err := b.WriteFile(path)
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if fileSum != buildSum {
		t.Fatalf("WriteFile summary %+v != BuildBytes summary %+v", fileSum, buildSum)
	}
	diskBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(diskBytes, raw) {
		t.Fatal("disk bytes differ from BuildBytes output")
	}
	if uint64(len(diskBytes))%AlignBytes != 0 {
		t.Fatalf("file size %d not 64-byte aligned", len(diskBytes))
	}
	got256 := sha256.Sum256(diskBytes)
	if hex.EncodeToString(got256[:]) != fileSum.SHA256 {
		t.Fatalf("SHA256 mismatch: summary=%s actual=%x", fileSum.SHA256, got256)
	}

	// Verify 0600 permissions on Unix and zero leftover temp files.
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file mode = %04o, want 0600", perm)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "delta-0001.vdelta" {
		t.Fatalf("unexpected files in dir (temp leak?): %v", entries)
	}

	// Verify drop-in compatibility with corpus/manifest.DeltaRef.
	ref := manifest.DeltaRef{
		ID:        "delta-10",
		Path:      "deltas/delta-0001.vdelta",
		SHA256:    fileSum.SHA256,
		SizeBytes: fileSum.SizeBytes,
		SourceTag: fileSum.SourceTag,
		SeqFrom:   fileSum.DeltaSeq,
		SeqTo:     fileSum.DeltaSeq,
	}
	if err := ref.Validate(); err != nil {
		t.Fatalf("manifest.DeltaRef.Validate failed: %v", err)
	}

	// Open and verify all 5 sections.
	seg, err := Open(path, WithExpectedBaseGen(42), WithExpectedSourceTag("feed-primary"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = seg.Close() }()

	if seg.MinOrdinal() != 1000 || seg.DocCount() != 3 || seg.TombstoneCount() != 9 ||
		seg.ShadowedBaseCount() != 6 || seg.TombstonedExternalIDCount() != 3 ||
		seg.TotalTokens() != 45 || seg.TermCount() != 5 || seg.VectorCount() != 2 ||
		seg.ShadowedTermDFCount() != 2 {
		t.Fatalf("unexpected segment counts: doc=%d tomb=%d base=%d ext=%d tok=%d term=%d vec=%d sdf=%d",
			seg.DocCount(), seg.TombstoneCount(), seg.ShadowedBaseCount(), seg.TombstonedExternalIDCount(),
			seg.TotalTokens(), seg.TermCount(), seg.VectorCount(), seg.ShadowedTermDFCount())
	}

	// Section 1 assertions.
	wantBase := []uint32{12, 64, 65, 191, 500, 999}
	for _, ord := range wantBase {
		if !seg.IsShadowed(ord) {
			t.Fatalf("IsShadowed(%d) = false, want true", ord)
		}
	}
	for _, ord := range []uint32{0, 11, 13, 63, 66, 190, 192, 501, 998, 1000, math.MaxUint32} {
		if seg.IsShadowed(ord) {
			t.Fatalf("IsShadowed(%d) = true, want false", ord)
		}
	}
	var gotBase []uint32
	seg.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		gotBase = append(gotBase, ord)
		return true
	})
	if fmt.Sprint(gotBase) != fmt.Sprint(wantBase) {
		t.Fatalf("ForEachShadowedBaseOrdinal = %v, want %v", gotBase, wantBase)
	}
	if ord, ok := seg.ShadowedBaseOrdinalAt(2); !ok || ord != 65 {
		t.Fatalf("ShadowedBaseOrdinalAt(2) = (%d, %v), want (65, true)", ord, ok)
	}

	for _, ext := range []uint64{0xdeadbeef0001, 0xdeadbeef0002, 0xdeadbeef0009} {
		if !seg.IsExternalIDShadowed(ext) {
			t.Fatalf("IsExternalIDShadowed(0x%x) = false, want true", ext)
		}
	}
	if seg.IsExternalIDShadowed(0xdeadbeef0003) || seg.IsExternalIDShadowed(0) {
		t.Fatal("IsExternalIDShadowed unexpected hit")
	}

	// Section 2 assertions.
	d0, ok := seg.Doc(0)
	if !ok || d0.ExternalID != 101 || d0.GlobalOrdinal != 1000 || d0.Flags != 1 || d0.TokenCount != 15 || d0.VectorIndex != 0 {
		t.Fatalf("Doc(0) = %+v, %v", d0, ok)
	}
	d1, ok := seg.Doc(1)
	if !ok || d1.ExternalID != 202 || d1.GlobalOrdinal != 1001 || d1.VectorIndex != -1 || d1.PayloadLen != 0 {
		t.Fatalf("Doc(1) = %+v, %v", d1, ok)
	}
	d2, ok := seg.Doc(2)
	if !ok || d2.ExternalID != 303 || d2.GlobalOrdinal != 1002 || d2.VectorIndex != 1 {
		t.Fatalf("Doc(2) = %+v, %v", d2, ok)
	}
	if lo, found := seg.LookupExternalID(202); !found || lo != 1 {
		t.Fatalf("LookupExternalID(202) = (%d, %v), want (1, true)", lo, found)
	}
	if _, found := seg.LookupExternalID(999); found {
		t.Fatal("LookupExternalID(999) unexpected hit")
	}

	dst := make([]byte, 0, 64)
	p0, ok := seg.DocPayloadInto(0, dst)
	if !ok || string(p0) != "payload-doc-0" {
		t.Fatalf("DocPayloadInto(0) = %q, %v", p0, ok)
	}
	p1, ok := seg.DocPayloadInto(1, dst)
	if !ok || len(p1) != 0 {
		t.Fatalf("DocPayloadInto(1) = %q, %v", p1, ok)
	}
	// Small buffer grows cleanly.
	p2, ok := seg.DocPayloadInto(2, make([]byte, 2))
	if !ok || string(p2) != "payload-doc-2-longer-metadata" {
		t.Fatalf("DocPayloadInto(2) = %q, %v", p2, ok)
	}
	sl2, ok := seg.DocPayloadSlice(2)
	if !ok || string(sl2) != "payload-doc-2-longer-metadata" || cap(sl2) != len(sl2) {
		t.Fatalf("DocPayloadSlice(2) = %q cap=%d ok=%v", sl2, cap(sl2), ok)
	}

	// Section 3 assertions.
	if seg.TermDF("alpha") != 2 || seg.TermDF("beta") != 2 || seg.TermDF("delta") != 1 || seg.TermDF("missing") != 0 {
		t.Fatalf("TermDF mismatch: alpha=%d beta=%d delta=%d missing=%d",
			seg.TermDF("alpha"), seg.TermDF("beta"), seg.TermDF("delta"), seg.TermDF("missing"))
	}
	type posting struct {
		ord uint32
		tf  uint32
	}
	var alphaPostings []posting
	seg.ForEachPosting("alpha", func(localOrd, tf uint32) bool {
		alphaPostings = append(alphaPostings, posting{localOrd, tf})
		return true
	})
	wantAlpha := []posting{{0, 5}, {2, 1}}
	if fmt.Sprint(alphaPostings) != fmt.Sprint(wantAlpha) {
		t.Fatalf("alpha postings = %v, want %v", alphaPostings, wantAlpha)
	}
	var allTerms []string
	seg.ForEachTerm(func(term []byte, df uint32) bool {
		allTerms = append(allTerms, fmt.Sprintf("%s:%d", term, df))
		return true
	})
	wantTerms := []string{"alpha:2", "beta:2", "delta:1", "gamma:1", "omega:1"}
	if fmt.Sprint(allTerms) != fmt.Sprint(wantTerms) {
		t.Fatalf("ForEachTerm = %v, want %v", allTerms, wantTerms)
	}

	// Section 4 assertions.
	vInfo := seg.VectorBlockInfo()
	if vInfo.VectorCount != 2 || vInfo.VectorDim != 4 || vInfo.QuantKind != QuantFloat32 || vInfo.StrideBytes != 16 {
		t.Fatalf("unexpected VectorBlockInfo: %+v", vInfo)
	}
	if owner, ok := seg.VectorOwnerLocalOrd(0); !ok || owner != 0 {
		t.Fatalf("VectorOwnerLocalOrd(0) = (%d, %v), want (0, true)", owner, ok)
	}
	if owner, ok := seg.VectorOwnerLocalOrd(1); !ok || owner != 2 {
		t.Fatalf("VectorOwnerLocalOrd(1) = (%d, %v), want (2, true)", owner, ok)
	}
	vecBuf := make([]float32, 4)
	gotVec0, ok := seg.VectorFloat32Into(0, vecBuf)
	if !ok || fmt.Sprint(gotVec0) != fmt.Sprint([]float32{0.5, -1.25, 3.75, 0.0}) {
		t.Fatalf("VectorFloat32Into(0) = %v, %v", gotVec0, ok)
	}
	gotVec1, ok := seg.VectorFloat32Into(1, nil)
	if !ok || fmt.Sprint(gotVec1) != fmt.Sprint([]float32{-4.0, 2.5, 1.0, 8.25}) {
		t.Fatalf("VectorFloat32Into(1) = %v, %v", gotVec1, ok)
	}
	rawVec, ok := seg.VectorRawBytes(0)
	if !ok || len(rawVec) != 16 || cap(rawVec) != 16 {
		t.Fatalf("VectorRawBytes(0) len=%d cap=%d ok=%v", len(rawVec), cap(rawVec), ok)
	}
	if _, _, _, ok := seg.VectorSQ8(0); ok {
		t.Fatal("VectorSQ8 unexpectedly succeeded on QuantFloat32 segment")
	}

	// Section 5 assertions.
	if seg.ShadowedTermDF("alpha") != 3 || seg.ShadowedTermDF("gamma") != 4 || seg.ShadowedTermDF("ignored") != 0 {
		t.Fatalf("ShadowedTermDF mismatch: alpha=%d gamma=%d ignored=%d",
			seg.ShadowedTermDF("alpha"), seg.ShadowedTermDF("gamma"), seg.ShadowedTermDF("ignored"))
	}
	var sdfEntries []string
	seg.ForEachShadowedTermDF(func(term []byte, df uint32) bool {
		sdfEntries = append(sdfEntries, fmt.Sprintf("%s:%d", term, df))
		return true
	})
	if fmt.Sprint(sdfEntries) != "[alpha:3 gamma:4]" {
		t.Fatalf("ForEachShadowedTermDF = %v, want [alpha:3 gamma:4]", sdfEntries)
	}
}

func TestSQ8QuantizationRoundTrip(t *testing.T) {
	b, err := NewBuilder(9, 1, BuilderConfig{
		SourceTag: "sq8-stream",
		VectorDim: 5,
		QuantKind: QuantSQ8,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	v0 := []float32{-10.0, -5.0, 0.0, 5.0, 10.0}
	v1 := []float32{3.25, 3.25, 3.25, 3.25, 3.25} // constant vector: scale == 0
	v2 := []float32{-1.0, 0.123, 0.456, 0.789, 2.0}
	// Mutate input slices after AddDoc to verify Builder copied inputs.
	v0Copy := append([]float32(nil), v0...)
	if err := b.AddDoc(DeltaDocInput{ExternalID: 1, Vector: v0Copy}); err != nil {
		t.Fatalf("AddDoc 0: %v", err)
	}
	v0Copy[0] = 99999
	if err := b.AddDoc(DeltaDocInput{ExternalID: 2, Vector: v1}); err != nil {
		t.Fatalf("AddDoc 1: %v", err)
	}
	if err := b.AddDoc(DeltaDocInput{ExternalID: 3, Vector: v2}); err != nil {
		t.Fatalf("AddDoc 2: %v", err)
	}

	raw, summary, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	if summary.QuantKind != QuantSQ8 || summary.VectorCount != 3 || summary.VectorDim != 5 {
		t.Fatalf("unexpected SQ8 summary: %+v", summary)
	}

	seg, err := OpenBytes(raw)
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	defer func() { _ = seg.Close() }()

	info := seg.VectorBlockInfo()
	if info.QuantKind != QuantSQ8 || info.StrideBytes != 5 || info.MetaStrideBytes != 8 {
		t.Fatalf("unexpected SQ8 VectorBlockInfo: %+v", info)
	}
	if math.Abs(float64(info.GlobalMin)-(-10.0)) > 1e-5 || math.Abs(float64(info.GlobalScale)-(20.0/255.0)) > 1e-5 {
		t.Fatalf("unexpected global SQ8 header: min=%v scale=%v", info.GlobalMin, info.GlobalScale)
	}

	// Vector 0: [-10, 10], max quantization error <= span / 510.
	codes0, min0, scale0, ok := seg.VectorSQ8(0)
	if !ok || len(codes0) != 5 || cap(codes0) != 5 {
		t.Fatalf("VectorSQ8(0) failed: len=%d cap=%d ok=%v", len(codes0), cap(codes0), ok)
	}
	if codes0[0] != 0 || codes0[4] != 255 {
		t.Fatalf("expected endpoints 0 and 255, got %v", codes0)
	}
	_ = min0
	_ = scale0
	dst := make([]float32, 5)
	dec0, ok := seg.VectorFloat32Into(0, dst)
	if !ok {
		t.Fatal("VectorFloat32Into(0) failed")
	}
	for i := range v0 {
		if math.Abs(float64(dec0[i]-v0[i])) > 0.08 {
			t.Fatalf("v0[%d] reconstructed=%v, want ~%v", i, dec0[i], v0[i])
		}
	}

	// Vector 1: constant vector reconstructs exact.
	codes1, min1, scale1, ok := seg.VectorSQ8(1)
	if !ok || scale1 != 0 || min1 != 3.25 {
		t.Fatalf("VectorSQ8(1) constant: min=%v scale=%v ok=%v", min1, scale1, ok)
	}
	for _, c := range codes1 {
		if c != 0 {
			t.Fatalf("constant vector codes = %v, want all 0", codes1)
		}
	}
	dec1, ok := seg.VectorFloat32Into(1, dst)
	if !ok {
		t.Fatal("VectorFloat32Into(1) failed")
	}
	for i := range v1 {
		if dec1[i] != v1[i] {
			t.Fatalf("constant v1[%d] = %v, want %v", i, dec1[i], v1[i])
		}
	}
}

func TestSparseShadowBitmapFallback(t *testing.T) {
	// Ordinal span exceeds maxDenseBitsetWords * 64 (67,108,864), triggering
	// compact sparse fallback without allocating a huge bitset.
	b, err := NewBuilder(5, 1, BuilderConfig{})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	ords := []uint32{0, 42, 100_000_000, math.MaxUint32 - 1, math.MaxUint32}
	for _, ord := range ords {
		if err := b.ShadowBaseOrdinal(ord); err != nil {
			t.Fatalf("ShadowBaseOrdinal(%d): %v", ord, err)
		}
	}
	raw, sum, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	if sum.SizeBytes > 1024 {
		t.Fatalf("sparse shadow delta unexpectedly large: %d bytes", sum.SizeBytes)
	}

	seg, err := OpenBytes(raw)
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	defer func() { _ = seg.Close() }()

	if seg.bitsetWordCount != 0 {
		t.Fatalf("expected sparse fallback bitsetWordCount == 0, got %d", seg.bitsetWordCount)
	}
	for _, ord := range ords {
		if !seg.IsShadowed(ord) {
			t.Fatalf("IsShadowed(%d) = false, want true", ord)
		}
	}
	for _, ord := range []uint32{1, 41, 43, 99_999_999, 100_000_001, math.MaxUint32 - 2} {
		if seg.IsShadowed(ord) {
			t.Fatalf("IsShadowed(%d) = true, want false", ord)
		}
	}

	// Verify DeltaStack also handles sparse fallback cleanly.
	st, err := OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	if st.ShadowedBaseCount() != uint64(len(ords)) {
		t.Fatalf("ShadowedBaseCount = %d, want %d", st.ShadowedBaseCount(), len(ords))
	}
	for _, ord := range ords {
		if !st.IsBaseShadowed(ord) {
			t.Fatalf("stack.IsBaseShadowed(%d) = false, want true", ord)
		}
	}
	if st.IsBaseShadowed(1) || st.IsBaseShadowed(100_000_001) {
		t.Fatal("stack.IsBaseShadowed unexpected hit on sparse fallback")
	}
	var got []uint32
	st.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		got = append(got, ord)
		return true
	})
	if fmt.Sprint(got) != fmt.Sprint(ords) {
		t.Fatalf("stack.ForEachShadowedBaseOrdinal = %v, want %v", got, ords)
	}
}

func TestBuilderValidationAndAtomicity(t *testing.T) {
	// Invalid configs.
	badConfigs := []BuilderConfig{
		{QuantKind: QuantKind(99), VectorDim: 4},
		{QuantKind: QuantNone, VectorDim: 4},
		{QuantKind: QuantFloat32, VectorDim: 0},
		{QuantKind: QuantSQ8, VectorDim: 0},
		{SourceTag: strings.Repeat("a", MaxSourceTagBytes+1)},
		{SourceTag: "bad\x00tag"},
		{SourceTag: "bad\xffutf8"},
	}
	for i, cfg := range badConfigs {
		if _, err := NewBuilder(1, 1, cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("badConfigs[%d] err = %v, want ErrInvalidConfig", i, err)
		}
	}

	// Nil builder checks.
	var nilB *Builder
	if err := nilB.ShadowBaseOrdinal(1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil ShadowBaseOrdinal = %v", err)
	}
	if err := nilB.TombstoneExternalID(1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil TombstoneExternalID = %v", err)
	}
	if err := nilB.RecordShadowedTermDF("a", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil RecordShadowedTermDF = %v", err)
	}
	if err := nilB.AddDoc(DeltaDocInput{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddDoc = %v", err)
	}
	if _, _, err := nilB.BuildBytes(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil BuildBytes = %v", err)
	}
	if _, err := nilB.WriteFile("x"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil WriteFile = %v", err)
	}

	b, err := NewBuilder(1, 1, BuilderConfig{
		MinOrdinal: 100,
		VectorDim:  3,
		QuantKind:  QuantFloat32,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	if err := b.AddDoc(DeltaDocInput{
		ExternalID: 10,
		TokenCount: 5,
		Payload:    []byte("ok"),
		Terms:      []TermFreq{{Term: "valid", TF: 1}},
		Vector:     []float32{1, 2, 3},
	}); err != nil {
		t.Fatalf("valid AddDoc: %v", err)
	}

	// Duplicate ExternalID rejected.
	if err := b.AddDoc(DeltaDocInput{ExternalID: 10}); !errors.Is(err, ErrDuplicateExternalID) {
		t.Fatalf("dup ExternalID err = %v, want ErrDuplicateExternalID", err)
	}
	// Non-finite floats rejected (NaN, +Inf, -Inf).
	for _, badFloat := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
		err := b.AddDoc(DeltaDocInput{ExternalID: 11, Vector: []float32{1, badFloat, 3}})
		if !errors.Is(err, ErrNonFiniteFloat) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("bad float %v err = %v, want ErrNonFiniteFloat", badFloat, err)
		}
	}
	// Mismatched vector dim rejected.
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, Vector: []float32{1, 2}}); !errors.Is(err, ErrVectorDimMismatch) {
		t.Fatalf("short vector err = %v, want ErrVectorDimMismatch", err)
	}
	// Invalid UTF-8 term, empty term, zero TF rejected.
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, Terms: []TermFreq{{Term: "", TF: 1}}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty term err = %v, want ErrInvalidInput", err)
	}
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, Terms: []TermFreq{{Term: "\xff\xfe", TF: 1}}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid utf8 term err = %v, want ErrInvalidInput", err)
	}
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, Terms: []TermFreq{{Term: "ok", TF: 0}}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("zero TF err = %v, want ErrInvalidInput", err)
	}
	// GlobalOrdinal < MinOrdinal rejected (on fresh explicit-mode builder).
	bExp, _ := NewBuilder(1, 1, BuilderConfig{MinOrdinal: 100})
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 11, GlobalOrdinal: 50}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("global ordinal < min err = %v, want ErrInvalidInput", err)
	}
	// Mixing auto and explicit ordinals rejected in both directions.
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, GlobalOrdinal: 200}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("auto->explicit mix err = %v, want ErrInvalidInput", err)
	}
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 11, GlobalOrdinal: 101}); err != nil {
		t.Fatalf("explicit AddDoc: %v", err)
	}
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 12, GlobalOrdinal: 0}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("explicit->auto mix err = %v, want ErrInvalidInput", err)
	}
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 12, GlobalOrdinal: 101}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate explicit GlobalOrdinal err = %v, want ErrInvalidInput", err)
	}
	// ShadowBaseOrdinal colliding with doc GlobalOrdinal rejected in both orders.
	if err := bExp.ShadowBaseOrdinal(101); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ShadowBaseOrdinal colliding with doc ordinal err = %v, want ErrInvalidInput", err)
	}
	if err := bExp.ShadowBaseOrdinal(105); err != nil {
		t.Fatalf("ShadowBaseOrdinal(105): %v", err)
	}
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 13, GlobalOrdinal: 105}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("AddDoc colliding with shadowed base ordinal err = %v, want ErrInvalidInput", err)
	}
	// Same-delta TombstoneExternalID + AddDoc rejected in both orders (P2-9).
	if err := bExp.TombstoneExternalID(11); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("TombstoneExternalID colliding with existing doc err = %v, want ErrInvalidInput", err)
	}
	if err := bExp.TombstoneExternalID(999); err != nil {
		t.Fatalf("TombstoneExternalID(999): %v", err)
	}
	if err := bExp.AddDoc(DeltaDocInput{ExternalID: 999, GlobalOrdinal: 106}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("AddDoc colliding with tombstoned ExternalID err = %v, want ErrInvalidInput", err)
	}
	// MinOrdinal=0 auto-assign assigns unique sequential 0, 1, 2 (never duplicate 0s).
	bZero, _ := NewBuilder(1, 1, BuilderConfig{})
	for i := uint64(1); i <= 3; i++ {
		if err := bZero.AddDoc(DeltaDocInput{ExternalID: i}); err != nil {
			t.Fatalf("bZero AddDoc %d: %v", i, err)
		}
	}
	rawZero, _, err := bZero.BuildBytes()
	if err != nil {
		t.Fatalf("bZero BuildBytes: %v", err)
	}
	segZero, err := OpenBytes(rawZero)
	if err != nil {
		t.Fatalf("OpenBytes bZero: %v", err)
	}
	for i := uint32(0); i < 3; i++ {
		d, ok := segZero.Doc(i)
		if !ok || d.GlobalOrdinal != i {
			t.Fatalf("bZero Doc(%d) GlobalOrdinal=%d ok=%v, want %d", i, d.GlobalOrdinal, ok, i)
		}
	}
	_ = segZero.Close()

	// Invalid UTF-8 / empty term in RecordShadowedTermDF rejected.
	if err := b.RecordShadowedTermDF("", 1); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty shadowed term err = %v", err)
	}
	if err := b.RecordShadowedTermDF("\xff", 1); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid utf8 shadowed term err = %v", err)
	}

	// Verify failed AddDocs left builder completely uncorrupted (still 1 doc, ExternalID 11 still free!).
	if err := b.AddDoc(DeltaDocInput{ExternalID: 11, TokenCount: 7, Vector: []float32{4, 5, 6}}); err != nil {
		t.Fatalf("AddDoc after failed attempts: %v", err)
	}
	raw, sum, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	if sum.DocCount != 2 || sum.TotalTokens != 12 || sum.VectorCount != 2 {
		t.Fatalf("unexpected summary after atomic rejections: %+v", sum)
	}
	seg, err := OpenBytes(raw)
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	_ = seg.Close()

	// QuantNone rejects non-empty vector.
	bNone, err := NewBuilder(1, 1, BuilderConfig{QuantKind: QuantNone})
	if err != nil {
		t.Fatalf("NewBuilder QuantNone: %v", err)
	}
	if err := bNone.AddDoc(DeltaDocInput{ExternalID: 1, Vector: []float32{1}}); !errors.Is(err, ErrVectorDimMismatch) {
		t.Fatalf("vector with QuantNone err = %v, want ErrVectorDimMismatch", err)
	}

	// Empty path rejected by WriteFile.
	if _, err := bNone.WriteFile(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("WriteFile empty path err = %v", err)
	}
}

func TestCorruptDeltaFailClosedMatrix(t *testing.T) {
	valid, _ := makeRichFloat32Delta(t, 42, 10)
	clone := func() []byte {
		cp := make([]byte, len(valid))
		copy(cp, valid)
		return cp
	}

	// Check bad magic, version, checksums, truncation, and trailing bytes.
	t.Run("truncated-and-trailing", func(t *testing.T) {
		for _, cut := range []int{0, 7, int(HeaderSize) - 1, int(HeaderSize) + 1, len(valid) - 1} {
			if _, err := OpenBytes(valid[:cut]); !errors.Is(err, ErrCorruptDelta) {
				t.Fatalf("OpenBytes(len=%d) err = %v, want ErrCorruptDelta", cut, err)
			}
		}
		extended := append(clone(), make([]byte, 64)...)
		if _, err := OpenBytes(extended); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("OpenBytes(trailing 64B) err = %v, want ErrCorruptDelta", err)
		}
	})

	t.Run("bad-magic", func(t *testing.T) {
		buf := clone()
		buf[0] = 'X'
		if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) || !errors.Is(err, ErrBadMagic) {
			t.Fatalf("bad magic err = %v, want ErrCorruptDelta+ErrBadMagic", err)
		}
	})

	t.Run("bad-version", func(t *testing.T) {
		buf := clone()
		binary.LittleEndian.PutUint32(buf[8:12], 99)
		if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) || !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("bad version err = %v, want ErrCorruptDelta+ErrUnsupportedVersion", err)
		}
	})

	t.Run("header-checksum-mismatch", func(t *testing.T) {
		buf := clone()
		buf[headerHashOff] ^= 0x01
		if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) || !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("header checksum err = %v, want ErrCorruptDelta+ErrChecksumMismatch", err)
		}
	})

	t.Run("body-checksum-mismatch", func(t *testing.T) {
		buf := clone()
		buf[len(buf)-1] ^= 0x80
		if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) || !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("body checksum err = %v, want ErrCorruptDelta+ErrChecksumMismatch", err)
		}
	})

	hdr, err := DecodeHeader(valid)
	if err != nil {
		t.Fatalf("DecodeHeader(valid): %v", err)
	}

	// Re-signed structural corruptions across header and all 5 sections.
	cases := []struct {
		name   string
		mutate func(buf []byte)
	}{
		{
			name: "unknown-header-flag",
			mutate: func(buf []byte) {
				f := binary.LittleEndian.Uint32(buf[12:16])
				binary.LittleEndian.PutUint32(buf[12:16], f|0x80000000)
			},
		},
		{
			name: "nonzero-reserved0",
			mutate: func(buf []byte) {
				binary.LittleEndian.PutUint32(buf[52:56], 1)
			},
		},
		{
			name: "nonzero-source-tag-padding",
			mutate: func(buf []byte) {
				buf[headerSourceOff+MaxSourceTagBytes-1] = 0xAA
			},
		},
		{
			name: "nonzero-inter-section-padding",
			mutate: func(buf []byte) {
				sec0 := hdr.Sections[SectionShadowBitmap]
				padPos := int(sec0.Offset + sec0.Length)
				buf[padPos] = 0x01
			},
		},
		{
			name: "sec1-unsorted-base-ordinals",
			mutate: func(buf []byte) {
				off := int(hdr.Sections[SectionShadowBitmap].Offset + shadowSubHeaderSize)
				a := binary.LittleEndian.Uint32(buf[off : off+4])
				c := binary.LittleEndian.Uint32(buf[off+4 : off+8])
				binary.LittleEndian.PutUint32(buf[off:off+4], c)
				binary.LittleEndian.PutUint32(buf[off+4:off+8], a)
			},
		},
		{
			name: "sec1-bitset-popcount-mismatch",
			mutate: func(buf []byte) {
				off := int(hdr.Sections[SectionShadowBitmap].Offset)
				baseCount := binary.LittleEndian.Uint32(buf[off : off+4])
				ordBytesAligned, _ := align8(uint64(baseCount) * 4)
				bitsetOff := off + int(shadowSubHeaderSize+ordBytesAligned)
				w := binary.LittleEndian.Uint64(buf[bitsetOff : bitsetOff+8])
				binary.LittleEndian.PutUint64(buf[bitsetOff:bitsetOff+8], w|1) // bit 0 wasn't set
			},
		},
		{
			name: "sec2-doc-reserved-nonzero",
			mutate: func(buf []byte) {
				off := int(hdr.Sections[SectionDocs].Offset + docsSubHeaderSize)
				binary.LittleEndian.PutUint32(buf[off+36:off+40], 1)
			},
		},
		{
			name: "sec2-ext-index-unsorted",
			mutate: func(buf []byte) {
				off := int(hdr.Sections[SectionDocs].Offset + docsSubHeaderSize)
				extOff := off + int(hdr.DocCount)*int(DeltaDocRecordSize)
				var tmp [16]byte
				copy(tmp[:], buf[extOff:extOff+16])
				copy(buf[extOff:extOff+16], buf[extOff+16:extOff+32])
				copy(buf[extOff+16:extOff+32], tmp[:])
			},
		},
		{
			name: "sec3-noncanonical-varint",
			mutate: func(buf []byte) {
				secOff := int(hdr.Sections[SectionPostings].Offset)
				termCount := binary.LittleEndian.Uint32(buf[secOff : secOff+4])
				termBytesLen := binary.LittleEndian.Uint64(buf[secOff+8 : secOff+16])
				postOff := secOff + int(postingsSubHeaderSize) + int(termCount)*int(termDictEntrySize) + int(termBytesLen)
				// Replace first posting byte with continuation bit (causes truncated/corrupt varint).
				buf[postOff] = 0x80
			},
		},
		{
			name: "sec4-nan-float32",
			mutate: func(buf []byte) {
				secOff := int(hdr.Sections[SectionVectors].Offset)
				vecCount := binary.LittleEndian.Uint32(buf[secOff : secOff+4])
				mapAligned, _ := align8(uint64(vecCount) * 4)
				dataOff := secOff + int(vectorsSubHeaderSize+mapAligned)
				binary.LittleEndian.PutUint32(buf[dataOff:dataOff+4], math.Float32bits(float32(math.NaN())))
			},
		},
		{
			name: "sec4-vec-owner-mismatch",
			mutate: func(buf []byte) {
				secOff := int(hdr.Sections[SectionVectors].Offset)
				binary.LittleEndian.PutUint32(buf[secOff+int(vectorsSubHeaderSize):secOff+int(vectorsSubHeaderSize)+4], 1)
			},
		},
		{
			name: "sec5-zero-shadowed-df",
			mutate: func(buf []byte) {
				secOff := int(hdr.Sections[SectionShadowedDF].Offset)
				entryOff := secOff + int(shadowedDFSubHeaderSize)
				binary.LittleEndian.PutUint32(buf[entryOff+8:entryOff+12], 0)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := clone()
			tc.mutate(buf)
			resignImage(buf)
			if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) {
				t.Fatalf("%s: OpenBytes err = %v, want ErrCorruptDelta", tc.name, err)
			}
		})
	}

	// Simulate 32-bit platform limit check AND P2-1 auth-before-size check.
	t.Run("platform-386-limit", func(t *testing.T) {
		if _, err := decodeHeaderWithLimit(valid[:HeaderSize], uint64(len(valid)-1)); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("decodeHeaderWithLimit err = %v, want ErrTooLarge", err)
		}
	})

	t.Run("p2-1-unauthenticated-filesize-flip-is-checksum-mismatch", func(t *testing.T) {
		buf := clone()
		// Corrupt FileSize to math.MaxUint64 WITHOUT re-signing HeaderXXH64.
		binary.LittleEndian.PutUint64(buf[64:72], math.MaxUint64-63)
		if _, err := OpenBytes(buf); !errors.Is(err, ErrCorruptDelta) || !errors.Is(err, ErrChecksumMismatch) || errors.Is(err, ErrTooLarge) {
			t.Fatalf("unauthenticated FileSize bit-flip err = %v, want ErrCorruptDelta+ErrChecksumMismatch (not ErrTooLarge)", err)
		}
	})

	t.Run("p1-3-and-p2-5-and-p2-9-resigned-corruptions", func(t *testing.T) {
		// Duplicate GlobalOrdinal in Section 2.
		bufDupOrd := clone()
		doc0Off := int(hdr.Sections[SectionDocs].Offset + docsSubHeaderSize)
		doc1Off := doc0Off + int(DeltaDocRecordSize)
		binary.LittleEndian.PutUint32(bufDupOrd[doc1Off+8:doc1Off+12], 1000) // matches doc 0
		resignImage(bufDupOrd)
		if _, err := OpenBytes(bufDupOrd); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("duplicate GlobalOrdinal err = %v, want ErrCorruptDelta", err)
		}

		// Section 5 DF exceeding max possible bound (shadowBase + extTomb + docCount).
		bufBigDF := clone()
		sec5EntryOff := int(hdr.Sections[SectionShadowedDF].Offset + shadowedDFSubHeaderSize)
		binary.LittleEndian.PutUint32(bufBigDF[sec5EntryOff+8:sec5EntryOff+12], 999)
		resignImage(bufBigDF)
		if _, err := OpenBytes(bufBigDF); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("unbounded Section 5 DF err = %v, want ErrCorruptDelta", err)
		}

		// SQ8 canonical corruptions: -0.0 scale, non-zero codes with scale==0, and overflow upper bound.
		bSQ8, _ := NewBuilder(1, 1, BuilderConfig{VectorDim: 3, QuantKind: QuantSQ8})
		_ = bSQ8.AddDoc(DeltaDocInput{ExternalID: 1, Vector: []float32{2.0, 2.0, 2.0}})
		sq8Raw, _, _ := bSQ8.BuildBytes()
		sq8Hdr, _ := DecodeHeader(sq8Raw)
		sec4Off := int(sq8Hdr.Sections[SectionVectors].Offset)
		mapAligned, _ := align8(4)
		metaOff := sec4Off + int(vectorsSubHeaderSize+mapAligned)
		dataOff := metaOff + int(sq8MetaEntrySize)

		// Non-zero code with scale == 0.
		sq8BadCode := append([]byte(nil), sq8Raw...)
		sq8BadCode[dataOff] = 1
		resignImage(sq8BadCode)
		if _, err := OpenBytes(sq8BadCode); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("SQ8 non-zero code with scale=0 err = %v, want ErrCorruptDelta", err)
		}

		// Negative zero in per-vector scale.
		sq8NegZero := append([]byte(nil), sq8Raw...)
		binary.LittleEndian.PutUint32(sq8NegZero[metaOff+4:metaOff+8], 0x80000000)
		resignImage(sq8NegZero)
		if _, err := OpenBytes(sq8NegZero); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("SQ8 -0.0 scale err = %v, want ErrCorruptDelta", err)
		}

		// Dequantization upper bound overflow (minVal=MaxFloat32, scale=1e36).
		sq8Overflow := append([]byte(nil), sq8Raw...)
		binary.LittleEndian.PutUint32(sq8Overflow[metaOff:metaOff+4], math.Float32bits(math.MaxFloat32))
		binary.LittleEndian.PutUint32(sq8Overflow[metaOff+4:metaOff+8], math.Float32bits(1e36))
		resignImage(sq8Overflow)
		if _, err := OpenBytes(sq8Overflow); !errors.Is(err, ErrCorruptDelta) {
			t.Fatalf("SQ8 upper-bound overflow err = %v, want ErrCorruptDelta", err)
		}
	})
}

func TestDeltaStackLifecycleAndLatestWins(t *testing.T) {
	dir := t.TempDir()

	// Empty stack (0 deltas).
	emptySt, err := OpenStack(nil, WithExpectedBaseGen(50))
	if err != nil {
		t.Fatalf("OpenStack(nil): %v", err)
	}
	if emptySt.Len() != 0 || emptySt.BaseGen() != 50 || emptySt.LiveDeltaDocCount() != 0 || emptySt.ShadowedBaseCount() != 0 {
		t.Fatalf("unexpected empty stack state: len=%d gen=%d live=%d shadow=%d",
			emptySt.Len(), emptySt.BaseGen(), emptySt.LiveDeltaDocCount(), emptySt.ShadowedBaseCount())
	}
	if emptySt.IsBaseShadowed(1) || emptySt.IsDeltaDocShadowed(0, 0) {
		t.Fatal("empty stack reported shadowed")
	}
	if _, _, found := emptySt.LookupExternalID(1); found {
		t.Fatal("empty stack unexpectedly found extID")
	}
	if added, shadowed := emptySt.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
		t.Fatalf("empty stack TermDFDelta = (%d, %d), want (0, 0)", added, shadowed)
	}
	if err := emptySt.Close(); err != nil {
		t.Fatalf("empty stack Close: %v", err)
	}

	// Build 4 stacked deltas on BaseGen=100, DeltaSeq=1,2,3,4.
	// D0 (seq=1):
	//   shadow base: {5, 10}
	//   shadowedDF:  alpha:1, beta:1
	//   docs:
	//     local 0: ext=1001, tokens=10, terms={alpha:2, beta:1}, payload="d0-1001"
	//     local 1: ext=1002, tokens=20, terms={alpha:1, gamma:3}, payload="d0-1002"
	//     local 2: ext=1003, tokens=30, terms={beta:2}, payload="d0-1003"
	p0 := filepath.Join(dir, "d0.vdelta")
	b0, _ := NewBuilder(100, 1, BuilderConfig{SourceTag: "daily", MinOrdinal: 1000})
	_ = b0.ShadowBaseOrdinal(5)
	_ = b0.ShadowBaseOrdinal(10)
	_ = b0.RecordShadowedTermDF("alpha", 1)
	_ = b0.RecordShadowedTermDF("beta", 1)
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1001, TokenCount: 10, Payload: []byte("d0-1001"), Terms: []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}}})
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1002, TokenCount: 20, Payload: []byte("d0-1002"), Terms: []TermFreq{{Term: "alpha", TF: 1}, {Term: "gamma", TF: 3}}})
	_ = b0.AddDoc(DeltaDocInput{ExternalID: 1003, TokenCount: 30, Payload: []byte("d0-1003"), Terms: []TermFreq{{Term: "beta", TF: 2}}})
	if _, err := b0.WriteFile(p0); err != nil {
		t.Fatalf("write d0: %v", err)
	}

	// D1 (seq=2):
	//   shadow base: {20} (disjoint from D0's {5, 10} -> union={5,10,20}, count=3)
	//   tombstone ext: {1002, 9999} (shadows D0 local 1, plus base-only ext 9999)
	//   shadowedDF: alpha:2
	//   docs:
	//     local 0: ext=1001 (supersedes D0 local 0!), tokens=12, terms={beta:4, delta:1}, payload="d1-1001"
	p1 := filepath.Join(dir, "d1.vdelta")
	b1, _ := NewBuilder(100, 2, BuilderConfig{SourceTag: "daily", MinOrdinal: 2000})
	_ = b1.ShadowBaseOrdinal(20)
	_ = b1.TombstoneExternalID(1002)
	_ = b1.TombstoneExternalID(9999)
	_ = b1.RecordShadowedTermDF("alpha", 2)
	_ = b1.AddDoc(DeltaDocInput{ExternalID: 1001, TokenCount: 12, Payload: []byte("d1-1001"), Terms: []TermFreq{{Term: "beta", TF: 4}, {Term: "delta", TF: 1}}})
	if _, err := b1.WriteFile(p1); err != nil {
		t.Fatalf("write d1: %v", err)
	}

	// D2 (seq=3):
	//   tombstone ext: {1003} (shadows D0 local 2!)
	//   docs:
	//     local 0: ext=1004, tokens=40, terms={alpha:5}, payload="d2-1004"
	p2 := filepath.Join(dir, "d2.vdelta")
	b2, _ := NewBuilder(100, 3, BuilderConfig{SourceTag: "daily", MinOrdinal: 3000})
	_ = b2.TombstoneExternalID(1003)
	_ = b2.AddDoc(DeltaDocInput{ExternalID: 1004, TokenCount: 40, Payload: []byte("d2-1004"), Terms: []TermFreq{{Term: "alpha", TF: 5}}})
	if _, err := b2.WriteFile(p2); err != nil {
		t.Fatalf("write d2: %v", err)
	}

	// D3 (seq=4):
	//   resurrects ext=1002 (tombstoned in D1!)
	//   docs:
	//     local 0: ext=1002, tokens=25, terms={gamma:2, omega:1}, payload="d3-1002"
	p3 := filepath.Join(dir, "d3.vdelta")
	b3, _ := NewBuilder(100, 4, BuilderConfig{SourceTag: "daily", MinOrdinal: 4000})
	_ = b3.AddDoc(DeltaDocInput{ExternalID: 1002, TokenCount: 25, Payload: []byte("d3-1002"), Terms: []TermFreq{{Term: "gamma", TF: 2}, {Term: "omega", TF: 1}}})
	if _, err := b3.WriteFile(p3); err != nil {
		t.Fatalf("write d3: %v", err)
	}

	st, err := OpenStack([]string{p0, p1, p2, p3}, WithExpectedBaseGen(100))
	if err != nil {
		t.Fatalf("OpenStack: %v", err)
	}
	defer func() { _ = st.Close() }()

	if st.Len() != 4 || st.BaseGen() != 100 {
		t.Fatalf("stack len=%d baseGen=%d, want 4, 100", st.Len(), st.BaseGen())
	}
	// Union of shadowed base ordinals: {5, 10, 20} -> 3 unique.
	if st.ShadowedBaseCount() != 3 {
		t.Fatalf("ShadowedBaseCount = %d, want 3", st.ShadowedBaseCount())
	}
	for _, ord := range []uint32{5, 10, 20} {
		if !st.IsBaseShadowed(ord) {
			t.Fatalf("IsBaseShadowed(%d) = false, want true", ord)
		}
	}
	if st.IsBaseShadowed(6) || st.IsBaseShadowed(19) {
		t.Fatal("IsBaseShadowed unexpected hit")
	}

	// Live docs: D1(0)=1001(12 tok), D2(0)=1004(40 tok), D3(0)=1002(25 tok) => 3 live docs, 77 tokens.
	// Shadowed docs: D0(0), D0(1), D0(2) all shadowed!
	if st.LiveDeltaDocCount() != 3 {
		t.Fatalf("LiveDeltaDocCount = %d, want 3", st.LiveDeltaDocCount())
	}
	if st.LiveTotalTokens() != 77 {
		t.Fatalf("LiveTotalTokens = %d, want 77", st.LiveTotalTokens())
	}
	for localOrd := uint32(0); localOrd < 3; localOrd++ {
		if !st.IsDeltaDocShadowed(0, localOrd) {
			t.Fatalf("D0 localOrd %d should be shadowed", localOrd)
		}
	}
	for _, live := range [][2]int{{1, 0}, {2, 0}, {3, 0}} {
		if st.IsDeltaDocShadowed(live[0], uint32(live[1])) {
			t.Fatalf("D%d localOrd %d should be live", live[0], live[1])
		}
	}

	// ExternalID lookup (latest delta wins, tombstones hide deleted docs, resurrections work).
	if di, lo, ok := st.LookupExternalID(1001); !ok || di != 1 || lo != 0 {
		t.Fatalf("LookupExternalID(1001) = (%d,%d,%v), want (1,0,true)", di, lo, ok)
	}
	if di, lo, ok := st.LookupExternalID(1002); !ok || di != 3 || lo != 0 {
		t.Fatalf("LookupExternalID(1002) = (%d,%d,%v), want (3,0,true)", di, lo, ok)
	}
	if _, _, ok := st.LookupExternalID(1003); ok {
		t.Fatal("LookupExternalID(1003) should be false (tombstoned in D2)")
	}
	if di, lo, ok := st.LookupExternalID(1004); !ok || di != 2 || lo != 0 {
		t.Fatalf("LookupExternalID(1004) = (%d,%d,%v), want (2,0,true)", di, lo, ok)
	}
	if _, _, ok := st.LookupExternalID(9999); ok {
		t.Fatal("LookupExternalID(9999) should be false (tombstoned base-only)")
	}
	if !st.IsExternalIDTombstoned(1003) || !st.IsExternalIDTombstoned(9999) {
		t.Fatal("expected 1003 and 9999 to be tombstoned")
	}
	if st.IsExternalIDTombstoned(1002) || st.IsExternalIDTombstoned(1004) {
		t.Fatal("resurrected 1002 and live 1004 must not be tombstoned")
	}
	if !st.IsBaseExternalIDShadowed(1001) || !st.IsBaseExternalIDShadowed(1003) || !st.IsBaseExternalIDShadowed(9999) {
		t.Fatal("expected 1001, 1003, 9999 base docs to be shadowed")
	}
	if st.IsBaseExternalIDShadowed(77777) {
		t.Fatal("unexpected base external ID shadow for untouched ID")
	}

	// DocPayloadInto on DeltaStack.
	buf := make([]byte, 0, 32)
	gotP, ok := st.DocPayloadInto(1, 0, buf)
	if !ok || string(gotP) != "d1-1001" {
		t.Fatalf("DocPayloadInto(1, 0) = %q, %v", gotP, ok)
	}
	gotSlice, ok := st.DocPayloadSlice(3, 0)
	if !ok || string(gotSlice) != "d3-1002" {
		t.Fatalf("DocPayloadSlice(3, 0) = %q, %v", gotSlice, ok)
	}

	// ForEachLivePosting & TermDFDelta exact agreement across EVERY term!
	type livePost struct {
		d  int
		lo uint32
		tf uint32
	}
	checkTerm := func(term string, wantPosts []livePost, wantShadowed uint32) {
		t.Helper()
		var got []livePost
		st.ForEachLivePosting(term, func(deltaIdx int, localOrd, tf uint32) bool {
			got = append(got, livePost{deltaIdx, localOrd, tf})
			return true
		})
		if fmt.Sprint(got) != fmt.Sprint(wantPosts) {
			t.Fatalf("ForEachLivePosting(%q) = %v, want %v", term, got, wantPosts)
		}
		added, shadowed := st.TermDFDelta(term)
		if added != uint32(len(wantPosts)) || shadowed != wantShadowed {
			t.Fatalf("TermDFDelta(%q) = (added=%d, shadowed=%d), want (%d, %d)",
				term, added, shadowed, len(wantPosts), wantShadowed)
		}
	}

	// alpha: D0 had 2 docs (both shadowed!), D2 has 1 live doc (local 0, tf=5). Shadowed base DF: 1+2=3.
	checkTerm("alpha", []livePost{{2, 0, 5}}, 3)
	// beta: D0 had 2 docs (both shadowed!), D1 has 1 live doc (local 0, tf=4). Shadowed base DF: 1.
	checkTerm("beta", []livePost{{1, 0, 4}}, 1)
	// gamma: D0 had 1 doc (shadowed!), D3 has 1 live doc (local 0, tf=2). Shadowed base DF: 0.
	checkTerm("gamma", []livePost{{3, 0, 2}}, 0)
	// delta: D1 has 1 live doc (local 0, tf=1).
	checkTerm("delta", []livePost{{1, 0, 1}}, 0)
	// omega: D3 has 1 live doc (local 0, tf=1).
	checkTerm("omega", []livePost{{3, 0, 1}}, 0)
	// missing term: 0, 0.
	checkTerm("absent", nil, 0)

	// Stack error enforcement: non-monotonic DeltaSeq and mismatched BaseGen.
	if _, err := OpenStack([]string{p1, p0}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrInvalidDeltaSeq) {
		t.Fatalf("decreasing DeltaSeq err = %v, want ErrInvalidStack+ErrInvalidDeltaSeq", err)
	}
	if _, err := OpenStack([]string{p0, p0}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrInvalidDeltaSeq) {
		t.Fatalf("duplicate DeltaSeq err = %v, want ErrInvalidStack+ErrInvalidDeltaSeq", err)
	}

	pOtherGen := filepath.Join(dir, "othergen.vdelta")
	bOther, _ := NewBuilder(200, 5, BuilderConfig{})
	if _, err := bOther.WriteFile(pOtherGen); err != nil {
		t.Fatalf("write othergen: %v", err)
	}
	if _, err := OpenStack([]string{p0, pOtherGen}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("mismatched BaseGen err = %v, want ErrInvalidStack+ErrBaseGenMismatch", err)
	}
}

func TestConcurrentReadsAndCloseRaceFree(t *testing.T) {
	dir := t.TempDir()
	p0 := filepath.Join(dir, "race0.vdelta")
	p1 := filepath.Join(dir, "race1.vdelta")

	b0, _ := NewBuilder(1, 1, BuilderConfig{MinOrdinal: 1000, VectorDim: 4, QuantKind: QuantSQ8})
	for i := uint32(0); i < 64; i++ {
		_ = b0.ShadowBaseOrdinal(i * 3)
		_ = b0.AddDoc(DeltaDocInput{
			ExternalID: uint64(i + 1),
			TokenCount: 10,
			Payload:    []byte("concurrent-payload"),
			Terms:      []TermFreq{{Term: "shared", TF: 2}},
			Vector:     []float32{float32(i), -1, 2, 3},
		})
	}
	if _, err := b0.WriteFile(p0); err != nil {
		t.Fatalf("write p0: %v", err)
	}

	b1, _ := NewBuilder(1, 2, BuilderConfig{MinOrdinal: 2000, VectorDim: 4, QuantKind: QuantSQ8})
	for i := uint32(0); i < 16; i++ {
		_ = b1.AddDoc(DeltaDocInput{
			ExternalID: uint64(i + 1), // overwrite first 16 docs
			TokenCount: 12,
			Payload:    []byte("updated-payload"),
			Terms:      []TermFreq{{Term: "shared", TF: 3}},
			Vector:     []float32{1, 2, 3, float32(i)},
		})
	}
	if _, err := b1.WriteFile(p1); err != nil {
		t.Fatalf("write p1: %v", err)
	}

	// Segment concurrent read + Close.
	seg, err := Open(p0)
	if err != nil {
		t.Fatalf("Open p0: %v", err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32)
			vbuf := make([]float32, 4)
			for j := 0; j < 200; j++ {
				_ = seg.IsShadowed(uint32(j % 128))
				_, _ = seg.LookupExternalID(uint64(j%64 + 1))
				_, _ = seg.DocPayloadInto(uint32(j%64), buf)
				_, _ = seg.VectorFloat32Into(uint32(j%64), vbuf)
				seg.ForEachPosting("shared", func(uint32, uint32) bool { return j%5 != 0 })
			}
		}()
	}
	runtime.Gosched()
	if err := seg.Close(); err != nil {
		t.Fatalf("seg.Close: %v", err)
	}
	wg.Wait()

	// DeltaStack concurrent read + Close.
	st, err := OpenStack([]string{p0, p1})
	if err != nil {
		t.Fatalf("OpenStack: %v", err)
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32)
			for j := 0; j < 200; j++ {
				_ = st.IsBaseShadowed(uint32(j % 128))
				_ = st.IsDeltaDocShadowed(0, uint32(j%64))
				_, _, _ = st.LookupExternalID(uint64(j%64 + 1))
				_, _ = st.DocPayloadInto(0, uint32(j%64), buf)
				_, _ = st.TermDFDelta("shared")
				st.ForEachLivePosting("shared", func(int, uint32, uint32) bool { return j%7 != 0 })
			}
		}()
	}
	runtime.Gosched()
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close idempotent: %v", err)
	}
}

func TestAccessorsOptionsNilAndPostCloseSafety(t *testing.T) {
	// QuantKind.String coverage.
	if QuantNone.String() != "none" || QuantFloat32.String() != "float32" || QuantSQ8.String() != "sq8" || !strings.HasPrefix(QuantKind(7).String(), "unknown") {
		t.Fatalf("unexpected QuantKind.String outputs")
	}

	raw, _ := makeRichFloat32Delta(t, 42, 10)

	// OpenOption mismatch enforcement + WithPanicOnFault(false).
	if _, err := OpenBytes(raw, WithExpectedBaseGen(99)); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("WithExpectedBaseGen mismatch = %v, want ErrBaseGenMismatch", err)
	}
	if _, err := OpenBytes(raw, WithExpectedSourceTag("wrong-tag")); !errors.Is(err, ErrSourceTagMismatch) {
		t.Fatalf("WithExpectedSourceTag mismatch = %v, want ErrSourceTagMismatch", err)
	}
	if _, err := Open(filepath.Join(t.TempDir(), "does-not-exist.vdelta")); err == nil {
		t.Fatal("Open missing file unexpectedly succeeded")
	}
	bFail, _ := NewBuilder(1, 1, BuilderConfig{})
	if _, err := bFail.WriteFile(filepath.Join(t.TempDir(), "no-such-dir", "x.vdelta")); err == nil {
		t.Fatal("WriteFile into missing dir unexpectedly succeeded")
	}

	seg, err := OpenBytes(raw, WithPanicOnFault(false))
	if err != nil {
		t.Fatalf("OpenBytes(WithPanicOnFault(false)): %v", err)
	}
	hdr := seg.Header()
	if hdr.BaseGen != 42 || hdr.DeltaSeq != 10 || hdr.SourceTag() != "feed-primary" {
		t.Fatalf("seg.Header() mismatch: %+v", hdr)
	}
	if err := seg.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity without panicOnFault: %v", err)
	}
	if err := seg.WithFaultGuard(nil); err != nil {
		t.Fatalf("WithFaultGuard(nil) = %v, want nil", err)
	}
	if ext, ok := seg.TombstonedExternalIDAt(0); !ok || ext != 0xdeadbeef0001 {
		t.Fatalf("TombstonedExternalIDAt(0) = (0x%x, %v)", ext, ok)
	}
	if term, df, ok := seg.TermEntry(0); !ok || string(term) != "alpha" || df != 2 {
		t.Fatalf("TermEntry(0) = (%q, %d, %v)", term, df, ok)
	}
	if term, df, ok := seg.ShadowedTermDFEntry(0); !ok || string(term) != "alpha" || df != 3 {
		t.Fatalf("ShadowedTermDFEntry(0) = (%q, %d, %v)", term, df, ok)
	}

	// Early-stop callbacks on Segment iterators.
	stopCount := 0
	seg.ForEachShadowedBaseOrdinal(func(uint32) bool { stopCount++; return false })
	seg.ForEachTombstonedExternalID(func(uint64) bool { stopCount++; return false })
	seg.ForEachTerm(func([]byte, uint32) bool { stopCount++; return false })
	seg.ForEachPosting("alpha", func(uint32, uint32) bool { stopCount++; return false })
	seg.ForEachShadowedTermDF(func([]byte, uint32) bool { stopCount++; return false })
	if stopCount != 5 {
		t.Fatalf("early-stop iterator count = %d, want 5", stopCount)
	}

	// Post-close fail-closed behavior on Segment.
	if err := seg.Close(); err != nil {
		t.Fatalf("seg.Close: %v", err)
	}
	if err := seg.VerifyIntegrity(); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close VerifyIntegrity = %v, want ErrClosed", err)
	}
	if err := seg.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close WithFaultGuard(nil) = %v, want ErrClosed", err)
	}
	if seg.IsShadowed(12) || seg.IsExternalIDShadowed(0xdeadbeef0001) || seg.TermDF("alpha") != 0 || seg.ShadowedTermDF("alpha") != 0 {
		t.Fatal("post-close Segment read unexpectedly returned truthy")
	}
	if _, ok := seg.Doc(0); ok {
		t.Fatal("post-close Doc unexpectedly succeeded")
	}
	if _, ok := seg.LookupExternalID(101); ok {
		t.Fatal("post-close LookupExternalID unexpectedly succeeded")
	}
	if _, ok := seg.DocPayloadInto(0, nil); ok {
		t.Fatal("post-close DocPayloadInto unexpectedly succeeded")
	}
	if _, ok := seg.DocPayloadSlice(0); ok {
		t.Fatal("post-close DocPayloadSlice unexpectedly succeeded")
	}
	if _, ok := seg.VectorRawBytes(0); ok {
		t.Fatal("post-close VectorRawBytes unexpectedly succeeded")
	}
	if _, ok := seg.VectorFloat32Into(0, nil); ok {
		t.Fatal("post-close VectorFloat32Into unexpectedly succeeded")
	}

	// Nil Segment receiver safety.
	var nilSeg *Segment
	if !nilSeg.Closed() || nilSeg.Close() != nil || nilSeg.Header() != (Header{}) ||
		nilSeg.BaseGen() != 0 || nilSeg.DeltaSeq() != 0 || nilSeg.SourceTag() != "" ||
		nilSeg.MinOrdinal() != 0 || nilSeg.DocCount() != 0 || nilSeg.TombstoneCount() != 0 ||
		nilSeg.ShadowedBaseCount() != 0 || nilSeg.TombstonedExternalIDCount() != 0 ||
		nilSeg.TotalTokens() != 0 || nilSeg.TermCount() != 0 || nilSeg.ShadowedTermDFCount() != 0 ||
		nilSeg.VectorCount() != 0 || nilSeg.VectorBlockInfo() != (VectorBlockInfo{}) {
		t.Fatal("nil Segment accessors returned unexpected values")
	}

	// OpenStackBytes empty + error + dense ForEachShadowedBaseOrdinal + Segment/Doc/Closed.
	emptyBytesSt, err := OpenStackBytes(nil, WithExpectedBaseGen(123))
	if err != nil || emptyBytesSt.BaseGen() != 123 || emptyBytesSt.Closed() {
		t.Fatalf("OpenStackBytes(nil): err=%v gen=%d", err, emptyBytesSt.BaseGen())
	}
	_ = emptyBytesSt.Close()

	if _, err := OpenStackBytes([][]byte{raw, []byte("corrupt")}); !errors.Is(err, ErrCorruptDelta) {
		t.Fatalf("OpenStackBytes corrupt = %v, want ErrCorruptDelta", err)
	}

	st, err := OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatalf("OpenStackBytes valid: %v", err)
	}
	if st.Closed() {
		t.Fatal("DeltaStack unexpectedly closed")
	}
	sv, ok := st.Segment(0)
	if !ok || !sv.Valid() || sv.BaseGen() != 42 || sv.DeltaSeq() != 10 || sv.SourceTag() != "feed-primary" ||
		sv.MinOrdinal() != 1000 || sv.DocCount() != 3 || sv.TombstoneCount() != 9 ||
		sv.ShadowedBaseCount() != 6 || sv.TombstonedExternalIDCount() != 3 || sv.TotalTokens() != 45 ||
		sv.TermCount() != 5 || sv.ShadowedTermDFCount() != 2 || sv.VectorCount() != 2 ||
		sv.Header().BaseGen != 42 || sv.VectorBlockInfo().VectorDim != 4 ||
		!sv.IsShadowed(12) || !sv.IsExternalIDShadowed(0xdeadbeef0001) ||
		sv.TermDF("alpha") != 2 || sv.ShadowedTermDF("alpha") != 3 {
		t.Fatal("SegmentView read methods returned unexpected values")
	}
	if err := sv.VerifyIntegrity(); err != nil {
		t.Fatalf("SegmentView.VerifyIntegrity: %v", err)
	}
	if err := sv.WithFaultGuard(func() error {
		if _, ok := sv.Doc(0); !ok {
			return errors.New("doc 0 miss")
		}
		if _, ok := sv.LookupExternalID(101); !ok {
			return errors.New("ext 101 miss")
		}
		if _, ok := sv.DocPayloadInto(0, nil); !ok {
			return errors.New("payload into miss")
		}
		if _, ok := sv.DocPayloadSlice(0); !ok {
			return errors.New("payload slice miss")
		}
		if _, _, ok := sv.TermEntry(0); !ok {
			return errors.New("term entry miss")
		}
		if _, _, ok := sv.ShadowedTermDFEntry(0); !ok {
			return errors.New("shadowed df entry miss")
		}
		if _, ok := sv.VectorOwnerLocalOrd(0); !ok {
			return errors.New("vec owner miss")
		}
		if _, ok := sv.VectorRawBytes(0); !ok {
			return errors.New("vec raw miss")
		}
		if _, ok := sv.VectorFloat32Into(0, nil); !ok {
			return errors.New("vec f32 miss")
		}
		sv.ForEachTerm(func([]byte, uint32) bool { return false })
		sv.ForEachPosting("alpha", func(uint32, uint32) bool { return false })
		sv.ForEachShadowedTermDF(func([]byte, uint32) bool { return false })
		if ord, ok := sv.ShadowedBaseOrdinalAt(0); !ok || ord != 12 {
			return errors.New("ShadowedBaseOrdinalAt mismatch")
		}
		if ext, ok := sv.TombstonedExternalIDAt(0); !ok || ext != 0xdeadbeef0001 {
			return errors.New("TombstonedExternalIDAt mismatch")
		}
		var baseCnt, tombCnt int
		sv.ForEachShadowedBaseOrdinal(func(uint32) bool { baseCnt++; return true })
		sv.ForEachTombstonedExternalID(func(uint64) bool { tombCnt++; return true })
		if baseCnt != 6 || tombCnt != 3 {
			return fmt.Errorf("SegmentView enumerator counts = (%d,%d), want (6,3)", baseCnt, tombCnt)
		}
		return nil
	}); err != nil {
		t.Fatalf("SegmentView.WithFaultGuard: %v", err)
	}
	var stackTombs []uint64
	st.ForEachTombstonedExternalID(func(extHash uint64) bool {
		stackTombs = append(stackTombs, extHash)
		return true
	})
	if fmt.Sprint(stackTombs) != fmt.Sprint([]uint64{0xdeadbeef0001, 0xdeadbeef0002, 0xdeadbeef0009}) {
		t.Fatalf("DeltaStack.ForEachTombstonedExternalID = %v", stackTombs)
	}
	tombStop := 0
	st.ForEachTombstonedExternalID(func(uint64) bool { tombStop++; return false })
	if tombStop != 1 {
		t.Fatalf("ForEachTombstonedExternalID early stop = %d, want 1", tombStop)
	}
	if _, ok := st.Segment(-1); ok {
		t.Fatal("DeltaStack.Segment(-1) unexpectedly succeeded")
	}
	if _, ok := st.Segment(1); ok {
		t.Fatal("DeltaStack.Segment(1) unexpectedly succeeded")
	}
	if d, ok := st.Doc(0, 0); !ok || d.ExternalID != 101 {
		t.Fatalf("DeltaStack.Doc(0,0) = %+v, %v", d, ok)
	}
	if _, ok := st.Doc(-1, 0); ok {
		t.Fatal("DeltaStack.Doc(-1,0) unexpectedly succeeded")
	}
	var denseOrds []uint32
	st.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		denseOrds = append(denseOrds, ord)
		return true
	})
	if fmt.Sprint(denseOrds) != "[12 64 65 191 500 999]" {
		t.Fatalf("dense ForEachShadowedBaseOrdinal = %v", denseOrds)
	}
	denseStop := 0
	st.ForEachShadowedBaseOrdinal(func(uint32) bool { denseStop++; return false })
	if denseStop != 1 {
		t.Fatalf("dense early stop = %d, want 1", denseStop)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}
	if !st.Closed() || st.IsBaseShadowed(12) || st.IsDeltaDocShadowed(0, 0) {
		t.Fatal("post-close DeltaStack unexpectedly active")
	}
	if _, ok := st.Segment(0); ok {
		t.Fatal("post-close DeltaStack.Segment(0) unexpectedly succeeded")
	}
	if err := st.WithFaultGuard(func() error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close DeltaStack.WithFaultGuard = %v, want ErrClosed", err)
	}
	if _, _, ok := st.LookupExternalID(101); ok {
		t.Fatal("post-close DeltaStack.LookupExternalID unexpectedly hit")
	}
	if added, shadowed := st.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
		t.Fatalf("post-close TermDFDelta = (%d,%d), want (0,0)", added, shadowed)
	}

	// Nil DeltaStack receiver safety.
	var nilSt *DeltaStack
	if !nilSt.Closed() || nilSt.Close() != nil || nilSt.Len() != 0 || nilSt.BaseGen() != 0 ||
		nilSt.LiveDeltaDocCount() != 0 || nilSt.LiveTotalTokens() != 0 || nilSt.ShadowedBaseCount() != 0 {
		t.Fatal("nil DeltaStack accessors returned unexpected values")
	}
}

func TestFableR1RegressionMatrix(t *testing.T) {
	// P0-1: Duplicate shadowed base ordinal across deltas MUST fail with ErrInvalidStack.
	t.Run("p0-1-duplicate-base-ordinal-rejected", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.ShadowBaseOrdinal(5)
		_ = b0.RecordShadowedTermDF("alpha", 1)
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 1, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r0, _, err := b0.BuildBytes()
		if err != nil {
			t.Fatalf("b0: %v", err)
		}

		b1, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 2000})
		_ = b1.ShadowBaseOrdinal(5) // duplicates D0's shadow of base ordinal 5
		_ = b1.RecordShadowedTermDF("alpha", 1)
		_ = b1.AddDoc(DeltaDocInput{ExternalID: 1, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r1, _, err := b1.BuildBytes()
		if err != nil {
			t.Fatalf("b1: %v", err)
		}

		if _, err := OpenStackBytes([][]byte{r0, r1}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("duplicate base ordinal shadow err = %v, want ErrInvalidStack", err)
		}
	})

	// P0-1: Redundant re-tombstone without intervening resurrection MUST fail with ErrInvalidStack,
	// whereas valid tombstone -> resurrect -> re-tombstone succeeds with exact TermDFDelta.
	t.Run("p0-1-redundant-tombstone-vs-resurrect-retombstone", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 42, Terms: []TermFreq{{Term: "alpha", TF: 1}}})
		r0, _, _ := b0.BuildBytes()

		b1, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 2000})
		_ = b1.TombstoneExternalID(42)
		r1, _, _ := b1.BuildBytes()

		b2Dup, _ := NewBuilder(10, 3, BuilderConfig{SourceTag: "s", MinOrdinal: 3000})
		_ = b2Dup.TombstoneExternalID(42) // redundant without resurrection!
		r2Dup, _, _ := b2Dup.BuildBytes()

		if _, err := OpenStackBytes([][]byte{r0, r1, r2Dup}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("redundant re-tombstone err = %v, want ErrInvalidStack", err)
		}

		// Valid: add (D0) -> tombstone (D1) -> resurrect (D2) -> re-tombstone (D3).
		b2Res, _ := NewBuilder(10, 3, BuilderConfig{SourceTag: "s", MinOrdinal: 3000})
		_ = b2Res.AddDoc(DeltaDocInput{ExternalID: 42, Terms: []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}}})
		r2Res, _, _ := b2Res.BuildBytes()

		b3Retomb, _ := NewBuilder(10, 4, BuilderConfig{SourceTag: "s", MinOrdinal: 4000})
		_ = b3Retomb.TombstoneExternalID(42)
		r3Retomb, _, _ := b3Retomb.BuildBytes()

		st, err := OpenStackBytes([][]byte{r0, r1, r2Res, r3Retomb})
		if err != nil {
			t.Fatalf("valid resurrect -> re-tombstone failed: %v", err)
		}
		defer func() { _ = st.Close() }()

		if st.LiveDeltaDocCount() != 0 {
			t.Fatalf("LiveDeltaDocCount = %d, want 0", st.LiveDeltaDocCount())
		}
		if !st.IsExternalIDTombstoned(42) {
			t.Fatal("expected ExternalID 42 tombstoned after D3")
		}
		if added, shadowed := st.TermDFDelta("alpha"); added != 0 || shadowed != 0 {
			t.Fatalf("TermDFDelta(alpha) = (%d,%d), want (0,0)", added, shadowed)
		}
		if added, shadowed := st.TermDFDelta("beta"); added != 0 || shadowed != 0 {
			t.Fatalf("TermDFDelta(beta) = (%d,%d), want (0,0)", added, shadowed)
		}
	})

	// P1-3: Cross-delta GlobalOrdinal collision and base-shadow collision rejected in DeltaStack.
	t.Run("p1-3-stack-global-ordinal-uniqueness-and-base-disjointness", func(t *testing.T) {
		b0, _ := NewBuilder(10, 1, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b0.ShadowBaseOrdinal(50)
		_ = b0.AddDoc(DeltaDocInput{ExternalID: 1}) // GlobalOrdinal=1000
		r0, _, _ := b0.BuildBytes()

		// Colliding live GlobalOrdinal=1000 with different ExternalID=2.
		b1Dup, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 1000})
		_ = b1Dup.AddDoc(DeltaDocInput{ExternalID: 2}) // GlobalOrdinal=1000!
		r1Dup, _, _ := b1Dup.BuildBytes()
		if _, err := OpenStackBytes([][]byte{r0, r1Dup}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("duplicate live GlobalOrdinal err = %v, want ErrInvalidStack", err)
		}

		// Live delta doc GlobalOrdinal=50 colliding with D0's ShadowBaseOrdinal(50).
		b1BaseCol, _ := NewBuilder(10, 2, BuilderConfig{SourceTag: "s", MinOrdinal: 50})
		_ = b1BaseCol.AddDoc(DeltaDocInput{ExternalID: 2}) // GlobalOrdinal=50!
		r1BaseCol, _, _ := b1BaseCol.BuildBytes()
		if _, err := OpenStackBytes([][]byte{r0, r1BaseCol}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("live GlobalOrdinal colliding with base shadow err = %v, want ErrInvalidStack", err)
		}
	})

	// P1-4: SQ8 extreme span > MaxFloat32 rejected; max finite span [0, MaxFloat32] dequantizes finitely in float64; -0.0 normalized.
	t.Run("p1-4-sq8-span-guard-and-float64-dequant", func(t *testing.T) {
		b, _ := NewBuilder(1, 1, BuilderConfig{VectorDim: 2, QuantKind: QuantSQ8})
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 1,
			Vector:     []float32{-math.MaxFloat32, math.MaxFloat32},
		}); !errors.Is(err, ErrNonFiniteFloat) || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("SQ8 span > MaxFloat32 err = %v, want ErrNonFiniteFloat+ErrInvalidInput", err)
		}

		// Max valid span [0, MaxFloat32] + negative zero input must succeed and dequantize finitely.
		negZero := float32(math.Copysign(0, -1))
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 2,
			Vector:     []float32{negZero, math.MaxFloat32},
		}); err != nil {
			t.Fatalf("SQ8 valid max span AddDoc: %v", err)
		}
		if err := b.AddDoc(DeltaDocInput{
			ExternalID: 3,
			Vector:     []float32{negZero, negZero},
		}); err != nil {
			t.Fatalf("SQ8 -0.0 constant AddDoc: %v", err)
		}
		raw, _, err := b.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes SQ8: %v", err)
		}
		seg, err := OpenBytes(raw)
		if err != nil {
			t.Fatalf("OpenBytes SQ8: %v", err)
		}
		defer func() { _ = seg.Close() }()

		dst := make([]float32, 2)
		v0, ok := seg.VectorFloat32Into(0, dst)
		if !ok || !isFiniteFloat32(v0[0]) || !isFiniteFloat32(v0[1]) {
			t.Fatalf("VectorFloat32Into(0) non-finite: %v (ok=%v)", v0, ok)
		}
		_, min1, scale1, ok := seg.VectorSQ8(1)
		if !ok || isNegZeroFloat32(min1) || isNegZeroFloat32(scale1) {
			t.Fatalf("SQ8 -0.0 not normalized: min=%08x scale=%08x", math.Float32bits(min1), math.Float32bits(scale1))
		}
	})

	// P2-2, P2-3, P2-4: WriteFile no-clobber (os.ErrExist), ErrDurabilityUnknown, and SweepOrphanTemps.
	t.Run("p2-2-p2-3-p2-4-immutable-publish-durability-and-sweep", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "immutable.vdelta")

		b1, _ := NewBuilder(1, 1, BuilderConfig{})
		sum1, err := b1.WriteFile(path)
		if err != nil {
			t.Fatalf("first WriteFile: %v", err)
		}
		origBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile orig: %v", err)
		}

		// Second WriteFile to the same path MUST fail with os.ErrExist without clobbering.
		b2, _ := NewBuilder(1, 2, BuilderConfig{})
		_ = b2.AddDoc(DeltaDocInput{ExternalID: 777, Payload: []byte("clobber-attempt")})
		if _, err := b2.WriteFile(path); !errors.Is(err, os.ErrExist) {
			t.Fatalf("second WriteFile err = %v, want os.ErrExist", err)
		}
		afterBytes, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(origBytes, afterBytes) {
			t.Fatal("immutable target file was modified on failed duplicate WriteFile")
		}
		_ = sum1

		// Simulated syncDir failure wraps ErrDurabilityUnknown and returns valid summary.
		origSync := syncDirFunc
		syncDirFunc = func(string) error { return errors.New("injected fsync failure") }
		defer func() { syncDirFunc = origSync }()

		path2 := filepath.Join(dir, "durability.vdelta")
		sum2, err := b2.WriteFile(path2)
		if !errors.Is(err, ErrDurabilityUnknown) {
			t.Fatalf("WriteFile with failed syncDir err = %v, want ErrDurabilityUnknown", err)
		}
		if sum2.DocCount != 1 || sum2.SizeBytes <= 0 || sum2.SHA256 == "" {
			t.Fatalf("expected valid summary alongside ErrDurabilityUnknown, got %+v", sum2)
		}
		if _, statErr := os.Stat(path2); statErr != nil {
			t.Fatalf("expected published file to exist after ErrDurabilityUnknown: %v", statErr)
		}
		syncDirFunc = origSync

		// SweepOrphanTemps removes regular TempPrefix files, keeps real files & subdirectories.
		orphan1 := filepath.Join(dir, TempPrefix+"deadbeef1")
		orphan2 := filepath.Join(dir, TempPrefix+"deadbeef2")
		subDir := filepath.Join(dir, TempPrefix+"subdir")
		if err := os.WriteFile(orphan1, []byte("partial"), 0o600); err != nil {
			t.Fatalf("write orphan1: %v", err)
		}
		if err := os.WriteFile(orphan2, []byte("partial"), 0o600); err != nil {
			t.Fatalf("write orphan2: %v", err)
		}
		if err := os.Mkdir(subDir, 0o700); err != nil {
			t.Fatalf("mkdir subdir: %v", err)
		}
		removed, err := SweepOrphanTemps(dir)
		if err != nil || removed != 2 {
			t.Fatalf("SweepOrphanTemps = (%d, %v), want (2, nil)", removed, err)
		}
		if _, err := os.Stat(orphan1); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("orphan1 was not removed")
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatal("real segment was erroneously removed by sweep")
		}
		if _, err := os.Stat(subDir); err != nil {
			t.Fatal("temp-prefixed directory was erroneously removed by sweep")
		}
		if _, err := SweepOrphanTemps(""); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("SweepOrphanTemps empty dir = %v, want ErrInvalidConfig", err)
		}
	})

	// P2-5: Builder enforces Section 5 DF bound.
	t.Run("p2-5-builder-section5-bound", func(t *testing.T) {
		bEmpty, _ := NewBuilder(1, 1, BuilderConfig{})
		_ = bEmpty.RecordShadowedTermDF("alpha", 1)
		if _, _, err := bEmpty.BuildBytes(); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Section 5 on empty delta err = %v, want ErrInvalidInput", err)
		}
		_ = bEmpty.ShadowBaseOrdinal(1)
		_ = bEmpty.RecordShadowedTermDF("alpha", 5) // total 6 > maxPossible 1
		if _, _, err := bEmpty.BuildBytes(); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Section 5 exceeding maxPossible err = %v, want ErrInvalidInput", err)
		}
	})

	// P2-7 & P2-8: Random process hash seed and cross-segment QuantKind / VectorDim / SourceTag consistency.
	t.Run("p2-7-p2-8-seed-and-stack-consistency", func(t *testing.T) {
		if processHashSeed == 0 {
			t.Fatal("expected non-zero processHashSeed")
		}

		bA, _ := NewBuilder(5, 1, BuilderConfig{SourceTag: "src-a", MinOrdinal: 100, VectorDim: 4, QuantKind: QuantFloat32})
		_ = bA.AddDoc(DeltaDocInput{ExternalID: 1, Vector: []float32{1, 2, 3, 4}})
		rawA, _, _ := bA.BuildBytes()

		// Mismatched SourceTag rejected by default, allowed with WithAllowMixedSourceTags(true).
		bTagB, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-b", MinOrdinal: 200, VectorDim: 4, QuantKind: QuantFloat32})
		_ = bTagB.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4}})
		rawTagB, _, _ := bTagB.BuildBytes()

		if _, err := OpenStackBytes([][]byte{rawA, rawTagB}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrSourceTagMismatch) {
			t.Fatalf("mixed SourceTag default err = %v, want ErrInvalidStack+ErrSourceTagMismatch", err)
		}
		stMixed, err := OpenStackBytes([][]byte{rawA, rawTagB}, WithAllowMixedSourceTags(true))
		if err != nil {
			t.Fatalf("WithAllowMixedSourceTags(true) failed: %v", err)
		}
		_ = stMixed.Close()

		// Mismatched VectorDim rejected.
		bDim8, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-a", MinOrdinal: 200, VectorDim: 8, QuantKind: QuantFloat32})
		_ = bDim8.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4, 5, 6, 7, 8}})
		rawDim8, _, _ := bDim8.BuildBytes()
		if _, err := OpenStackBytes([][]byte{rawA, rawDim8}); !errors.Is(err, ErrInvalidStack) || !errors.Is(err, ErrVectorDimMismatch) {
			t.Fatalf("mismatched VectorDim err = %v, want ErrInvalidStack+ErrVectorDimMismatch", err)
		}

		// Mismatched QuantKind rejected.
		bSQ8, _ := NewBuilder(5, 2, BuilderConfig{SourceTag: "src-a", MinOrdinal: 200, VectorDim: 4, QuantKind: QuantSQ8})
		_ = bSQ8.AddDoc(DeltaDocInput{ExternalID: 2, Vector: []float32{1, 2, 3, 4}})
		rawSQ8, _, _ := bSQ8.BuildBytes()
		if _, err := OpenStackBytes([][]byte{rawA, rawSQ8}); !errors.Is(err, ErrInvalidStack) {
			t.Fatalf("mismatched QuantKind err = %v, want ErrInvalidStack", err)
		}
	})
}
