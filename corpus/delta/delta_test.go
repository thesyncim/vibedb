package delta

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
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
