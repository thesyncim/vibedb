package delta

import (
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
)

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
