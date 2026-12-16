package delta

import (
	"bytes"
	"testing"
)

func buildFuzzDeltaSeed(quant QuantKind, dim uint16, sparseShadow bool) []byte {
	b, err := NewBuilder(1, 1, BuilderConfig{
		SourceTag:  "fuzz-seed",
		MinOrdinal: 10,
		VectorDim:  dim,
		QuantKind:  quant,
	})
	if err != nil {
		panic(err)
	}
	if sparseShadow {
		_ = b.ShadowBaseOrdinal(0)
		_ = b.ShadowBaseOrdinal(100_000_000)
	} else {
		_ = b.ShadowBaseOrdinal(1)
		_ = b.ShadowBaseOrdinal(64)
		_ = b.ShadowBaseOrdinal(129)
	}
	_ = b.TombstoneExternalID(0x1111)
	_ = b.TombstoneExternalID(0x2222)
	_ = b.RecordShadowedTermDF("alpha", 2)
	_ = b.RecordShadowedTermDF("beta", 1)

	var v0, v1 []float32
	if quant != QuantNone && dim > 0 {
		v0 = make([]float32, dim)
		v1 = make([]float32, dim)
		for i := range v0 {
			v0[i] = float32(i) - 1.5
			v1[i] = float32(i)*0.25 + 2.0
		}
	}
	_ = b.AddDoc(DeltaDocInput{
		ExternalID: 100,
		TokenCount: 5,
		Payload:    []byte("p0"),
		Terms:      []TermFreq{{Term: "alpha", TF: 2}, {Term: "beta", TF: 1}},
		Vector:     v0,
	})
	_ = b.AddDoc(DeltaDocInput{
		ExternalID: 200,
		TokenCount: 9,
		Payload:    []byte("payload-1"),
		Terms:      []TermFreq{{Term: "alpha", TF: 1}, {Term: "gamma", TF: 3}},
		Vector:     v1,
	})
	raw, _, err := b.BuildBytes()
	if err != nil {
		panic(err)
	}
	return raw
}

func exerciseOpenedSegment(t *testing.T, seg *Segment, raw []byte) {
	t.Helper()
	if err := seg.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity failed after OpenBytes succeeded: %v", err)
	}
	_ = seg.IsShadowed(0)
	_ = seg.IsShadowed(64)
	_ = seg.IsExternalIDShadowed(0x1111)
	seg.ForEachShadowedBaseOrdinal(func(ord uint32) bool {
		if !seg.IsShadowed(ord) {
			t.Fatalf("ForEachShadowedBaseOrdinal yielded %d but IsShadowed returned false", ord)
		}
		return true
	})
	seg.ForEachTombstonedExternalID(func(ext uint64) bool {
		if !seg.IsExternalIDShadowed(ext) {
			t.Fatalf("ForEachTombstonedExternalID yielded %d but IsExternalIDShadowed returned false", ext)
		}
		return true
	})

	dst := make([]byte, 0, 64)
	var vecDst []float32
	vInfo := seg.VectorBlockInfo()
	if vInfo.VectorDim > 0 {
		vecDst = make([]float32, vInfo.VectorDim)
	}
	docCount := seg.DocCount()
	limit := docCount
	if limit > 64 {
		limit = 64
	}
	for i := uint32(0); i < limit; i++ {
		d, ok := seg.Doc(i)
		if !ok {
			t.Fatalf("Doc(%d) failed on valid segment", i)
		}
		lo, found := seg.LookupExternalID(d.ExternalID)
		if !found || lo != i {
			t.Fatalf("LookupExternalID(%d) = (%d,%v), want (%d,true)", d.ExternalID, lo, found, i)
		}
		p, ok := seg.DocPayloadInto(i, dst)
		if !ok || uint32(len(p)) != d.PayloadLen {
			t.Fatalf("DocPayloadInto(%d) len=%d ok=%v want len=%d", i, len(p), ok, d.PayloadLen)
		}
		sl, ok := seg.DocPayloadSlice(i)
		if !ok || !bytes.Equal(p, sl) || cap(sl) != len(sl) {
			t.Fatalf("DocPayloadSlice(%d) mismatch", i)
		}
		if d.VectorIndex >= 0 {
			vi := uint32(d.VectorIndex)
			owner, ok := seg.VectorOwnerLocalOrd(vi)
			if !ok || owner != i {
				t.Fatalf("VectorOwnerLocalOrd(%d) = (%d,%v), want (%d,true)", vi, owner, ok, i)
			}
			rb, ok := seg.VectorRawBytes(vi)
			if !ok || cap(rb) != len(rb) {
				t.Fatalf("VectorRawBytes(%d) invalid", vi)
			}
			if vInfo.QuantKind == QuantSQ8 {
				codes, _, _, ok := seg.VectorSQ8(vi)
				if !ok || cap(codes) != len(codes) {
					t.Fatalf("VectorSQ8(%d) invalid", vi)
				}
			}
			if _, ok := seg.VectorFloat32Into(vi, vecDst); !ok {
				t.Fatalf("VectorFloat32Into(%d) failed", vi)
			}
		}
	}

	termLimit := 0
	seg.ForEachTerm(func(term []byte, df uint32) bool {
		termLimit++
		if termLimit > 64 {
			return false
		}
		ts := string(term)
		if gotDF := seg.TermDF(ts); gotDF != df {
			t.Fatalf("TermDF(%q) = %d, want %d", ts, gotDF, df)
		}
		var cnt uint32
		seg.ForEachPosting(ts, func(localOrd, tf uint32) bool {
			if localOrd >= docCount || tf == 0 {
				t.Fatalf("invalid posting (%d, %d)", localOrd, tf)
			}
			cnt++
			return true
		})
		if cnt != df {
			t.Fatalf("ForEachPosting(%q) count=%d, want df=%d", ts, cnt, df)
		}
		return true
	})

	sdfLimit := 0
	seg.ForEachShadowedTermDF(func(term []byte, df uint32) bool {
		sdfLimit++
		if sdfLimit > 64 {
			return false
		}
		if got := seg.ShadowedTermDF(string(term)); got != df {
			t.Fatalf("ShadowedTermDF(%q) = %d, want %d", term, got, df)
		}
		return true
	})

	// Also verify DeltaStack opens any valid single segment cleanly.
	st, err := OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatalf("OpenStackBytes failed on valid segment: %v", err)
	}
	if st.LiveDeltaDocCount() != uint64(docCount) {
		t.Fatalf("stack LiveDeltaDocCount=%d != %d", st.LiveDeltaDocCount(), docCount)
	}
	if st.ShadowedBaseCount() != uint64(seg.ShadowedBaseCount()) {
		t.Fatalf("stack ShadowedBaseCount=%d != %d", st.ShadowedBaseCount(), seg.ShadowedBaseCount())
	}
	_ = st.Close()
}

func FuzzOpenDelta(f *testing.F) {
	bEmpty, _ := NewBuilder(1, 1, BuilderConfig{})
	emptySeed, _, _ := bEmpty.BuildBytes()

	f32Seed := buildFuzzDeltaSeed(QuantFloat32, 4, false)
	sq8Seed := buildFuzzDeltaSeed(QuantSQ8, 4, false)
	sparseSeed := buildFuzzDeltaSeed(QuantNone, 0, true)

	f.Add(emptySeed)
	f.Add(f32Seed)
	f.Add(sq8Seed)
	f.Add(sparseSeed)
	f.Add([]byte{})
	f.Add([]byte("VDELTA01"))
	f.Add(f32Seed[:HeaderSize-1])
	f.Add(f32Seed[:len(f32Seed)-1])

	f.Fuzz(func(t *testing.T, data []byte) {
		// 1. Fuzz raw bytes (exercises magic, truncation, and checksum rejection).
		if seg, err := OpenBytes(data); err == nil {
			exerciseOpenedSegment(t, seg, data)
			_ = seg.Close()
		}

		// 2. Also fuzz a checksum-resigned copy so structural parsers, section
		// bounds, bitsets, float32 checks, and varint decoders receive deep coverage.
		if uint64(len(data)) >= HeaderSize {
			cp := make([]byte, len(data))
			copy(cp, data)
			resignImage(cp)
			if seg, err := OpenBytes(cp); err == nil {
				exerciseOpenedSegment(t, seg, cp)
				_ = seg.Close()
			}
		}
	})
}
