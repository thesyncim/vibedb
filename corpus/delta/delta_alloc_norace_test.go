//go:build !race

package delta

import (
	"fmt"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func TestHotPathsZeroAlloc(t *testing.T) {
	dir := t.TempDir()
	p0 := filepath.Join(dir, "d0.vdelta")
	p1 := filepath.Join(dir, "d1.vdelta")
	pSQ8 := filepath.Join(dir, "sq8.vdelta")
	pSparse := filepath.Join(dir, "sparse.vdelta")

	// Delta 0 (Float32 vectors, base shadows in [0..1536), delta ordinals starting at 10000).
	b0, err := NewBuilder(7, 1, BuilderConfig{
		SourceTag:  "stream-a",
		MinOrdinal: 10000,
		VectorDim:  8,
		QuantKind:  QuantFloat32,
	})
	if err != nil {
		t.Fatalf("NewBuilder b0: %v", err)
	}
	for i := uint32(0); i < 512; i++ {
		if err := b0.ShadowBaseOrdinal(i * 3); err != nil {
			t.Fatalf("ShadowBaseOrdinal: %v", err)
		}
	}
	for i := uint64(0); i < 64; i++ {
		if err := b0.TombstoneExternalID(900000 + i*7); err != nil {
			t.Fatalf("TombstoneExternalID: %v", err)
		}
	}
	_ = b0.RecordShadowedTermDF("alpha", 12)
	_ = b0.RecordShadowedTermDF("beta", 5)

	vec := make([]float32, 8)
	for i := uint32(0); i < 256; i++ {
		for j := range vec {
			vec[j] = float32(i)*0.1 + float32(j)
		}
		terms := []TermFreq{{Term: "alpha", TF: 1 + (i % 5)}}
		if i%2 == 0 {
			terms = append(terms, TermFreq{Term: "beta", TF: 2})
		}
		if err := b0.AddDoc(DeltaDocInput{
			ExternalID: uint64(1000 + i),
			TokenCount: 20 + i%10,
			Payload:    []byte(fmt.Sprintf("doc-payload-%04d", i)),
			Terms:      terms,
			Vector:     vec,
		}); err != nil {
			t.Fatalf("AddDoc b0[%d]: %v", i, err)
		}
	}
	if _, err := b0.WriteFile(p0); err != nil {
		t.Fatalf("WriteFile p0: %v", err)
	}

	// Delta 1 overwrites 32 docs from Delta 0, tombstones 16 docs from Delta 0,
	// adds 64 fresh docs, and shadows disjoint base ordinals [2000..2640) + term DFs.
	b1, err := NewBuilder(7, 2, BuilderConfig{
		SourceTag:  "stream-a",
		MinOrdinal: 20000,
		VectorDim:  8,
		QuantKind:  QuantFloat32,
	})
	if err != nil {
		t.Fatalf("NewBuilder b1: %v", err)
	}
	for i := uint32(0); i < 128; i++ {
		_ = b1.ShadowBaseOrdinal(2000 + i*5)
	}
	for i := uint64(0); i < 16; i++ {
		_ = b1.TombstoneExternalID(1000 + i) // tombstones D0 docs 0..15
	}
	_ = b1.RecordShadowedTermDF("alpha", 3)
	for i := uint32(0); i < 96; i++ {
		extID := uint64(1016 + i) // 1016..1047 overwrite D0 docs 16..47; rest new
		if i >= 32 {
			extID = uint64(5000 + i)
		}
		if err := b1.AddDoc(DeltaDocInput{
			ExternalID: extID,
			TokenCount: 30,
			Payload:    []byte(fmt.Sprintf("updated-payload-%04d", i)),
			Terms:      []TermFreq{{Term: "alpha", TF: 3}, {Term: "gamma", TF: 1}},
			Vector:     vec,
		}); err != nil {
			t.Fatalf("AddDoc b1[%d]: %v", i, err)
		}
	}
	if _, err := b1.WriteFile(p1); err != nil {
		t.Fatalf("WriteFile p1: %v", err)
	}

	// SQ8 segment.
	bSQ8, err := NewBuilder(7, 1, BuilderConfig{VectorDim: 8, QuantKind: QuantSQ8})
	if err != nil {
		t.Fatalf("NewBuilder sq8: %v", err)
	}
	for i := uint32(0); i < 32; i++ {
		for j := range vec {
			vec[j] = float32(i) - float32(j)*0.5
		}
		_ = bSQ8.AddDoc(DeltaDocInput{ExternalID: uint64(i + 1), Vector: vec})
	}
	if _, err := bSQ8.WriteFile(pSQ8); err != nil {
		t.Fatalf("WriteFile sq8: %v", err)
	}

	// Sparse shadow segment (> 67M span).
	bSparse, err := NewBuilder(7, 1, BuilderConfig{})
	if err != nil {
		t.Fatalf("NewBuilder sparse: %v", err)
	}
	for _, ord := range []uint32{1, 1000, 100_000_000, 4_000_000_000} {
		_ = bSparse.ShadowBaseOrdinal(ord)
	}
	if _, err := bSparse.WriteFile(pSparse); err != nil {
		t.Fatalf("WriteFile sparse: %v", err)
	}

	seg, err := Open(p0)
	if err != nil {
		t.Fatalf("Open p0: %v", err)
	}
	defer func() { _ = seg.Close() }()

	sq8Seg, err := Open(pSQ8)
	if err != nil {
		t.Fatalf("Open sq8: %v", err)
	}
	defer func() { _ = sq8Seg.Close() }()

	sparseSeg, err := Open(pSparse)
	if err != nil {
		t.Fatalf("Open sparse: %v", err)
	}
	defer func() { _ = sparseSeg.Close() }()

	stack, err := OpenStack([]string{p0, p1})
	if err != nil {
		t.Fatalf("OpenStack: %v", err)
	}
	defer func() { _ = stack.Close() }()

	sparseStack, err := OpenStack([]string{pSparse})
	if err != nil {
		t.Fatalf("OpenStack sparse: %v", err)
	}
	defer func() { _ = sparseStack.Close() }()

	payloadBuf := make([]byte, 0, 64)
	vecBuf := make([]float32, 8)
	var sinkU64 uint64
	var sinkF32 float32
	var sinkBool bool

	// Single Segment hot paths.
	assertZeroAllocsExact(t, "Segment.IsShadowed_DenseHit", 1000, func() {
		sinkBool = seg.IsShadowed(300)
	})
	assertZeroAllocsExact(t, "Segment.IsShadowed_DenseMiss", 1000, func() {
		sinkBool = seg.IsShadowed(301)
	})
	assertZeroAllocsExact(t, "Segment.IsShadowed_SparseHit", 1000, func() {
		sinkBool = sparseSeg.IsShadowed(100_000_000)
	})
	assertZeroAllocsExact(t, "Segment.IsExternalIDShadowed", 1000, func() {
		sinkBool = seg.IsExternalIDShadowed(900000 + 21)
	})
	assertZeroAllocsExact(t, "Segment.LookupExternalID", 1000, func() {
		lo, ok := seg.LookupExternalID(1123)
		if !ok {
			panic("LookupExternalID miss")
		}
		sinkU64 += uint64(lo)
	})
	assertZeroAllocsExact(t, "Segment.Doc", 1000, func() {
		d, ok := seg.Doc(100)
		if !ok {
			panic("Doc miss")
		}
		sinkU64 += d.ExternalID
	})
	assertZeroAllocsExact(t, "Segment.DocPayloadInto", 1000, func() {
		out, ok := seg.DocPayloadInto(100, payloadBuf)
		if !ok || len(out) == 0 {
			panic("DocPayloadInto miss")
		}
		sinkU64 += uint64(out[0])
	})
	assertZeroAllocsExact(t, "Segment.DocPayloadSlice", 1000, func() {
		out, ok := seg.DocPayloadSlice(100)
		if !ok || len(out) == 0 {
			panic("DocPayloadSlice miss")
		}
		sinkU64 += uint64(out[0])
	})
	assertZeroAllocsExact(t, "Segment.TermDF", 1000, func() {
		sinkU64 += uint64(seg.TermDF("alpha"))
	})
	assertZeroAllocsExact(t, "Segment.ForEachPosting", 200, func() {
		var sum uint64
		seg.ForEachPosting("alpha", func(localOrd, tf uint32) bool {
			sum += uint64(localOrd) + uint64(tf)
			return true
		})
		sinkU64 += sum
	})
	assertZeroAllocsExact(t, "Segment.VectorRawBytes", 1000, func() {
		b, ok := seg.VectorRawBytes(10)
		if !ok {
			panic("VectorRawBytes miss")
		}
		sinkU64 += uint64(b[0])
	})
	assertZeroAllocsExact(t, "Segment.VectorFloat32Into_F32", 1000, func() {
		v, ok := seg.VectorFloat32Into(10, vecBuf)
		if !ok {
			panic("VectorFloat32Into F32 miss")
		}
		sinkF32 += v[0]
	})
	assertZeroAllocsExact(t, "Segment.VectorSQ8", 1000, func() {
		codes, minVal, scale, ok := sq8Seg.VectorSQ8(10)
		if !ok {
			panic("VectorSQ8 miss")
		}
		sinkF32 += minVal + scale + float32(codes[0])
	})
	assertZeroAllocsExact(t, "Segment.VectorFloat32Into_SQ8", 1000, func() {
		v, ok := sq8Seg.VectorFloat32Into(10, vecBuf)
		if !ok {
			panic("VectorFloat32Into SQ8 miss")
		}
		sinkF32 += v[0]
	})
	assertZeroAllocsExact(t, "Segment.ShadowedTermDF", 1000, func() {
		sinkU64 += uint64(seg.ShadowedTermDF("alpha"))
	})

	// DeltaStack hot paths (all mandatory verification targets!).
	assertZeroAllocsExact(t, "DeltaStack.IsBaseShadowed_Hit", 1000, func() {
		if !stack.IsBaseShadowed(2005) {
			panic("IsBaseShadowed miss")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.IsBaseShadowed_Miss", 1000, func() {
		if stack.IsBaseShadowed(2006) {
			panic("IsBaseShadowed unexpected hit")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.IsBaseShadowed_Sparse", 1000, func() {
		if !sparseStack.IsBaseShadowed(4_000_000_000) {
			panic("sparse IsBaseShadowed miss")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.IsDeltaDocShadowed", 1000, func() {
		if !stack.IsDeltaDocShadowed(0, 20) {
			panic("IsDeltaDocShadowed expected true")
		}
		if stack.IsDeltaDocShadowed(1, 0) {
			panic("IsDeltaDocShadowed expected false")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.LookupExternalID_Hit", 1000, func() {
		di, lo, ok := stack.LookupExternalID(1020)
		if !ok || di != 1 || lo != 4 {
			panic("LookupExternalID mismatch")
		}
		sinkU64 += uint64(di) + uint64(lo)
	})
	assertZeroAllocsExact(t, "DeltaStack.LookupExternalID_Tombstoned", 1000, func() {
		if _, _, ok := stack.LookupExternalID(1005); ok {
			panic("LookupExternalID should be tombstoned")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.IsExternalIDTombstoned", 1000, func() {
		if !stack.IsExternalIDTombstoned(1005) {
			panic("IsExternalIDTombstoned expected true")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.IsBaseExternalIDShadowed", 1000, func() {
		if !stack.IsBaseExternalIDShadowed(1020) {
			panic("IsBaseExternalIDShadowed expected true")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.ForEachLivePosting", 200, func() {
		var count uint32
		stack.ForEachLivePosting("alpha", func(deltaIdx int, localOrd, tf uint32) bool {
			sinkU64 += uint64(deltaIdx) + uint64(localOrd) + uint64(tf)
			count++
			return true
		})
		// D0 had 256 docs; 16 tombstoned + 32 overwritten = 48 shadowed -> 208 live in D0 + 96 live in D1 = 304.
		if count != 304 {
			panic("ForEachLivePosting count mismatch")
		}
	})
	assertZeroAllocsExact(t, "DeltaStack.TermDFDelta", 1000, func() {
		added, shadowed := stack.TermDFDelta("alpha")
		if added != 304 || shadowed != 15 {
			panic("TermDFDelta mismatch")
		}
		sinkU64 += uint64(added) + uint64(shadowed)
	})
	assertZeroAllocsExact(t, "DeltaStack.DocPayloadInto", 1000, func() {
		out, ok := stack.DocPayloadInto(1, 10, payloadBuf)
		if !ok || len(out) == 0 {
			panic("DeltaStack.DocPayloadInto miss")
		}
		sinkU64 += uint64(out[0])
	})
	assertZeroAllocsExact(t, "DeltaStack.DocPayloadSlice", 1000, func() {
		out, ok := stack.DocPayloadSlice(1, 10)
		if !ok || len(out) == 0 {
			panic("DeltaStack.DocPayloadSlice miss")
		}
		sinkU64 += uint64(out[0])
	})
	assertZeroAllocsExact(t, "DeltaStack.SegmentView", 1000, func() {
		sv, ok := stack.Segment(0)
		if !ok || sv.DocCount() != 256 {
			panic("SegmentView mismatch")
		}
		sinkU64 += uint64(sv.DocCount())
	})
	assertZeroAllocsExact(t, "DeltaStack.ForEachTombstonedExternalID", 500, func() {
		var count uint64
		stack.ForEachTombstonedExternalID(func(extHash uint64) bool {
			sinkU64 += extHash
			count++
			return true
		})
		if count != 80 { // 64 from D0 + 16 from D1
			panic("ForEachTombstonedExternalID count mismatch")
		}
	})

	// Measure DeltaStack.WithFaultGuard itself on a 2-segment stack (must be 0 allocs/op!).
	assertZeroAllocsExact(t, "DeltaStack.WithFaultGuard_2Seg", 1000, func() {
		if err := stack.WithFaultGuard(func() error {
			added, shadowed := stack.TermDFDelta("alpha")
			sinkU64 += uint64(added) + uint64(shadowed)
			return nil
		}); err != nil {
			panic(err)
		}
	})

	// Verify non-fault reads executed inside DeltaStack.WithFaultGuard remain strictly 0 allocs/op.
	if err := stack.WithFaultGuard(func() error {
		assertZeroAllocsExact(t, "Guarded.DeltaStack.IsBaseShadowed", 1000, func() {
			if !stack.IsBaseShadowed(2005) {
				panic("guarded IsBaseShadowed miss")
			}
		})
		assertZeroAllocsExact(t, "Guarded.DeltaStack.LookupExternalID", 1000, func() {
			di, lo, ok := stack.LookupExternalID(1020)
			if !ok || di != 1 || lo != 4 {
				panic("guarded LookupExternalID mismatch")
			}
			sinkU64 += uint64(di) + uint64(lo)
		})
		assertZeroAllocsExact(t, "Guarded.DeltaStack.ForEachLivePosting", 200, func() {
			var count uint32
			stack.ForEachLivePosting("alpha", func(deltaIdx int, localOrd, tf uint32) bool {
				sinkU64 += uint64(deltaIdx) + uint64(localOrd) + uint64(tf)
				count++
				return true
			})
			if count != 304 {
				panic("guarded ForEachLivePosting count mismatch")
			}
		})
		assertZeroAllocsExact(t, "Guarded.DeltaStack.TermDFDelta", 1000, func() {
			added, shadowed := stack.TermDFDelta("alpha")
			if added != 304 || shadowed != 15 {
				panic("guarded TermDFDelta mismatch")
			}
			sinkU64 += uint64(added) + uint64(shadowed)
		})
		assertZeroAllocsExact(t, "Guarded.DeltaStack.DocPayloadInto", 1000, func() {
			out, ok := stack.DocPayloadInto(1, 10, payloadBuf)
			if !ok || len(out) == 0 {
				panic("guarded DocPayloadInto miss")
			}
			sinkU64 += uint64(out[0])
		})
		return nil
	}); err != nil {
		t.Fatalf("DeltaStack.WithFaultGuard failed: %v", err)
	}

	_ = sinkU64
	_ = sinkF32
	_ = sinkBool
}
