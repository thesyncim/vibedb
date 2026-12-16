package delta

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

// A segment rewriter must be able to carry SQ8 codes and their affine
// parameters across a rewrite byte for byte.
func TestAddDocStoresSuppliedSQ8CodesVerbatim(t *testing.T) {
	t.Parallel()

	const dim = 4
	cfg := BuilderConfig{VectorDim: dim, QuantKind: QuantSQ8}
	src, err := NewBuilder(3, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// A large offset with a tiny span is where re-quantizing a dequantized
	// vector loses the original scale.
	vectors := [][]float32{
		{1000.001, 1000.002, 1000.0035, 1000.004},
		{-3, 0.5, 2.25, 7},
		{4, 4, 4, 4},
	}
	for i, v := range vectors {
		if err := src.AddDoc(DeltaDocInput{ExternalID: uint64(10 + i), Vector: v}); err != nil {
			t.Fatal(err)
		}
	}
	raw, _, err := src.BuildBytes()
	if err != nil {
		t.Fatal(err)
	}
	seg, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = seg.Close() }()

	dst, err := NewBuilder(3, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := range vectors {
		codes, minVal, scale, ok := seg.VectorSQ8(uint32(i))
		if !ok {
			t.Fatalf("VectorSQ8(%d) failed", i)
		}
		if err := dst.AddDoc(DeltaDocInput{
			ExternalID: uint64(10 + i),
			SQ8:        &SQ8Vector{Codes: codes, MinVal: minVal, Scale: scale},
		}); err != nil {
			t.Fatalf("AddDoc(SQ8 %d): %v", i, err)
		}
	}
	rewritten, _, err := dst.BuildBytes()
	if err != nil {
		t.Fatal(err)
	}
	seg2, err := OpenBytes(rewritten)
	if err != nil {
		t.Fatalf("rewritten segment failed validation: %v", err)
	}
	defer func() { _ = seg2.Close() }()
	for i := range vectors {
		c1, m1, s1, _ := seg.VectorSQ8(uint32(i))
		c2, m2, s2, ok := seg2.VectorSQ8(uint32(i))
		if !ok || !bytes.Equal(c1, c2) ||
			math.Float32bits(m1) != math.Float32bits(m2) || math.Float32bits(s1) != math.Float32bits(s2) {
			t.Fatalf("vector %d changed across the rewrite: codes %v/%v min %v/%v scale %v/%v", i, c1, c2, m1, m2, s1, s2)
		}
	}

	// The supplied codes are copied, so later caller mutation cannot leak in.
	codes := []byte{1, 2, 3, 4}
	b, _ := NewBuilder(1, 1, cfg)
	if err := b.AddDoc(DeltaDocInput{ExternalID: 1, SQ8: &SQ8Vector{Codes: codes, MinVal: 0.5, Scale: 0.25}}); err != nil {
		t.Fatal(err)
	}
	codes[0] = 99
	img, _, _ := b.BuildBytes()
	s3, err := OpenBytes(img)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()
	if got, _, _, _ := s3.VectorSQ8(0); got[0] != 1 {
		t.Fatalf("builder aliased caller codes: %v", got)
	}

	bad := []struct {
		name string
		cfg  BuilderConfig
		in   DeltaDocInput
		want error
	}{
		{"both encodings", cfg, DeltaDocInput{Vector: []float32{1, 2, 3, 4}, SQ8: &SQ8Vector{Codes: make([]byte, dim)}}, ErrInvalidInput},
		{"wrong quant kind", BuilderConfig{VectorDim: dim, QuantKind: QuantFloat32}, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim)}}, ErrVectorDimMismatch},
		{"no vectors configured", BuilderConfig{}, DeltaDocInput{SQ8: &SQ8Vector{}}, ErrVectorDimMismatch},
		{"wrong dimension", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim-1)}}, ErrVectorDimMismatch},
		{"negative scale", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim), Scale: -1}}, ErrNonFiniteFloat},
		{"NaN min", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim), MinVal: float32(math.NaN())}}, ErrNonFiniteFloat},
		{"negative zero min", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim), MinVal: float32(math.Copysign(0, -1))}}, ErrNonFiniteFloat},
		{"upper bound overflow", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: make([]byte, dim), MinVal: math.MaxFloat32, Scale: math.MaxFloat32}}, ErrNonFiniteFloat},
		{"codes with zero scale", cfg, DeltaDocInput{SQ8: &SQ8Vector{Codes: []byte{0, 1, 0, 0}}}, ErrInvalidInput},
	}
	for _, tc := range bad {
		bb, err := NewBuilder(1, 1, tc.cfg)
		if err != nil {
			t.Fatalf("%s: NewBuilder: %v", tc.name, err)
		}
		if err := bb.AddDoc(tc.in); !errors.Is(err, tc.want) {
			t.Errorf("%s: AddDoc = %v, want %v", tc.name, err, tc.want)
		}
		if _, sum, err := bb.BuildBytes(); err != nil || sum.DocCount != 0 {
			t.Errorf("%s: rejected document modified the builder (docs=%d, err=%v)", tc.name, sum.DocCount, err)
		}
	}
}

// With ExplicitOrdinals a document can own global ordinal 0.
func TestExplicitOrdinalsKeepOrdinalZero(t *testing.T) {
	t.Parallel()

	b, err := NewBuilder(1, 0, BuilderConfig{ExplicitOrdinals: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []DeltaDocInput{
		{ExternalID: 30, GlobalOrdinal: 2},
		{ExternalID: 10, GlobalOrdinal: 0},
		{ExternalID: 20, GlobalOrdinal: 1},
	} {
		if err := b.AddDoc(d); err != nil {
			t.Fatalf("AddDoc(%+v): %v", d, err)
		}
	}
	if err := b.AddDoc(DeltaDocInput{ExternalID: 40, GlobalOrdinal: 0}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate explicit ordinal 0 = %v, want ErrInvalidInput", err)
	}
	raw, sum, err := b.BuildBytes()
	if err != nil {
		t.Fatal(err)
	}
	if sum.MinOrdinal != 0 || sum.DocCount != 3 {
		t.Fatalf("summary = %+v", sum)
	}
	seg, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = seg.Close() }()
	for local, want := range []uint32{2, 0, 1} {
		if d, _ := seg.Doc(uint32(local)); d.GlobalOrdinal != want {
			t.Fatalf("doc %d global ordinal = %d, want %d", local, d.GlobalOrdinal, want)
		}
	}

	// MinOrdinal is still enforced for explicit ordinals.
	b2, _ := NewBuilder(1, 1, BuilderConfig{ExplicitOrdinals: true, MinOrdinal: 5})
	if err := b2.AddDoc(DeltaDocInput{ExternalID: 1, GlobalOrdinal: 0}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("explicit ordinal below MinOrdinal = %v, want ErrInvalidInput", err)
	}
	// Without the flag ordinal 0 still means auto-assignment.
	b3, _ := NewBuilder(1, 1, BuilderConfig{MinOrdinal: 7})
	if err := b3.AddDoc(DeltaDocInput{ExternalID: 1}); err != nil {
		t.Fatal(err)
	}
	if _, sum, _ := b3.BuildBytes(); sum.MinOrdinal != 7 {
		t.Fatalf("auto-assigned MinOrdinal = %d, want 7", sum.MinOrdinal)
	}
}
