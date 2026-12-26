package compact

import (
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/corpus/delta"
)

// Vector is a document vector in its stored encoding. At most one field is
// set; the zero value means the document has no vector.
type Vector struct {
	// Float32 holds raw coordinates (delta.QuantFloat32).
	Float32 []float32
	// SQ8 holds quantized codes with their affine parameters (delta.QuantSQ8).
	SQ8 *delta.SQ8Vector
}

// IsZero reports whether v holds no vector.
func (v Vector) IsZero() bool { return len(v.Float32) == 0 && v.SQ8 == nil }

// Doc is one fully materialized document.
type Doc struct {
	ExternalID uint64
	// Ordinal is the document's global ordinal in the generation it was read
	// from (the base ordinal for a base document).
	Ordinal    uint32
	Flags      uint32
	TokenCount uint32
	Payload    []byte
	// Terms lists the document's terms in strictly ascending term order.
	Terms  []delta.TermFreq
	Vector Vector
}

// BaseReader is the read-only view of a pinned base generation. Base ordinals
// are dense in [0, DocCount()) and every base document has a distinct
// ExternalID.
type BaseReader interface {
	// Gen returns the base generation number.
	Gen() uint64
	// DocCount returns the number of base documents.
	DocCount() uint32
	// VectorDim and QuantKind describe the stored vector encoding.
	VectorDim() uint16
	QuantKind() delta.QuantKind
	// TotalTokens returns the sum of TokenCount over all base documents.
	TotalTokens() uint64
	// Doc materializes base document ord.
	Doc(ord uint32) (Doc, error)
	// DocMeta returns the ExternalID and TokenCount of base document ord
	// without materializing it.
	DocMeta(ord uint32) (extID uint64, tokenCount uint32, err error)
	// LookupExternalID resolves an ExternalID to its base ordinal.
	LookupExternalID(extID uint64) (ord uint32, ok bool)
	// ForEachTerm visits every base term with its document frequency in
	// ascending term order until fn returns false.
	ForEachTerm(fn func(term string, df uint64) bool)
}

// segmentReader is the read surface shared by *delta.Segment and
// delta.SegmentView.
type segmentReader interface {
	Header() delta.Header
	DocCount() uint32
	TombstoneCount() uint32
	Doc(localOrd uint32) (delta.DeltaDoc, bool)
	DocPayloadSlice(localOrd uint32) ([]byte, bool)
	LookupExternalID(extHash uint64) (uint32, bool)
	ForEachTerm(fn func(term []byte, df uint32) bool)
	ForEachPosting(term string, fn func(localOrd uint32, tf uint32) bool)
	ForEachTermPosting(fn func(term []byte, localOrd uint32, tf uint32) bool)
	VectorBlockInfo() delta.VectorBlockInfo
	VectorSQ8(vecIdx uint32) ([]uint8, float32, float32, bool)
	VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool)
	WithFaultGuard(fn func() error) error
}

// forwardTerms inverts a segment's postings into per-document term lists.
// Terms are visited in ascending order with zero binary searches, so every
// list is already sorted.
func forwardTerms(seg segmentReader) ([][]delta.TermFreq, error) {
	out := make([][]delta.TermFreq, seg.DocCount())
	err := seg.WithFaultGuard(func() error {
		var (
			curTermBytes []byte
			curTermStr   string
		)
		seg.ForEachTermPosting(func(term []byte, localOrd, tf uint32) bool {
			// Intern one string per unique term instead of one per posting.
			if len(curTermBytes) != len(term) || !bytesEqual(curTermBytes, term) {
				curTermBytes = term
				curTermStr = string(term)
			}
			out[localOrd] = append(out[localOrd], delta.TermFreq{Term: curTermStr, TF: tf})
			return true
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// segmentDoc materializes document localOrd of seg, copying every byte so the
// result stays valid after seg is closed.
func segmentDoc(seg segmentReader, localOrd uint32, fwd [][]delta.TermFreq) (Doc, error) {
	var doc Doc
	err := seg.WithFaultGuard(func() error {
		rec, ok := seg.Doc(localOrd)
		if !ok {
			return fmt.Errorf("%w: document %d out of range", ErrInvalidBase, localOrd)
		}
		doc = Doc{
			ExternalID: rec.ExternalID,
			Ordinal:    rec.GlobalOrdinal,
			Flags:      rec.Flags,
			TokenCount: rec.TokenCount,
		}
		if rec.PayloadLen > 0 {
			payload, ok := seg.DocPayloadSlice(localOrd)
			if !ok {
				return fmt.Errorf("%w: payload of document %d unreadable", ErrInvalidBase, localOrd)
			}
			doc.Payload = slices.Clone(payload)
		}
		if int(localOrd) < len(fwd) {
			doc.Terms = fwd[localOrd]
		}
		if rec.VectorIndex < 0 {
			return nil
		}
		vecIdx := uint32(rec.VectorIndex)
		switch info := seg.VectorBlockInfo(); info.QuantKind {
		case delta.QuantSQ8:
			codes, minVal, scale, ok := seg.VectorSQ8(vecIdx)
			if !ok {
				return fmt.Errorf("%w: vector %d of document %d unreadable", ErrInvalidBase, vecIdx, localOrd)
			}
			doc.Vector.SQ8 = &delta.SQ8Vector{Codes: slices.Clone(codes), MinVal: minVal, Scale: scale}
		case delta.QuantFloat32:
			vec, ok := seg.VectorFloat32Into(vecIdx, make([]float32, 0, info.VectorDim))
			if !ok {
				return fmt.Errorf("%w: vector %d of document %d unreadable", ErrInvalidBase, vecIdx, localOrd)
			}
			doc.Vector.Float32 = vec
		default:
			return fmt.Errorf("%w: document %d has a vector under quant kind %s", ErrInvalidBase, localOrd, info.QuantKind)
		}
		return nil
	})
	return doc, err
}

// SegmentBase adapts a tombstone-free VDELTA01 segment whose documents carry
// dense global ordinals 0..DocCount-1 (the form CompactToBase emits) to
// BaseReader. The segment's BaseGen is the base generation.
//
// SegmentBase borrows seg: the caller keeps it open while the SegmentBase is
// in use and closes it afterwards.
type SegmentBase struct {
	seg *delta.Segment

	fwdOnce sync.Once
	fwd     [][]delta.TermFreq
	fwdErr  error
}

// NewSegmentBase validates seg as a base segment and wraps it.
func NewSegmentBase(seg *delta.Segment) (*SegmentBase, error) {
	if seg == nil || seg.Closed() {
		return nil, fmt.Errorf("%w: nil or closed base segment", ErrInvalidBase)
	}
	if seg.TombstoneCount() != 0 {
		return nil, fmt.Errorf("%w: base segment carries %d tombstones", ErrInvalidBase, seg.TombstoneCount())
	}
	if seg.DeltaSeq() != 0 {
		return nil, fmt.Errorf("%w: base segment has delta sequence %d, want 0", ErrInvalidBase, seg.DeltaSeq())
	}
	err := seg.WithFaultGuard(func() error {
		for ord := uint32(0); ord < seg.DocCount(); ord++ {
			rec, ok := seg.Doc(ord)
			if !ok || rec.GlobalOrdinal != ord {
				return fmt.Errorf("%w: base document %d has global ordinal %d", ErrInvalidBase, ord, rec.GlobalOrdinal)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &SegmentBase{seg: seg}, nil
}

// Gen returns the base generation number.
func (b *SegmentBase) Gen() uint64 { return b.seg.BaseGen() }

// DocCount returns the number of base documents.
func (b *SegmentBase) DocCount() uint32 { return b.seg.DocCount() }

// VectorDim returns the stored vector dimension.
func (b *SegmentBase) VectorDim() uint16 { return b.seg.Header().VectorDim }

// QuantKind returns the stored vector encoding.
func (b *SegmentBase) QuantKind() delta.QuantKind { return b.seg.Header().QuantKind }

// TotalTokens returns the sum of TokenCount over all base documents.
func (b *SegmentBase) TotalTokens() uint64 { return b.seg.TotalTokens() }

func (b *SegmentBase) forward() ([][]delta.TermFreq, error) {
	b.fwdOnce.Do(func() { b.fwd, b.fwdErr = forwardTerms(b.seg) })
	return b.fwd, b.fwdErr
}

// Doc materializes base document ord.
func (b *SegmentBase) Doc(ord uint32) (Doc, error) {
	fwd, err := b.forward()
	if err != nil {
		return Doc{}, err
	}
	return segmentDoc(b.seg, ord, fwd)
}

// DocMeta returns the ExternalID and TokenCount of base document ord.
func (b *SegmentBase) DocMeta(ord uint32) (uint64, uint32, error) {
	var (
		rec delta.DeltaDoc
		ok  bool
	)
	if err := b.seg.WithFaultGuard(func() error {
		rec, ok = b.seg.Doc(ord)
		return nil
	}); err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, 0, fmt.Errorf("%w: base document %d out of range", ErrInvalidBase, ord)
	}
	return rec.ExternalID, rec.TokenCount, nil
}

// LookupExternalID resolves an ExternalID to its base ordinal.
func (b *SegmentBase) LookupExternalID(extID uint64) (uint32, bool) {
	return b.seg.LookupExternalID(extID)
}

// ForEachTerm visits every base term with its document frequency.
func (b *SegmentBase) ForEachTerm(fn func(term string, df uint64) bool) {
	b.seg.ForEachTerm(func(term []byte, df uint32) bool {
		return fn(string(term), uint64(df))
	})
}

// EmptyBase returns a BaseReader with no documents for generation gen, for a
// corpus whose entire content still lives in delta segments.
func EmptyBase(gen uint64, vectorDim uint16, quant delta.QuantKind) BaseReader {
	return emptyBase{gen: gen, dim: vectorDim, quant: quant}
}

type emptyBase struct {
	gen   uint64
	dim   uint16
	quant delta.QuantKind
}

func (e emptyBase) Gen() uint64                { return e.gen }
func (e emptyBase) DocCount() uint32           { return 0 }
func (e emptyBase) VectorDim() uint16          { return e.dim }
func (e emptyBase) QuantKind() delta.QuantKind { return e.quant }
func (e emptyBase) TotalTokens() uint64        { return 0 }
func (e emptyBase) Doc(ord uint32) (Doc, error) {
	return Doc{}, fmt.Errorf("%w: base document %d out of range", ErrInvalidBase, ord)
}
func (e emptyBase) DocMeta(ord uint32) (uint64, uint32, error) {
	return 0, 0, fmt.Errorf("%w: base document %d out of range", ErrInvalidBase, ord)
}
func (e emptyBase) LookupExternalID(uint64) (uint32, bool) { return 0, false }
func (e emptyBase) ForEachTerm(func(string, uint64) bool)  {}

// GraphLevel derives a proximity-graph level for a document from its
// ExternalID and a seed alone, so a rebuilt graph assigns every document the
// same level regardless of insertion order or of how many times the corpus
// was compacted. Levels follow the usual geometric distribution with
// parameter 1/m (m >= 2) and are capped at maxLevel.
func GraphLevel(extID, seed uint64, m, maxLevel int) int {
	if m < 2 || maxLevel <= 0 {
		return 0
	}
	x := extID ^ (seed * 0x9e3779b97f4a7c15)
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	// Map the top 53 bits to (0, 1] so the logarithm is finite.
	u := (float64(x>>11) + 1) / (1 << 53)
	level := int(-math.Log(u) / math.Log(float64(m)))
	return min(level, maxLevel)
}
