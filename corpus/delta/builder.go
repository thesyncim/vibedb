package delta

import (
	"fmt"
	"math"
	"math/bits"
	"path/filepath"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

// TempPrefix marks temporary staging files created by Builder.WriteFile prior
// to atomic publication and swept by SweepOrphanTemps.
const TempPrefix = ".tmp-vdelta-"

// syncDirFunc defaults to corpusio.SyncDir and is overridden only in white-box tests to
// exercise ErrDurabilityUnknown error paths deterministically.
var syncDirFunc = corpusio.SyncDir

const (
	ordinalModeUnset uint8 = iota
	ordinalModeAuto
	ordinalModeExplicit
)

// BuilderConfig configures an immutable VDELTA01 segment built by Builder.
type BuilderConfig struct {
	// SourceTag is an optional logical source identifier (UTF-8, max 64 bytes,
	// no control characters) stored in the header.
	SourceTag string
	// MinOrdinal is an optional starting global ordinal for documents added to
	// this delta. When documents leave GlobalOrdinal == 0 (auto-assign mode),
	// Builder assigns MinOrdinal + localOrd sequentially. When documents specify
	// explicit non-zero GlobalOrdinals, every ordinal must be unique and
	// >= MinOrdinal. Mixing auto-assigned (0) and explicit non-zero ordinals
	// within the same delta is rejected.
	MinOrdinal uint32
	// VectorDim is the fixed vector dimension for Section 4. Must be 0 when
	// QuantKind == QuantNone and > 0 otherwise.
	VectorDim uint16
	// QuantKind selects the Section 4 vector encoding (QuantNone, QuantFloat32,
	// or QuantSQ8).
	QuantKind QuantKind
	// ExplicitOrdinals makes every DeltaDocInput.GlobalOrdinal literal,
	// including 0, instead of treating 0 as "auto-assign". Segment rewriters
	// (compaction and rebase) set it so a document that already owns global
	// ordinal 0 keeps it.
	ExplicitOrdinals bool
}

// Validate checks that c defines a valid VDELTA01 builder configuration.
func (c BuilderConfig) Validate() error {
	if err := validateSourceTag(c.SourceTag, ErrInvalidConfig); err != nil {
		return err
	}
	return validateVectorConfig(c.VectorDim, c.QuantKind, ErrInvalidConfig)
}

// SQ8Vector is an already-quantized QuantSQ8 vector: VectorDim unsigned 8-bit
// codes plus the per-vector affine parameters that reconstruct coordinate j as
// float32(float64(MinVal) + float64(Scale)*float64(Codes[j])).
type SQ8Vector struct {
	Codes  []byte
	MinVal float32
	Scale  float32
}

// TermFreq pairs a non-empty valid UTF-8 term with its term frequency (>= 1)
// within a single document.
type TermFreq struct {
	Term string
	TF   uint32
}

// DeltaDocInput describes one document to append to a delta segment.
type DeltaDocInput struct {
	// ExternalID is the caller's unique 64-bit external document hash/ID.
	// Duplicate ExternalIDs within the same delta segment are rejected.
	ExternalID uint64
	// GlobalOrdinal is the document's unique global ordinal. Either leave
	// GlobalOrdinal == 0 for every document in the delta (auto-assigned as
	// MinOrdinal + localOrd) or supply an explicit unique non-zero ordinal for
	// every document. Mixing auto and explicit modes within one delta fails.
	GlobalOrdinal uint32
	// Flags stores caller-defined per-document flags.
	Flags uint32
	// TokenCount stores the document's token count for lexical length
	// normalization.
	TokenCount uint32
	// Payload holds optional opaque variable-length document metadata bytes.
	// Builder copies the slice so caller mutations after AddDoc are safe.
	Payload []byte
	// Terms holds the document's lexical (term, tf) entries for Section 3.
	// Each term must be non-empty valid UTF-8 with TF >= 1. Duplicate terms
	// within the same document have their term frequencies summed into a single
	// posting entry.
	Terms []TermFreq
	// Vector holds an optional dense float32 vector for Section 4.
	// Must be empty when QuantKind == QuantNone. When QuantKind != QuantNone,
	// len(Vector) must be either 0 (no vector; VectorIndex == -1) or exact
	// VectorDim with all finite coordinates (no NaN or Inf).
	Vector []float32
	// SQ8 optionally supplies an already-quantized vector that is stored
	// verbatim (codes and affine parameters byte for byte) instead of being
	// quantized from Vector. Valid only when QuantKind == QuantSQ8 and Vector
	// is empty; len(SQ8.Codes) must equal VectorDim. Re-quantizing a
	// dequantized vector does not reproduce its codes, so segment rewriters use
	// this field to carry vector codes across a rewrite unchanged. The
	// segment-level global summary parameters are then derived from the
	// supplied affine parameters.
	SQ8 *SQ8Vector
}

// DeltaSummary reports exact metadata and manifest-compatible digests for a
// built or written VDELTA01 delta segment. SizeBytes and SHA256 map directly
// to corpus/manifest.DeltaRef.
type DeltaSummary struct {
	BaseGen                   uint64
	DeltaSeq                  uint64
	SourceTag                 string
	MinOrdinal                uint32
	DocCount                  uint32
	TombstoneCount            uint32
	ShadowedBaseCount         uint32
	TombstonedExternalIDCount uint32
	TermCount                 uint32
	ShadowedTermDFCount       uint32
	VectorCount               uint32
	VectorDim                 uint16
	QuantKind                 QuantKind
	TotalTokens               uint64
	SizeBytes                 int64
	SHA256                    string
	HeaderXXH64               uint64
	BodyXXH64                 uint64
}

type builderDoc struct {
	externalID    uint64
	globalOrdinal uint32
	flags         uint32
	tokenCount    uint32
	payloadOffset uint64
	payloadLen    uint32
	vectorIndex   int32
}

type postingTerm struct {
	head  int32
	tail  int32
	count uint32
}

type postingNode struct {
	localOrd uint32
	tf       uint32
	next     int32
}

type builderSQ8Meta struct {
	minVal float32
	scale  float32
}

// Builder accumulates shadowed base ordinals, tombstoned external IDs,
// shadowed term-DF adjustments, documents, postings, and optional vectors,
// then serializes a canonical, checksum-protected VDELTA01 segment atomically.
type Builder struct {
	baseGen  uint64
	deltaSeq uint64
	cfg      BuilderConfig

	shadowBaseSet   map[uint32]struct{}
	tombstoneExtSet map[uint64]struct{}
	shadowedTermDF  bytemap.Table[uint32]

	seenExtIDs   map[uint64]struct{}
	seenOrdinals map[uint32]struct{}
	ordinalMode  uint8
	docs         []builderDoc
	payloadBlob  []byte
	totalTokens  uint64
	postings     bytemap.Table[uint32]
	postingTerms []postingTerm
	postingNodes []postingNode
	docTerms     bytemap.Table[uint32]
	vecToLocal   []uint32
	vecF32Data   []float32
	vecSQ8Meta   []builderSQ8Meta
	vecSQ8Data   []byte
	sq8Scratch   []byte
	hasVecBounds bool
	vecGlobalMin float64
	vecGlobalMax float64
}

// NewBuilder initializes a Builder for an immutable delta segment targeting
// baseGen at sequence deltaSeq with configuration cfg.
func NewBuilder(baseGen, deltaSeq uint64, cfg BuilderConfig) (*Builder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Builder{
		baseGen:  baseGen,
		deltaSeq: deltaSeq,
		cfg:      cfg,
	}, nil
}

// ShadowBaseOrdinal marks baseOrdinal as shadowed (deleted or superseded) in
// the base corpus segment. Repeated calls with the same ordinal are idempotent.
// Fails with ErrInvalidInput if ord collides with a delta document's GlobalOrdinal.
func (b *Builder) ShadowBaseOrdinal(ord uint32) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if _, collides := b.seenOrdinals[ord]; collides {
		return fmt.Errorf("%w: shadowed base ordinal %d collides with delta document global ordinal", ErrInvalidInput, ord)
	}
	if _, exists := b.shadowBaseSet[ord]; exists {
		return nil
	}
	if uint64(len(b.shadowBaseSet))+uint64(len(b.tombstoneExtSet)) >= math.MaxUint32 {
		return fmt.Errorf("%w: tombstone count exceeds uint32", ErrTooLarge)
	}
	if b.shadowBaseSet == nil {
		b.shadowBaseSet = make(map[uint32]struct{})
	}
	b.shadowBaseSet[ord] = struct{}{}
	return nil
}

// TombstoneExternalID records extHash in Section 1's TombstonedExternalIDs
// table to shadow a base or earlier delta document carrying ExternalID extHash.
// Repeated calls with the same extHash are idempotent. Fails with
// ErrInvalidInput if a document with the same ExternalID was already added to
// this delta (a single delta cannot simultaneously insert and tombstone the
// same ExternalID).
func (b *Builder) TombstoneExternalID(extHash uint64) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if _, dupDoc := b.seenExtIDs[extHash]; dupDoc {
		return fmt.Errorf("%w: cannot tombstone external ID 0x%016x already added in this delta", ErrInvalidInput, extHash)
	}
	if _, exists := b.tombstoneExtSet[extHash]; exists {
		return nil
	}
	if uint64(len(b.shadowBaseSet))+uint64(len(b.tombstoneExtSet)) >= math.MaxUint32 {
		return fmt.Errorf("%w: tombstone count exceeds uint32", ErrTooLarge)
	}
	if b.tombstoneExtSet == nil {
		b.tombstoneExtSet = make(map[uint64]struct{})
	}
	b.tombstoneExtSet[extHash] = struct{}{}
	return nil
}

// RecordShadowedTermDF records that count newly shadowed base documents in this
// delta contained term. Repeated calls for the same term accumulate counts.
// A zero count is ignored after validating that term is non-empty valid UTF-8.
//
// Contract: Section 5 stores strictly newly-shadowed base document DF
// contributions for this delta so DeltaStack.TermDFDelta does not double-count
// base documents across stacked deltas. Callers whose base handles can overlap
// across deltas (for example ordinal in one delta and external ID in another)
// should compute exact shadowed base DF against the base segment using the
// stack's merged shadow mask.
func (b *Builder) RecordShadowedTermDF(term string, count uint32) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if term == "" {
		return fmt.Errorf("%w: shadowed term must be non-empty", ErrInvalidInput)
	}
	if !utf8.ValidString(term) {
		return fmt.Errorf("%w: shadowed term contains invalid UTF-8", ErrInvalidInput)
	}
	if count == 0 {
		return nil
	}
	if p, ok := b.shadowedTermDF.GetPtrString(term); ok {
		sum := uint64(*p) + uint64(count)
		if sum > math.MaxUint32 {
			return fmt.Errorf("%w: shadowed term DF overflow for %q", ErrTooLarge, term)
		}
		*p = uint32(sum)
		return nil
	}
	b.shadowedTermDF.PutString(term, count)
	return nil
}

// AddDoc validates doc atomically and appends it to the delta segment. If any
// validation fails (duplicate ExternalID, invalid UTF-8 term, zero TF, vector
// dimension mismatch, non-finite float, or overflow), b is left unmodified.
func (b *Builder) AddDoc(doc DeltaDocInput) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if uint64(len(b.docs)) >= math.MaxUint32 || len(b.docs) == math.MaxInt {
		return fmt.Errorf("%w: document count exceeds limit", ErrTooLarge)
	}
	if _, dup := b.seenExtIDs[doc.ExternalID]; dup {
		return fmt.Errorf("%w: 0x%016x", ErrDuplicateExternalID, doc.ExternalID)
	}
	if _, tomb := b.tombstoneExtSet[doc.ExternalID]; tomb {
		return fmt.Errorf("%w: cannot add external ID 0x%016x already tombstoned in this delta", ErrInvalidInput, doc.ExternalID)
	}

	localOrd := uint32(len(b.docs))
	var globalOrd uint32
	var nextMode uint8
	if b.cfg.ExplicitOrdinals {
		if b.cfg.MinOrdinal > 0 && doc.GlobalOrdinal < b.cfg.MinOrdinal {
			return fmt.Errorf("%w: global ordinal %d < configured min ordinal %d", ErrInvalidInput, doc.GlobalOrdinal, b.cfg.MinOrdinal)
		}
		globalOrd = doc.GlobalOrdinal
		nextMode = ordinalModeExplicit
	} else if doc.GlobalOrdinal == 0 {
		if b.ordinalMode == ordinalModeExplicit {
			return fmt.Errorf("%w: cannot mix auto-assigned (0) and explicit global ordinals within one delta", ErrInvalidInput)
		}
		g := uint64(b.cfg.MinOrdinal) + uint64(localOrd)
		if g > math.MaxUint32 {
			return fmt.Errorf("%w: auto-assigned global ordinal %d overflows uint32", ErrTooLarge, g)
		}
		globalOrd = uint32(g)
		nextMode = ordinalModeAuto
	} else {
		if b.ordinalMode == ordinalModeAuto {
			return fmt.Errorf("%w: cannot mix auto-assigned (0) and explicit global ordinals within one delta", ErrInvalidInput)
		}
		if b.cfg.MinOrdinal > 0 && doc.GlobalOrdinal < b.cfg.MinOrdinal {
			return fmt.Errorf("%w: global ordinal %d < configured min ordinal %d", ErrInvalidInput, doc.GlobalOrdinal, b.cfg.MinOrdinal)
		}
		globalOrd = doc.GlobalOrdinal
		nextMode = ordinalModeExplicit
	}
	if _, dupOrd := b.seenOrdinals[globalOrd]; dupOrd {
		return fmt.Errorf("%w: duplicate global ordinal %d within delta", ErrInvalidInput, globalOrd)
	}
	if _, collidesBase := b.shadowBaseSet[globalOrd]; collidesBase {
		return fmt.Errorf("%w: global ordinal %d collides with shadowed base ordinal", ErrInvalidInput, globalOrd)
	}

	if uint64(len(doc.Payload)) > math.MaxUint32 {
		return fmt.Errorf("%w: payload length %d exceeds uint32", ErrTooLarge, len(doc.Payload))
	}
	if uint64(len(b.payloadBlob))+uint64(len(doc.Payload)) > uint64(math.MaxInt) {
		return fmt.Errorf("%w: total payload size exceeds platform int limit", ErrTooLarge)
	}

	newTotalTokens, carry := bits.Add64(b.totalTokens, uint64(doc.TokenCount), 0)
	if carry != 0 {
		return fmt.Errorf("%w: total token count overflows uint64", ErrTooLarge)
	}

	// Validate vector (including SQ8 span/finiteness) before mutating builder state.
	hasVec := len(doc.Vector) > 0
	var (
		sq8Codes  []byte
		sq8Meta   builderSQ8Meta
		sq8RawMin float64
		sq8RawMax float64
	)
	if doc.SQ8 != nil {
		if hasVec {
			return fmt.Errorf("%w: both Vector and SQ8 provided", ErrInvalidInput)
		}
		if b.cfg.QuantKind != QuantSQ8 {
			return fmt.Errorf("%w: %w: SQ8 codes provided when QuantKind is %s", ErrInvalidInput, ErrVectorDimMismatch, b.cfg.QuantKind)
		}
		if len(doc.SQ8.Codes) != int(b.cfg.VectorDim) {
			return fmt.Errorf("%w: %w: got %d SQ8 codes, want %d", ErrInvalidInput, ErrVectorDimMismatch, len(doc.SQ8.Codes), b.cfg.VectorDim)
		}
		if len(b.vecToLocal) >= math.MaxInt32 {
			return fmt.Errorf("%w: vector count exceeds int32", ErrTooLarge)
		}
		minVal, scale := doc.SQ8.MinVal, doc.SQ8.Scale
		upper := float64(minVal) + float64(scale)*255.0
		if !isFiniteFloat32(minVal) || !isFiniteFloat32(scale) || scale < 0 ||
			isNegZeroFloat32(minVal) || isNegZeroFloat32(scale) || !isFiniteFloat32(float32(upper)) {
			return fmt.Errorf("%w: %w: invalid SQ8 affine parameters (min=%v scale=%v)", ErrInvalidInput, ErrNonFiniteFloat, minVal, scale)
		}
		if scale == 0 && !corpusio.IsAllZero(doc.SQ8.Codes) {
			return fmt.Errorf("%w: SQ8 codes must be all zero when scale is zero", ErrInvalidInput)
		}
		hasVec = true
		sq8Codes = doc.SQ8.Codes
		sq8Meta = builderSQ8Meta{minVal: minVal, scale: scale}
		sq8RawMin = float64(minVal)
		sq8RawMax = upper
	} else if b.cfg.QuantKind == QuantNone {
		if hasVec {
			return fmt.Errorf("%w: %w: vector provided when QuantKind is QuantNone", ErrInvalidInput, ErrVectorDimMismatch)
		}
	} else if hasVec {
		if len(doc.Vector) != int(b.cfg.VectorDim) {
			return fmt.Errorf("%w: %w: got %d, want %d", ErrInvalidInput, ErrVectorDimMismatch, len(doc.Vector), b.cfg.VectorDim)
		}
		if len(b.vecToLocal) >= math.MaxInt32 {
			return fmt.Errorf("%w: vector count exceeds int32", ErrTooLarge)
		}
		for i, v := range doc.Vector {
			if !isFiniteFloat32(v) {
				return fmt.Errorf("%w: %w: coordinate %d is %v", ErrInvalidInput, ErrNonFiniteFloat, i, v)
			}
		}
		if b.cfg.QuantKind == QuantSQ8 {
			if cap(b.sq8Scratch) < int(b.cfg.VectorDim) {
				b.sq8Scratch = make([]byte, int(b.cfg.VectorDim))
			} else {
				b.sq8Scratch = b.sq8Scratch[:int(b.cfg.VectorDim)]
			}
			sq8Codes = b.sq8Scratch
			minVal, scale, rawMin, rawMax, qErr := quantizeSQ8Vector(doc.Vector, sq8Codes)
			if qErr != nil {
				return qErr
			}
			sq8Meta = builderSQ8Meta{minVal: minVal, scale: scale}
			sq8RawMin = rawMin
			sq8RawMax = rawMax
		}
	}

	// Validate and merge document terms before mutating builder state.
	const inlineDocTermsLimit = 16
	var inlineTermsBuf [inlineDocTermsLimit]TermFreq
	inlineTerms := inlineTermsBuf[:0]
	useInlineTerms := len(doc.Terms) > 0 && len(doc.Terms) <= inlineDocTermsLimit
	if useInlineTerms {
		for i, tf := range doc.Terms {
			if tf.Term == "" {
				return fmt.Errorf("%w: term[%d] must be non-empty", ErrInvalidInput, i)
			}
			if !utf8.ValidString(tf.Term) {
				return fmt.Errorf("%w: term[%d] contains invalid UTF-8", ErrInvalidInput, i)
			}
			if tf.TF == 0 {
				return fmt.Errorf("%w: term %q must have tf >= 1", ErrInvalidInput, tf.Term)
			}
			merged := false
			for j := range inlineTerms {
				if inlineTerms[j].Term == tf.Term {
					sum := uint64(inlineTerms[j].TF) + uint64(tf.TF)
					if sum > math.MaxUint32 {
						return fmt.Errorf("%w: term frequency overflow for %q", ErrTooLarge, tf.Term)
					}
					inlineTerms[j].TF = uint32(sum)
					merged = true
					break
				}
			}
			if !merged {
				inlineTerms = append(inlineTerms, tf)
			}
		}
	} else if len(doc.Terms) > 0 {
		b.docTerms.Reset()
		b.docTerms.Reserve(len(doc.Terms))
		for i, tf := range doc.Terms {
			if tf.Term == "" {
				return fmt.Errorf("%w: term[%d] must be non-empty", ErrInvalidInput, i)
			}
			if !utf8.ValidString(tf.Term) {
				return fmt.Errorf("%w: term[%d] contains invalid UTF-8", ErrInvalidInput, i)
			}
			if tf.TF == 0 {
				return fmt.Errorf("%w: term %q must have tf >= 1", ErrInvalidInput, tf.Term)
			}
			if p, ok := b.docTerms.GetPtrString(tf.Term); ok {
				sum := uint64(*p) + uint64(tf.TF)
				if sum > math.MaxUint32 {
					return fmt.Errorf("%w: term frequency overflow for %q", ErrTooLarge, tf.Term)
				}
				*p = uint32(sum)
			} else {
				b.docTerms.PutString(tf.Term, tf.TF)
			}
		}
	}

	// All validations passed; guard postingNodes int32 index range before mutating state.
	uniqueTerms := b.docTerms.Len()
	if useInlineTerms {
		uniqueTerms = len(inlineTerms)
	}
	if len(doc.Terms) > 0 && uint64(len(b.postingNodes))+uint64(uniqueTerms) > math.MaxInt32 {
		return fmt.Errorf("%w: posting count exceeds int32", ErrTooLarge)
	}

	// Commit state mutations.
	var payloadOff uint64
	if len(doc.Payload) > 0 {
		payloadOff = uint64(len(b.payloadBlob))
		b.payloadBlob = append(b.payloadBlob, doc.Payload...)
	}

	vecIdx := int32(-1)
	if hasVec {
		vecIdx = int32(len(b.vecToLocal))
		b.vecToLocal = append(b.vecToLocal, localOrd)
		switch b.cfg.QuantKind {
		case QuantFloat32:
			b.vecF32Data = append(b.vecF32Data, doc.Vector...)
		case QuantSQ8:
			b.vecSQ8Data = append(b.vecSQ8Data, sq8Codes...)
			b.vecSQ8Meta = append(b.vecSQ8Meta, sq8Meta)
			if !b.hasVecBounds {
				b.vecGlobalMin = sq8RawMin
				b.vecGlobalMax = sq8RawMax
				b.hasVecBounds = true
			} else {
				if sq8RawMin < b.vecGlobalMin {
					b.vecGlobalMin = sq8RawMin
				}
				if sq8RawMax > b.vecGlobalMax {
					b.vecGlobalMax = sq8RawMax
				}
			}
		}
	}

	b.ordinalMode = nextMode
	if b.seenExtIDs == nil {
		b.seenExtIDs = make(map[uint64]struct{})
	}
	if b.seenOrdinals == nil {
		b.seenOrdinals = make(map[uint32]struct{})
	}
	b.seenExtIDs[doc.ExternalID] = struct{}{}
	b.seenOrdinals[globalOrd] = struct{}{}
	b.docs = append(b.docs, builderDoc{
		externalID:    doc.ExternalID,
		globalOrdinal: globalOrd,
		flags:         doc.Flags,
		tokenCount:    doc.TokenCount,
		payloadOffset: payloadOff,
		payloadLen:    uint32(len(doc.Payload)),
		vectorIndex:   vecIdx,
	})
	b.totalTokens = newTotalTokens

	if useInlineTerms {
		for _, tf := range inlineTerms {
			nodeIdx := int32(len(b.postingNodes))
			b.postingNodes = append(b.postingNodes, postingNode{
				localOrd: localOrd,
				tf:       tf.TF,
				next:     -1,
			})
			if termID, ok := b.postings.GetString(tf.Term); ok {
				pt := &b.postingTerms[termID]
				b.postingNodes[pt.tail].next = nodeIdx
				pt.tail = nodeIdx
				pt.count++
			} else {
				termID := uint32(len(b.postingTerms))
				b.postingTerms = append(b.postingTerms, postingTerm{
					head:  nodeIdx,
					tail:  nodeIdx,
					count: 1,
				})
				b.postings.PutString(tf.Term, termID)
			}
		}
	} else if len(doc.Terms) > 0 {
		b.docTerms.Iterate(func(term []byte, tf uint32) bool {
			nodeIdx := int32(len(b.postingNodes))
			b.postingNodes = append(b.postingNodes, postingNode{
				localOrd: localOrd,
				tf:       tf,
				next:     -1,
			})
			if termID, ok := b.postings.Get(term); ok {
				pt := &b.postingTerms[termID]
				b.postingNodes[pt.tail].next = nodeIdx
				pt.tail = nodeIdx
				pt.count++
			} else {
				termID := uint32(len(b.postingTerms))
				b.postingTerms = append(b.postingTerms, postingTerm{
					head:  nodeIdx,
					tail:  nodeIdx,
					count: 1,
				})
				b.postings.Put(term, termID)
			}
			return true
		})
	}
	return nil
}

// quantizeSQ8Vector encodes src into unsigned 8-bit codes in dst using
// per-vector affine scaling v_hat[i] = float32(float64(minVal) + float64(scale)*float64(dst[i])).
// Rejects vector spans exceeding math.MaxFloat32 so dequantization is
// guaranteed finite and identical across architectures.
func quantizeSQ8Vector(src []float32, dst []byte) (minVal, scale float32, rawMin, rawMax float64, err error) {
	n := len(src)
	if n == 0 {
		return 0, 0, 0, 0, nil
	}
	minV := float64(src[0])
	maxV := minV
	for i := 1; i < n; i++ {
		v := float64(src[i])
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := maxV - minV
	if math.IsNaN(span) || math.IsInf(span, 0) || span > math.MaxFloat32 {
		return 0, 0, 0, 0, fmt.Errorf("%w: %w: SQ8 vector span %g exceeds max float32", ErrInvalidInput, ErrNonFiniteFloat, span)
	}
	if span <= 0 {
		clear(dst[:n])
		return normalizeFloat32Zero(float32(minV)), 0, minV, maxV, nil
	}
	scale64 := span / 255.0
	minF := normalizeFloat32Zero(float32(minV))
	scaleF := normalizeFloat32Zero(float32(scale64))
	if scaleF == 0 {
		clear(dst[:n])
		return minF, 0, minV, maxV, nil
	}
	if !isFiniteFloat32(float32(float64(minF) + float64(scaleF)*255.0)) {
		return 0, 0, 0, 0, fmt.Errorf("%w: %w: SQ8 dequantization upper bound overflows float32", ErrInvalidInput, ErrNonFiniteFloat)
	}
	invScale := 255.0 / span
	for i := 0; i < n; i++ {
		qf := math.Round((float64(src[i]) - minV) * invScale)
		if qf < 0 {
			qf = 0
		} else if qf > 255 {
			qf = 255
		}
		dst[i] = uint8(qf)
	}
	return minF, scaleF, minV, maxV, nil
}

// BuildBytes serializes the accumulated delta segment into a canonical
// 64-byte aligned VDELTA01 byte image along with its DeltaSummary (including
// exact SizeBytes, SHA256, HeaderXXH64, and BodyXXH64). BuildBytes does not
// mutate b's logical state and may be called repeatedly.
func (b *Builder) BuildBytes() ([]byte, DeltaSummary, error) {
	if b == nil {
		return nil, DeltaSummary{}, fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	return b.encodeWithLimit(uint64(math.MaxInt))
}

// WriteFile atomically publishes the canonical VDELTA01 delta segment to path
// using an exclusive temporary file (O_CREATE|O_EXCL, 0600), fsync, hard-link
// publication (os.Link, failing closed with os.ErrExist rather than clobbering
// an existing immutable segment), temp unlink, and parent directory fsync,
// returning a manifest.DeltaRef-compatible DeltaSummary (exact SizeBytes and
// lowercase 64-hex SHA256).
//
// Any failure prior to os.Link removes the temporary file without leaving
// partial output at path. If the trailing parent directory fsync fails after
// publication succeeds, WriteFile returns the populated summary along with an
// error wrapping ErrDurabilityUnknown.
func (b *Builder) WriteFile(path string) (DeltaSummary, error) {
	if b == nil {
		return DeltaSummary{}, fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if path == "" {
		return DeltaSummary{}, fmt.Errorf("%w: empty path", ErrInvalidConfig)
	}

	raw, summary, err := b.BuildBytes()
	if err != nil {
		return DeltaSummary{}, err
	}

	if err := corpusio.LinkImmutable(path, TempPrefix, "delta", "segment", raw); err != nil {
		return DeltaSummary{}, err
	}
	if err := syncDirFunc(filepath.Dir(path)); err != nil {
		return summary, fmt.Errorf("%w: %q: %w", ErrDurabilityUnknown, path, err)
	}
	return summary, nil
}

// SweepOrphanTemps removes orphaned regular temporary staging files matching
// TempPrefix inside dir (left behind by a crash prior to publication) without
// following symlinks or touching directories, then fsyncs dir if any files
// were removed.
//
// Concurrency: SweepOrphanTemps is intended for startup crash recovery or
// single-writer coordination. Callers must not invoke it concurrently with an
// active Builder.WriteFile targeting dir, as in-flight staging files also use
// TempPrefix.
func SweepOrphanTemps(dir string) (int, error) {
	if dir == "" {
		return 0, fmt.Errorf("%w: empty directory", ErrInvalidConfig)
	}
	removed, err := corpusio.RemoveOrphanTemps(dir, TempPrefix, "delta")
	if err != nil {
		return removed, err
	}
	if removed > 0 {
		if err := syncDirFunc(dir); err != nil {
			return removed, fmt.Errorf("delta: fsync dir %q after orphan sweep: %w", dir, err)
		}
	}
	return removed, nil
}
