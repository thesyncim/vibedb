package delta

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"unicode/utf8"
)

// BuilderConfig configures an immutable VDELTA01 segment built by Builder.
type BuilderConfig struct {
	// SourceTag is an optional logical source identifier (UTF-8, max 64 bytes,
	// no control characters) stored in the header.
	SourceTag string
	// MinOrdinal is an optional starting global ordinal for documents added to
	// this delta. When non-zero, documents with GlobalOrdinal == 0 are assigned
	// MinOrdinal + localOrd sequentially, and documents with a non-zero
	// GlobalOrdinal < MinOrdinal are rejected.
	MinOrdinal uint32
	// VectorDim is the fixed vector dimension for Section 4. Must be 0 when
	// QuantKind == QuantNone and > 0 otherwise.
	VectorDim uint16
	// QuantKind selects the Section 4 vector encoding (QuantNone, QuantFloat32,
	// or QuantSQ8).
	QuantKind QuantKind
}

// Validate checks that c defines a valid VDELTA01 builder configuration.
func (c BuilderConfig) Validate() error {
	if err := validateSourceTag(c.SourceTag, ErrInvalidConfig); err != nil {
		return err
	}
	return validateVectorConfig(c.VectorDim, c.QuantKind, ErrInvalidConfig)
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
	// GlobalOrdinal is the document's global ordinal. When 0 and
	// BuilderConfig.MinOrdinal > 0, Builder assigns MinOrdinal + localOrd.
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

type builderPosting struct {
	localOrd uint32
	tf       uint32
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
	shadowedTermDF  map[string]uint32

	seenExtIDs   map[uint64]struct{}
	docs         []builderDoc
	payloadBlob  []byte
	totalTokens  uint64
	postings     map[string][]builderPosting
	vecToLocal   []uint32
	vecF32Data   []float32
	vecSQ8Meta   []builderSQ8Meta
	vecSQ8Data   []byte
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
		baseGen:         baseGen,
		deltaSeq:        deltaSeq,
		cfg:             cfg,
		shadowBaseSet:   make(map[uint32]struct{}),
		tombstoneExtSet: make(map[uint64]struct{}),
		shadowedTermDF:  make(map[string]uint32),
		seenExtIDs:      make(map[uint64]struct{}),
		postings:        make(map[string][]builderPosting),
	}, nil
}

// ShadowBaseOrdinal marks baseOrdinal as shadowed (deleted or superseded) in
// the base corpus segment. Repeated calls with the same ordinal are idempotent.
func (b *Builder) ShadowBaseOrdinal(ord uint32) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if _, exists := b.shadowBaseSet[ord]; exists {
		return nil
	}
	if uint64(len(b.shadowBaseSet))+uint64(len(b.tombstoneExtSet)) >= math.MaxUint32 {
		return fmt.Errorf("%w: tombstone count exceeds uint32", ErrTooLarge)
	}
	b.shadowBaseSet[ord] = struct{}{}
	return nil
}

// TombstoneExternalID records extHash in Section 1's TombstonedExternalIDs
// table to shadow a base or earlier delta document carrying ExternalID extHash.
// Repeated calls with the same extHash are idempotent.
func (b *Builder) TombstoneExternalID(extHash uint64) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if _, exists := b.tombstoneExtSet[extHash]; exists {
		return nil
	}
	if uint64(len(b.shadowBaseSet))+uint64(len(b.tombstoneExtSet)) >= math.MaxUint32 {
		return fmt.Errorf("%w: tombstone count exceeds uint32", ErrTooLarge)
	}
	b.tombstoneExtSet[extHash] = struct{}{}
	return nil
}

// RecordShadowedTermDF records that count newly shadowed base documents in this
// delta contained term. Repeated calls for the same term accumulate counts.
// A zero count is ignored after validating that term is non-empty valid UTF-8.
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
	prev := b.shadowedTermDF[term]
	sum := uint64(prev) + uint64(count)
	if sum > math.MaxUint32 {
		return fmt.Errorf("%w: shadowed term DF overflow for %q", ErrTooLarge, term)
	}
	b.shadowedTermDF[term] = uint32(sum)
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

	localOrd := uint32(len(b.docs))
	globalOrd := doc.GlobalOrdinal
	if globalOrd == 0 {
		if b.cfg.MinOrdinal > 0 {
			g := uint64(b.cfg.MinOrdinal) + uint64(localOrd)
			if g > math.MaxUint32 {
				return fmt.Errorf("%w: auto-assigned global ordinal %d overflows uint32", ErrTooLarge, g)
			}
			globalOrd = uint32(g)
		}
	} else if b.cfg.MinOrdinal > 0 && globalOrd < b.cfg.MinOrdinal {
		return fmt.Errorf("%w: global ordinal %d < configured min ordinal %d", ErrInvalidInput, globalOrd, b.cfg.MinOrdinal)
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

	// Validate vector before mutating builder state.
	hasVec := len(doc.Vector) > 0
	if b.cfg.QuantKind == QuantNone {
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
	}

	// Validate and merge document terms before mutating builder state.
	var docTerms map[string]uint32
	if len(doc.Terms) > 0 {
		docTerms = make(map[string]uint32, len(doc.Terms))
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
			prev := docTerms[tf.Term]
			sum := uint64(prev) + uint64(tf.TF)
			if sum > math.MaxUint32 {
				return fmt.Errorf("%w: term frequency overflow for %q", ErrTooLarge, tf.Term)
			}
			docTerms[tf.Term] = uint32(sum)
		}
	}

	// All validations passed; commit state mutations.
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
			dim := int(b.cfg.VectorDim)
			start := len(b.vecSQ8Data)
			b.vecSQ8Data = append(b.vecSQ8Data, make([]byte, dim)...)
			minVal, scale, rawMin, rawMax := quantizeSQ8Vector(doc.Vector, b.vecSQ8Data[start:start+dim])
			b.vecSQ8Meta = append(b.vecSQ8Meta, builderSQ8Meta{minVal: minVal, scale: scale})
			if !b.hasVecBounds {
				b.vecGlobalMin = rawMin
				b.vecGlobalMax = rawMax
				b.hasVecBounds = true
			} else {
				if rawMin < b.vecGlobalMin {
					b.vecGlobalMin = rawMin
				}
				if rawMax > b.vecGlobalMax {
					b.vecGlobalMax = rawMax
				}
			}
		}
	}

	b.seenExtIDs[doc.ExternalID] = struct{}{}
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

	for term, tf := range docTerms {
		b.postings[term] = append(b.postings[term], builderPosting{
			localOrd: localOrd,
			tf:       tf,
		})
	}
	return nil
}

// quantizeSQ8Vector encodes src into unsigned 8-bit codes in dst using
// per-vector affine scaling v_hat[i] = minVal + scale*dst[i].
func quantizeSQ8Vector(src []float32, dst []byte) (minVal, scale float32, rawMin, rawMax float64) {
	n := len(src)
	if n == 0 {
		return 0, 0, 0, 0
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
	if span <= 0 || math.IsNaN(span) || math.IsInf(span, 0) {
		clear(dst[:n])
		return float32(minV), 0, minV, maxV
	}
	scale64 := span / 255.0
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
	return float32(minV), float32(scale64), minV, maxV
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

// WriteFile atomically writes the canonical VDELTA01 delta segment to path
// using an exclusive temporary file (O_CREATE|O_EXCL, 0600), fsync, os.Rename,
// and parent directory fsync, returning a manifest.DeltaRef-compatible
// DeltaSummary (exact SizeBytes and lowercase 64-hex SHA256).
//
// Any failure prior to os.Rename removes the temporary file without leaving
// partial output at path.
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

	dir := filepath.Dir(path)
	tmpPath, tmp, err := createExclusiveTemp(dir)
	if err != nil {
		return DeltaSummary{}, err
	}
	tmpClosed := false
	keepTmp := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if !keepTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeAll(tmp, raw); err != nil {
		return DeltaSummary{}, fmt.Errorf("delta: write temp file %q: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		return DeltaSummary{}, fmt.Errorf("delta: fsync temp file %q: %w", tmpPath, err)
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return DeltaSummary{}, fmt.Errorf("delta: close temp file %q: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		return DeltaSummary{}, fmt.Errorf("delta: atomic rename %q -> %q: %w", tmpPath, path, err)
	}
	keepTmp = true

	if err := syncDir(dir); err != nil {
		return summary, fmt.Errorf("delta: renamed to %q, but fsync parent directory failed: %w", path, err)
	}
	return summary, nil
}

func (b *Builder) encodeWithLimit(maxBytes uint64) ([]byte, DeltaSummary, error) {
	// Section 1: Shadow Bitmap.
	sec1, shadowBaseCount, extTombstoneCount, err := b.buildSection1(maxBytes)
	if err != nil {
		return nil, DeltaSummary{}, err
	}
	tombstoneTotal := uint64(shadowBaseCount) + uint64(extTombstoneCount)
	if tombstoneTotal > math.MaxUint32 {
		return nil, DeltaSummary{}, fmt.Errorf("%w: total tombstone count exceeds uint32", ErrTooLarge)
	}

	// Section 2: Delta Document Table.
	sec2, minOrd, err := b.buildSection2(maxBytes)
	if err != nil {
		return nil, DeltaSummary{}, err
	}

	// Section 3: Inverted Term Postings.
	sec3, termCount, err := b.buildSection3(maxBytes)
	if err != nil {
		return nil, DeltaSummary{}, err
	}

	// Section 4: Compact Vector Block.
	sec4, err := b.buildSection4(maxBytes)
	if err != nil {
		return nil, DeltaSummary{}, err
	}

	// Section 5: Shadowed Term-DF Adjustments.
	sec5, shadowedDFCount, err := b.buildSection5(maxBytes)
	if err != nil {
		return nil, DeltaSummary{}, err
	}

	sections := [SectionCount][]byte{sec1, sec2, sec3, sec4, sec5}
	var hdr Header
	hdr.Magic = magicBytes
	hdr.Version = FormatVersion
	hdr.BaseGen = b.baseGen
	hdr.DeltaSeq = b.deltaSeq
	hdr.MinOrdinal = minOrd
	hdr.DocCount = uint32(len(b.docs))
	hdr.TombstoneCount = uint32(tombstoneTotal)
	hdr.VectorCount = uint32(len(b.vecToLocal))
	hdr.VectorDim = b.cfg.VectorDim
	hdr.QuantKind = b.cfg.QuantKind
	hdr.SourceTagLen = uint8(len(b.cfg.SourceTag))
	copy(hdr.SourceTagBytes[:], b.cfg.SourceTag)
	hdr.TotalTokens = b.totalTokens

	cursor := HeaderSize
	for i := 0; i < SectionCount; i++ {
		if len(sections[i]) == 0 {
			continue
		}
		aligned, ok := align64(cursor)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section %d alignment overflow", ErrTooLarge, i)
		}
		end, carry := bits.Add64(aligned, uint64(len(sections[i])), 0)
		if carry != 0 || end > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section %d exceeds platform size limit", ErrTooLarge, i)
		}
		hdr.Sections[i] = SectionDesc{
			Offset: aligned,
			Length: uint64(len(sections[i])),
		}
		hdr.Flags |= uint32(1) << i
		cursor = end
	}

	totalSize, ok := align64(cursor)
	if !ok || totalSize > maxBytes {
		return nil, DeltaSummary{}, fmt.Errorf("%w: total file size %d exceeds platform limit %d", ErrTooLarge, totalSize, maxBytes)
	}
	hdr.FileSize = totalSize

	out := make([]byte, int(totalSize))
	for i := 0; i < SectionCount; i++ {
		if len(sections[i]) == 0 {
			continue
		}
		off := int(hdr.Sections[i].Offset)
		copy(out[off:off+len(sections[i])], sections[i])
	}

	hdr.BodyXXH64 = computeBodyXXH64(out[HeaderSize:])
	encodeHeaderUnchecked(out[:HeaderSize], hdr)
	hdr.HeaderXXH64 = computeHeaderXXH64(out[:HeaderSize])
	binary.LittleEndian.PutUint64(out[headerHashOff:headerHashEnd], hdr.HeaderXXH64)

	sum256 := sha256.Sum256(out)
	summary := DeltaSummary{
		BaseGen:                   hdr.BaseGen,
		DeltaSeq:                  hdr.DeltaSeq,
		SourceTag:                 b.cfg.SourceTag,
		MinOrdinal:                hdr.MinOrdinal,
		DocCount:                  hdr.DocCount,
		TombstoneCount:            hdr.TombstoneCount,
		ShadowedBaseCount:         shadowBaseCount,
		TombstonedExternalIDCount: extTombstoneCount,
		TermCount:                 termCount,
		ShadowedTermDFCount:       shadowedDFCount,
		VectorCount:               hdr.VectorCount,
		VectorDim:                 hdr.VectorDim,
		QuantKind:                 hdr.QuantKind,
		TotalTokens:               hdr.TotalTokens,
		SizeBytes:                 int64(totalSize),
		SHA256:                    hex.EncodeToString(sum256[:]),
		HeaderXXH64:               hdr.HeaderXXH64,
		BodyXXH64:                 hdr.BodyXXH64,
	}
	return out, summary, nil
}

func (b *Builder) buildSection1(maxBytes uint64) ([]byte, uint32, uint32, error) {
	nBase := len(b.shadowBaseSet)
	nExt := len(b.tombstoneExtSet)
	if nBase == 0 && nExt == 0 {
		return nil, 0, 0, nil
	}

	baseOrds := make([]uint32, 0, nBase)
	for ord := range b.shadowBaseSet {
		baseOrds = append(baseOrds, ord)
	}
	slices.Sort(baseOrds)

	extIDs := make([]uint64, 0, nExt)
	for id := range b.tombstoneExtSet {
		extIDs = append(extIDs, id)
	}
	slices.Sort(extIDs)

	var baseWord uint32
	var bitsetWords uint32
	if len(baseOrds) > 0 {
		minW := baseOrds[0] >> 6
		maxW := baseOrds[len(baseOrds)-1] >> 6
		spanWords := uint64(maxW) - uint64(minW) + 1
		if spanWords <= maxDenseBitsetWords {
			baseWord = minW
			bitsetWords = uint32(spanWords)
		}
	}

	ordBytes, ok := checkedMulAdd64(0, uint64(len(baseOrds)), 4)
	if !ok {
		return nil, 0, 0, fmt.Errorf("%w: section 1 ordinal table size overflow", ErrTooLarge)
	}
	ordBytesAligned, ok := align8(ordBytes)
	if !ok {
		return nil, 0, 0, fmt.Errorf("%w: section 1 ordinal alignment overflow", ErrTooLarge)
	}
	total, ok := checkedMulAdd64(shadowSubHeaderSize+ordBytesAligned, uint64(bitsetWords), 8)
	if !ok {
		return nil, 0, 0, fmt.Errorf("%w: section 1 bitset size overflow", ErrTooLarge)
	}
	total, ok = checkedMulAdd64(total, uint64(len(extIDs)), 8)
	if !ok || total > maxBytes {
		return nil, 0, 0, fmt.Errorf("%w: section 1 size %d exceeds platform limit", ErrTooLarge, total)
	}

	buf := make([]byte, int(total))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(baseOrds)))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(extIDs)))
	binary.LittleEndian.PutUint32(buf[8:12], baseWord)
	binary.LittleEndian.PutUint32(buf[12:16], bitsetWords)

	pos := int(shadowSubHeaderSize)
	for _, ord := range baseOrds {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], ord)
		pos += 4
	}
	pos = int(shadowSubHeaderSize + ordBytesAligned)
	if bitsetWords > 0 {
		bitsetSlice := buf[pos : pos+int(bitsetWords)*8]
		for _, ord := range baseOrds {
			wIdx := int((ord >> 6) - baseWord)
			off := wIdx * 8
			word := binary.LittleEndian.Uint64(bitsetSlice[off : off+8])
			word |= uint64(1) << (ord & 63)
			binary.LittleEndian.PutUint64(bitsetSlice[off:off+8], word)
		}
		pos += int(bitsetWords) * 8
	}
	for _, id := range extIDs {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], id)
		pos += 8
	}
	return buf, uint32(len(baseOrds)), uint32(len(extIDs)), nil
}

func (b *Builder) buildSection2(maxBytes uint64) ([]byte, uint32, error) {
	nDocs := len(b.docs)
	if nDocs == 0 {
		return nil, b.cfg.MinOrdinal, nil
	}

	minOrd := b.cfg.MinOrdinal
	if minOrd == 0 {
		minOrd = b.docs[0].globalOrdinal
		for i := 1; i < nDocs; i++ {
			if b.docs[i].globalOrdinal < minOrd {
				minOrd = b.docs[i].globalOrdinal
			}
		}
	}

	total, ok := checkedMulAdd64(docsSubHeaderSize, uint64(nDocs), uint64(DeltaDocRecordSize))
	if !ok {
		return nil, 0, fmt.Errorf("%w: section 2 doc table size overflow", ErrTooLarge)
	}
	total, ok = checkedMulAdd64(total, uint64(nDocs), extIndexEntrySize)
	if !ok {
		return nil, 0, fmt.Errorf("%w: section 2 ext index size overflow", ErrTooLarge)
	}
	total, carry := bits.Add64(total, uint64(len(b.payloadBlob)), 0)
	if carry != 0 || total > maxBytes {
		return nil, 0, fmt.Errorf("%w: section 2 size %d exceeds platform limit", ErrTooLarge, total)
	}

	type extPair struct {
		extID    uint64
		localOrd uint32
	}
	extPairs := make([]extPair, nDocs)
	for i, d := range b.docs {
		extPairs[i] = extPair{extID: d.externalID, localOrd: uint32(i)}
	}
	slices.SortFunc(extPairs, func(a, c extPair) int {
		if a.extID < c.extID {
			return -1
		}
		if a.extID > c.extID {
			return 1
		}
		return 0
	})

	buf := make([]byte, int(total))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(nDocs))
	binary.LittleEndian.PutUint32(buf[4:8], DeltaDocRecordSize)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(len(b.payloadBlob)))

	pos := int(docsSubHeaderSize)
	for _, d := range b.docs {
		encodeDeltaDocRaw(buf[pos:pos+int(DeltaDocRecordSize)], DeltaDoc{
			ExternalID:    d.externalID,
			GlobalOrdinal: d.globalOrdinal,
			Flags:         d.flags,
			TokenCount:    d.tokenCount,
			PayloadOffset: d.payloadOffset,
			PayloadLen:    d.payloadLen,
			VectorIndex:   d.vectorIndex,
		})
		pos += int(DeltaDocRecordSize)
	}
	for _, ep := range extPairs {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], ep.extID)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], ep.localOrd)
		binary.LittleEndian.PutUint32(buf[pos+12:pos+16], 0)
		pos += int(extIndexEntrySize)
	}
	copy(buf[pos:], b.payloadBlob)
	return buf, minOrd, nil
}

func (b *Builder) buildSection3(maxBytes uint64) ([]byte, uint32, error) {
	nTerms := len(b.postings)
	if nTerms == 0 {
		return nil, 0, nil
	}
	if uint64(nTerms) > math.MaxUint32 {
		return nil, 0, fmt.Errorf("%w: term count exceeds uint32", ErrTooLarge)
	}

	terms := make([]string, 0, nTerms)
	var termBytesLen uint64
	for term := range b.postings {
		terms = append(terms, term)
		termBytesLen += uint64(len(term))
	}
	if termBytesLen > math.MaxUint32 {
		return nil, 0, fmt.Errorf("%w: total term bytes %d exceeds uint32", ErrTooLarge, termBytesLen)
	}
	slices.Sort(terms)

	type encodedTerm struct {
		termOff    uint32
		termLen    uint32
		df         uint32
		postingOff uint64
		postingLen uint32
	}
	entries := make([]encodedTerm, nTerms)
	var termBlob []byte
	var postingsBlob []byte
	var varintBuf [binary.MaxVarintLen64]byte

	if termBytesLen <= maxBytes {
		termBlob = make([]byte, 0, int(termBytesLen))
	}

	for i, term := range terms {
		pl := b.postings[term]
		tOff := uint32(len(termBlob))
		termBlob = append(termBlob, term...)

		pStart := uint64(len(postingsBlob))
		var prev uint32
		for j, p := range pl {
			var deltaOrd uint64
			if j == 0 {
				deltaOrd = uint64(p.localOrd)
			} else {
				deltaOrd = uint64(p.localOrd - prev - 1)
			}
			prev = p.localOrd
			n := binary.PutUvarint(varintBuf[:], deltaOrd)
			postingsBlob = append(postingsBlob, varintBuf[:n]...)
			n = binary.PutUvarint(varintBuf[:], uint64(p.tf-1))
			postingsBlob = append(postingsBlob, varintBuf[:n]...)
		}
		pLen := uint64(len(postingsBlob)) - pStart
		if pLen > math.MaxUint32 {
			return nil, 0, fmt.Errorf("%w: posting list length %d exceeds uint32", ErrTooLarge, pLen)
		}
		entries[i] = encodedTerm{
			termOff:    tOff,
			termLen:    uint32(len(term)),
			df:         uint32(len(pl)),
			postingOff: pStart,
			postingLen: uint32(pLen),
		}
	}

	total, ok := checkedMulAdd64(postingsSubHeaderSize, uint64(nTerms), uint64(termDictEntrySize))
	if !ok {
		return nil, 0, fmt.Errorf("%w: section 3 dictionary size overflow", ErrTooLarge)
	}
	total, carry := bits.Add64(total, uint64(len(termBlob)), 0)
	if carry != 0 {
		return nil, 0, fmt.Errorf("%w: section 3 term blob size overflow", ErrTooLarge)
	}
	total, carry = bits.Add64(total, uint64(len(postingsBlob)), 0)
	if carry != 0 || total > maxBytes {
		return nil, 0, fmt.Errorf("%w: section 3 size %d exceeds platform limit", ErrTooLarge, total)
	}

	buf := make([]byte, int(total))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(nTerms))
	binary.LittleEndian.PutUint32(buf[4:8], termDictEntrySize)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(len(termBlob)))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(len(postingsBlob)))

	pos := int(postingsSubHeaderSize)
	for _, e := range entries {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], e.termOff)
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], e.termLen)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], e.df)
		binary.LittleEndian.PutUint32(buf[pos+12:pos+16], e.postingLen)
		binary.LittleEndian.PutUint64(buf[pos+16:pos+24], e.postingOff)
		pos += int(termDictEntrySize)
	}
	copy(buf[pos:pos+len(termBlob)], termBlob)
	pos += len(termBlob)
	copy(buf[pos:], postingsBlob)
	return buf, uint32(nTerms), nil
}

func (b *Builder) buildSection4(maxBytes uint64) ([]byte, error) {
	nVecs := len(b.vecToLocal)
	if nVecs == 0 {
		return nil, nil
	}

	dim := b.cfg.VectorDim
	var strideBytes, metaStrideBytes uint32
	var globalMin, globalScale float32
	switch b.cfg.QuantKind {
	case QuantFloat32:
		strideBytes = uint32(dim) * 4
		metaStrideBytes = 0
	case QuantSQ8:
		strideBytes = uint32(dim)
		metaStrideBytes = sq8MetaEntrySize
		if b.hasVecBounds {
			globalMin = float32(b.vecGlobalMin)
			span := b.vecGlobalMax - b.vecGlobalMin
			if span > 0 {
				globalScale = float32(span / 255.0)
			}
		}
	default:
		return nil, fmt.Errorf("%w: unexpected quant kind %d", ErrInvalidConfig, b.cfg.QuantKind)
	}

	mapBytes, ok := checkedMulAdd64(0, uint64(nVecs), 4)
	if !ok {
		return nil, fmt.Errorf("%w: section 4 vector map size overflow", ErrTooLarge)
	}
	mapBytesAligned, ok := align8(mapBytes)
	if !ok {
		return nil, fmt.Errorf("%w: section 4 vector map alignment overflow", ErrTooLarge)
	}
	total, ok := checkedMulAdd64(vectorsSubHeaderSize+mapBytesAligned, uint64(nVecs), uint64(metaStrideBytes))
	if !ok {
		return nil, fmt.Errorf("%w: section 4 meta table size overflow", ErrTooLarge)
	}
	total, ok = checkedMulAdd64(total, uint64(nVecs), uint64(strideBytes))
	if !ok || total > maxBytes {
		return nil, fmt.Errorf("%w: section 4 size %d exceeds platform limit", ErrTooLarge, total)
	}

	buf := make([]byte, int(total))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(nVecs))
	binary.LittleEndian.PutUint16(buf[4:6], dim)
	buf[6] = uint8(b.cfg.QuantKind)
	buf[7] = 0
	binary.LittleEndian.PutUint32(buf[8:12], math.Float32bits(globalMin))
	binary.LittleEndian.PutUint32(buf[12:16], math.Float32bits(globalScale))
	binary.LittleEndian.PutUint32(buf[16:20], strideBytes)
	binary.LittleEndian.PutUint32(buf[20:24], metaStrideBytes)

	pos := int(vectorsSubHeaderSize)
	for _, localOrd := range b.vecToLocal {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], localOrd)
		pos += 4
	}
	pos = int(vectorsSubHeaderSize + mapBytesAligned)

	switch b.cfg.QuantKind {
	case QuantFloat32:
		for _, v := range b.vecF32Data {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(v))
			pos += 4
		}
	case QuantSQ8:
		for _, m := range b.vecSQ8Meta {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(m.minVal))
			binary.LittleEndian.PutUint32(buf[pos+4:pos+8], math.Float32bits(m.scale))
			pos += int(sq8MetaEntrySize)
		}
		copy(buf[pos:], b.vecSQ8Data)
	}
	return buf, nil
}

func (b *Builder) buildSection5(maxBytes uint64) ([]byte, uint32, error) {
	nTerms := len(b.shadowedTermDF)
	if nTerms == 0 {
		return nil, 0, nil
	}
	if uint64(nTerms) > math.MaxUint32 {
		return nil, 0, fmt.Errorf("%w: shadowed term DF count exceeds uint32", ErrTooLarge)
	}

	terms := make([]string, 0, nTerms)
	var termBytesLen uint64
	for term := range b.shadowedTermDF {
		terms = append(terms, term)
		termBytesLen += uint64(len(term))
	}
	if termBytesLen > math.MaxUint32 {
		return nil, 0, fmt.Errorf("%w: shadowed term bytes %d exceeds uint32", ErrTooLarge, termBytesLen)
	}
	slices.Sort(terms)

	total, ok := checkedMulAdd64(shadowedDFSubHeaderSize, uint64(nTerms), uint64(shadowedDFEntrySize))
	if !ok {
		return nil, 0, fmt.Errorf("%w: section 5 table size overflow", ErrTooLarge)
	}
	total, carry := bits.Add64(total, termBytesLen, 0)
	if carry != 0 || total > maxBytes {
		return nil, 0, fmt.Errorf("%w: section 5 size %d exceeds platform limit", ErrTooLarge, total)
	}

	buf := make([]byte, int(total))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(nTerms))
	binary.LittleEndian.PutUint32(buf[4:8], shadowedDFEntrySize)
	binary.LittleEndian.PutUint64(buf[8:16], termBytesLen)

	pos := int(shadowedDFSubHeaderSize)
	blobPos := pos + nTerms*int(shadowedDFEntrySize)
	var termOff uint32
	for _, term := range terms {
		tLen := uint32(len(term))
		binary.LittleEndian.PutUint32(buf[pos:pos+4], termOff)
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], tLen)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], b.shadowedTermDF[term])
		pos += int(shadowedDFEntrySize)
		copy(buf[blobPos+int(termOff):blobPos+int(termOff)+int(tLen)], term)
		termOff += tLen
	}
	return buf, uint32(nTerms), nil
}

func createExclusiveTemp(dir string) (string, *os.File, error) {
	const maxAttempts = 16
	for range maxAttempts {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", nil, fmt.Errorf("delta: generate temp suffix: %w", err)
		}
		name := ".tmp-vdelta-" + hex.EncodeToString(rnd[:])
		tmpPath := filepath.Join(dir, name)
		f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return tmpPath, f, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", nil, fmt.Errorf("delta: create temp file %q: %w", tmpPath, err)
	}
	return "", nil, fmt.Errorf("delta: create temp file in %q: exhausted unique names", dir)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
