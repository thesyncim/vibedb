package delta

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Open, OpenBytes, OpenStack, and OpenStackBytes.
type OpenOption func(*openConfig)

type openConfig struct {
	expectedSourceTag    string
	expectedBaseGen      uint64
	checkBaseGen         bool
	checkSourceTag       bool
	allowMixedSourceTags bool
	corpusio.OpenConfig
}

func resolveOpenConfig(opts []OpenOption) openConfig {
	cfg := openConfig{OpenConfig: corpusio.DefaultOpenConfig()}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithExpectedBaseGen requires every opened segment to have Header().BaseGen == gen,
// failing closed with ErrBaseGenMismatch otherwise.
func WithExpectedBaseGen(gen uint64) OpenOption {
	return func(c *openConfig) {
		c.checkBaseGen = true
		c.expectedBaseGen = gen
	}
}

// WithExpectedSourceTag requires every opened segment to have Header().SourceTag() == tag,
// failing closed with ErrSourceTagMismatch otherwise.
func WithExpectedSourceTag(tag string) OpenOption {
	return func(c *openConfig) {
		c.checkSourceTag = true
		c.expectedSourceTag = tag
	}
}

// WithPanicOnFault controls whether Open and VerifyIntegrity execute under a
// region-scoped debug.SetPanicOnFault guard converting in-region OS memory
// faults into ErrFault (default true).
func WithPanicOnFault(enable bool) OpenOption {
	return func(c *openConfig) {
		c.PanicOnFault = enable
	}
}

// WithAllowMixedSourceTags permits OpenStack and OpenStackBytes to stack
// segments with differing Header().SourceTag() values (default false, which
// enforces identical SourceTag across all segments in a stack).
func WithAllowMixedSourceTags(allow bool) OpenOption {
	return func(c *openConfig) {
		c.allowMixedSourceTags = allow
	}
}

// Segment provides concurrent, zero-allocation read-only access to a validated
// memory-mapped (or in-memory) VDELTA01 immutable delta segment.
//
// Concurrency and lifetime:
//   - Every read method pins the underlying storeio.MmapRegion via a lock-free
//     atomic reference count, so concurrent Close drains in-flight readers
//     before unmapping and post-close reads fail closed safely.
//   - Zero-copy slice helpers (DocPayloadSlice, VectorRawBytes, VectorSQ8,
//     TermEntry, ShadowedTermDFEntry) return 3-index read-only subslices
//     (cap == len) valid only while Segment remains open. Callers that may
//     close Segment concurrently must use copying variants (DocPayloadInto,
//     VectorFloat32Into) or iterate inside ForEach* / WithFaultGuard.
type Segment struct {
	region       *storeio.MmapRegion
	raw          []byte
	header       Header
	sourceTag    string
	panicOnFault bool

	// Section 1: Shadow Bitmap.
	shadowBaseCount   uint32
	extTombstoneCount uint32
	bitsetBaseWord    uint32
	bitsetWordCount   uint32
	shadowOrdsBytes   []byte
	bitsetBytes       []byte
	extTombBytes      []byte

	// Section 2: Delta Document Table.
	docTableBytes []byte
	extIndexBytes []byte
	payloadBytes  []byte

	// Section 3: Inverted Term Postings.
	termCount     uint32
	termDictBytes []byte
	termBlobBytes []byte
	postBlobBytes []byte

	// Section 4: Compact Vector Block.
	vecInfo       VectorBlockInfo
	vecToLocalRaw []byte
	vecSQ8MetaRaw []byte
	vecDataRaw    []byte

	// Section 5: Shadowed Term-DF Adjustments.
	shadowedDFCount uint32
	shadowedDFTable []byte
	shadowedDFTerms []byte
}

// Open memory-maps path read-only and strictly validates the VDELTA01 header,
// HeaderXXH64, BodyXXH64, section alignment/bounds, and every section's
// internal invariants. Fails closed with ErrCorruptDelta on any corruption.
func Open(path string, opts ...OpenOption) (*Segment, error) {
	region, err := storeio.OpenMmapReadOnly(path)
	if err != nil {
		return nil, storeErrors.MapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

// OpenBytes opens a VDELTA01 image backed by an immutable in-memory byte slice.
// The caller must keep data immutable for the lifetime of the returned Segment.
func OpenBytes(data []byte, opts ...OpenOption) (*Segment, error) {
	if uint64(len(data)) < HeaderSize {
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, len(data), HeaderSize)
	}
	region, err := storeio.NewReadOnlyRegionFromBytes(data)
	if err != nil {
		return nil, storeErrors.MapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

func openRegion(region *storeio.MmapRegion, opts ...OpenOption) (*Segment, error) {
	if region == nil || region.Closed() {
		return nil, ErrClosed
	}
	if uint64(region.Size()) < HeaderSize {
		_ = region.Close()
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, region.Size(), HeaderSize)
	}
	cfg := resolveOpenConfig(opts)

	var out *Segment
	validate := func() error {
		data := region.Bytes()
		actualSize := uint64(len(data))
		if actualSize < HeaderSize {
			return fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, actualSize, HeaderSize)
		}

		hdr, err := decodeHeaderWithLimit(data[:HeaderSize], uint64(math.MaxInt))
		if err != nil {
			return err
		}
		if hdr.FileSize != actualSize {
			return fmt.Errorf("%w: header file_size %d != actual file size %d", ErrCorruptDelta, hdr.FileSize, actualSize)
		}

		if actualSize > HeaderSize {
			_ = region.MadviseSequential()
		}
		gotBodyHash := computeBodyXXH64(data[HeaderSize:actualSize])
		if gotBodyHash != hdr.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotBodyHash, hdr.BodyXXH64)
		}

		// Verify all inter-section and trailing 64-byte alignment padding is zero.
		cursor := HeaderSize
		for i := 0; i < SectionCount; i++ {
			sec := hdr.Sections[i]
			if sec.Length == 0 {
				continue
			}
			if sec.Offset > cursor {
				if !corpusio.IsAllZero(data[int(cursor):int(sec.Offset)]) {
					return fmt.Errorf("%w: non-zero padding before section %d", ErrCorruptDelta, i)
				}
			}
			cursor = sec.Offset + sec.Length
		}
		if actualSize > cursor {
			if !corpusio.IsAllZero(data[int(cursor):int(actualSize)]) {
				return fmt.Errorf("%w: non-zero trailing file padding", ErrCorruptDelta)
			}
		}

		if cfg.checkBaseGen && hdr.BaseGen != cfg.expectedBaseGen {
			return fmt.Errorf("%w: got %d, want %d", ErrBaseGenMismatch, hdr.BaseGen, cfg.expectedBaseGen)
		}
		sourceTag := hdr.SourceTag()
		if cfg.checkSourceTag && sourceTag != cfg.expectedSourceTag {
			return fmt.Errorf("%w: got %q, want %q", ErrSourceTagMismatch, sourceTag, cfg.expectedSourceTag)
		}

		seg := &Segment{
			region:       region,
			raw:          data[:actualSize:actualSize],
			header:       hdr,
			sourceTag:    sourceTag,
			panicOnFault: cfg.PanicOnFault,
		}

		// Validate Section 1: Shadow Bitmap.
		if err := seg.parseSection1(sectionSlice(data, hdr.Sections[SectionShadowBitmap])); err != nil {
			return err
		}
		// Validate Section 2: Delta Document Table.
		vecDocCount, err := seg.parseSection2(sectionSlice(data, hdr.Sections[SectionDocs]))
		if err != nil {
			return err
		}
		// Validate Section 3: Inverted Term Postings.
		if err := seg.parseSection3(sectionSlice(data, hdr.Sections[SectionPostings])); err != nil {
			return err
		}
		// Validate Section 4: Compact Vector Block.
		if err := seg.parseSection4(sectionSlice(data, hdr.Sections[SectionVectors]), vecDocCount); err != nil {
			return err
		}
		// Validate Section 5: Shadowed Term-DF Adjustments.
		if err := seg.parseSection5(sectionSlice(data, hdr.Sections[SectionShadowedDF])); err != nil {
			return err
		}

		out = seg
		return nil
	}

	err := storeErrors.WithRegion(region, cfg.PanicOnFault, validate)
	if err != nil {
		_ = region.Close()
		return nil, err
	}
	if out.header.FileSize > HeaderSize {
		_ = region.MadviseRandom()
	}
	return out, nil
}

// Close marks s closed, waits for any in-flight pinned readers to finish, and
// unmaps the backing region. Close is idempotent and concurrency-safe.
func (s *Segment) Close() error {
	if s == nil || s.region == nil {
		return nil
	}
	return s.region.Close()
}

// Closed reports whether s is nil or has been closed.
func (s *Segment) Closed() bool {
	return s == nil || s.region == nil || s.region.Closed()
}

// Header returns a copy of the validated VDELTA01 header.
func (s *Segment) Header() Header {
	if s == nil {
		return Header{}
	}
	return s.header
}

// BaseGen returns the base corpus generation recorded in the header.
func (s *Segment) BaseGen() uint64 {
	if s == nil {
		return 0
	}
	return s.header.BaseGen
}

// DeltaSeq returns the delta sequence number recorded in the header.
func (s *Segment) DeltaSeq() uint64 {
	if s == nil {
		return 0
	}
	return s.header.DeltaSeq
}

// SourceTag returns the logical source tag recorded in the header.
func (s *Segment) SourceTag() string {
	if s == nil {
		return ""
	}
	return s.sourceTag
}

// MinOrdinal returns the minimum global ordinal recorded in the header.
func (s *Segment) MinOrdinal() uint32 {
	if s == nil {
		return 0
	}
	return s.header.MinOrdinal
}

// DocCount returns the number of documents in Section 2.
func (s *Segment) DocCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.DocCount
}

// TombstoneCount returns the total number of tombstones in Section 1.
func (s *Segment) TombstoneCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.TombstoneCount
}

// ShadowedBaseCount returns the number of shadowed base ordinals in Section 1.
func (s *Segment) ShadowedBaseCount() uint32 {
	if s == nil {
		return 0
	}
	return s.shadowBaseCount
}

// TombstonedExternalIDCount returns the number of tombstoned external IDs in Section 1.
func (s *Segment) TombstonedExternalIDCount() uint32 {
	if s == nil {
		return 0
	}
	return s.extTombstoneCount
}

// TotalTokens returns the sum of TokenCount across all documents in Section 2.
func (s *Segment) TotalTokens() uint64 {
	if s == nil {
		return 0
	}
	return s.header.TotalTokens
}

// TermCount returns the number of unique terms in Section 3.
func (s *Segment) TermCount() uint32 {
	if s == nil {
		return 0
	}
	return s.termCount
}

// ShadowedTermDFCount returns the number of unique terms in Section 5.
func (s *Segment) ShadowedTermDFCount() uint32 {
	if s == nil {
		return 0
	}
	return s.shadowedDFCount
}

// VectorCount returns the number of vectors in Section 4.
func (s *Segment) VectorCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.VectorCount
}

// VectorBlockInfo returns Section 4's vector geometry and quantization header.
func (s *Segment) VectorBlockInfo() VectorBlockInfo {
	if s == nil {
		return VectorBlockInfo{}
	}
	return s.vecInfo
}

// VerifyIntegrity recomputes HeaderXXH64 and BodyXXH64 over the mapped file
// under the configured fault guard.
func (s *Segment) VerifyIntegrity() error {
	return s.runGuarded(func() error {
		gotHdr := computeHeaderXXH64(s.raw[:HeaderSize])
		if gotHdr != s.header.HeaderXXH64 {
			return fmt.Errorf("%w: %w: header xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotHdr, s.header.HeaderXXH64)
		}
		gotBody := computeBodyXXH64(s.raw[HeaderSize:])
		if gotBody != s.header.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotBody, s.header.BodyXXH64)
		}
		return nil
	})
}

// WithFaultGuard pins s and executes fn under a region-scoped
// debug.SetPanicOnFault(true) guard, converting any memory fault strictly
// inside s's mapped range into ErrFault. Callers must not call Close
// synchronously inside fn.
func (s *Segment) WithFaultGuard(fn func() error) error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	if fn == nil {
		if s.region.Closed() {
			return ErrClosed
		}
		return nil
	}
	return storeErrors.MapStoreIOErr(storeio.WithPanicOnFaultRegion(s.region, fn))
}

func (s *Segment) runGuarded(fn func() error) error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	return storeErrors.WithRegion(s.region, s.panicOnFault, fn)
}

// IsShadowed reports whether baseOrdinal is shadowed in Section 1.
// Runs in O(1) with 0 allocs/op using the inline packed bitset (falling back to
// O(log N) 0-alloc binary search only for extreme sparse spans > 67M ordinals).
func (s *Segment) IsShadowed(baseOrdinal uint32) bool {
	if s == nil || s.region == nil || s.shadowBaseCount == 0 {
		return false
	}
	if !s.region.Pin() {
		return false
	}
	defer s.region.Unpin()
	return s.isShadowedPinned(baseOrdinal)
}

func (s *Segment) isShadowedPinned(baseOrdinal uint32) bool {
	if s.bitsetWordCount > 0 {
		w := baseOrdinal >> 6
		if w < s.bitsetBaseWord {
			return false
		}
		idx := w - s.bitsetBaseWord
		if idx >= s.bitsetWordCount {
			return false
		}
		off := int(idx) * 8
		word := binary.LittleEndian.Uint64(s.bitsetBytes[off : off+8])
		return (word & (uint64(1) << (baseOrdinal & 63))) != 0
	}
	// Sparse fallback: binary search on sorted uint32 ordinals.
	lo, hi := uint32(0), s.shadowBaseCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * 4
		v := binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4])
		if v < baseOrdinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.shadowBaseCount {
		return false
	}
	off := int(lo) * 4
	return binary.LittleEndian.Uint32(s.shadowOrdsBytes[off:off+4]) == baseOrdinal
}

// IsExternalIDShadowed reports whether extHash appears in Section 1's sorted
// TombstonedExternalIDs table. Zero allocations.
func (s *Segment) IsExternalIDShadowed(extHash uint64) bool {
	if s == nil || s.region == nil || s.extTombstoneCount == 0 {
		return false
	}
	if !s.region.Pin() {
		return false
	}
	defer s.region.Unpin()
	return s.isExternalIDShadowedPinned(extHash)
}

func (s *Segment) isExternalIDShadowedPinned(extHash uint64) bool {
	lo, hi := uint32(0), s.extTombstoneCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * 8
		v := binary.LittleEndian.Uint64(s.extTombBytes[off : off+8])
		if v < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.extTombstoneCount {
		return false
	}
	off := int(lo) * 8
	return binary.LittleEndian.Uint64(s.extTombBytes[off:off+8]) == extHash
}

// ShadowedBaseOrdinalAt returns the idx-th sorted shadowed base ordinal. Zero allocations.
func (s *Segment) ShadowedBaseOrdinalAt(idx uint32) (uint32, bool) {
	if s == nil || s.region == nil || idx >= s.shadowBaseCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * 4
	return binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4]), true
}

// TombstonedExternalIDAt returns the idx-th sorted tombstoned external ID. Zero allocations.
func (s *Segment) TombstonedExternalIDAt(idx uint32) (uint64, bool) {
	if s == nil || s.region == nil || idx >= s.extTombstoneCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * 8
	return binary.LittleEndian.Uint64(s.extTombBytes[off : off+8]), true
}

// ForEachShadowedBaseOrdinal iterates all shadowed base ordinals in strictly
// increasing order until exhausted or fn returns false. Callers must not
// invoke Close synchronously inside fn (doing so deadlocks waiting for the
// active reader pin to drain). Zero allocations.
func (s *Segment) ForEachShadowedBaseOrdinal(fn func(baseOrd uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.shadowBaseCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.shadowBaseCount; i++ {
		off := int(i) * 4
		if !fn(binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4])) {
			return
		}
	}
}

// ForEachTombstonedExternalID iterates all tombstoned external IDs in strictly
// increasing order until exhausted or fn returns false. Callers must not
// invoke Close synchronously inside fn (doing so deadlocks waiting for the
// active reader pin to drain). Zero allocations.
func (s *Segment) ForEachTombstonedExternalID(fn func(extHash uint64) bool) {
	if fn == nil || s == nil || s.region == nil || s.extTombstoneCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.extTombstoneCount; i++ {
		off := int(i) * 8
		if !fn(binary.LittleEndian.Uint64(s.extTombBytes[off : off+8])) {
			return
		}
	}
}

// Doc returns the DeltaDoc record at localOrd in [0, DocCount()). Zero allocations.
func (s *Segment) Doc(localOrd uint32) (DeltaDoc, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return DeltaDoc{}, false
	}
	if !s.region.Pin() {
		return DeltaDoc{}, false
	}
	defer s.region.Unpin()
	return s.docPinned(localOrd), true
}

func (s *Segment) docPinned(localOrd uint32) DeltaDoc {
	off := int(localOrd) * int(DeltaDocRecordSize)
	d, _ := decodeDeltaDocRaw(s.docTableBytes[off : off+int(DeltaDocRecordSize)])
	return d
}

// LookupExternalID binary-searches Section 2's ExternalID index and returns the
// matching dense localOrd. Zero allocations.
func (s *Segment) LookupExternalID(extHash uint64) (localOrd uint32, found bool) {
	if s == nil || s.region == nil || s.header.DocCount == 0 {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	return s.lookupExternalIDPinned(extHash)
}

func (s *Segment) lookupExternalIDPinned(extHash uint64) (uint32, bool) {
	n := s.header.DocCount
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(extIndexEntrySize)
		v := binary.LittleEndian.Uint64(s.extIndexBytes[off : off+8])
		if v < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo) * int(extIndexEntrySize)
	if binary.LittleEndian.Uint64(s.extIndexBytes[off:off+8]) != extHash {
		return 0, false
	}
	return binary.LittleEndian.Uint32(s.extIndexBytes[off+8 : off+12]), true
}

// DocPayloadInto copies the opaque payload bytes of localOrd into dst (reusing
// dst's backing array with 0 allocs/op whenever cap(dst) >= PayloadLen) and
// returns the populated slice. Returns (nil, false) if s is closed or localOrd
// is out of bounds.
func (s *Segment) DocPayloadInto(localOrd uint32, dst []byte) ([]byte, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.docPayloadIntoPinned(localOrd, dst), true
}

func (s *Segment) docPayloadIntoPinned(localOrd uint32, dst []byte) []byte {
	off := int(localOrd) * int(DeltaDocRecordSize)
	pLen := int(binary.LittleEndian.Uint32(s.docTableBytes[off+20 : off+24]))
	if pLen == 0 {
		return dst[:0]
	}
	pOff := int(binary.LittleEndian.Uint64(s.docTableBytes[off+24 : off+32]))
	var out []byte
	if cap(dst) >= pLen {
		out = dst[:pLen]
	} else {
		out = make([]byte, pLen)
	}
	copy(out, s.payloadBytes[pOff:pOff+pLen])
	return out
}

// DocPayloadSlice returns a zero-copy, read-only 3-index subslice (cap == len)
// of localOrd's opaque payload bytes. Valid only while s remains open. Zero allocations.
func (s *Segment) DocPayloadSlice(localOrd uint32) ([]byte, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.docPayloadSlicePinned(localOrd), true
}

func (s *Segment) docPayloadSlicePinned(localOrd uint32) []byte {
	off := int(localOrd) * int(DeltaDocRecordSize)
	pLen := int(binary.LittleEndian.Uint32(s.docTableBytes[off+20 : off+24]))
	if pLen == 0 {
		return nil
	}
	pOff := int(binary.LittleEndian.Uint64(s.docTableBytes[off+24 : off+32]))
	pEnd := pOff + pLen
	return s.payloadBytes[pOff:pEnd:pEnd]
}

// VectorOwnerLocalOrd returns the localOrd in Section 2 that owns vector vecIdx.
// Zero allocations.
func (s *Segment) VectorOwnerLocalOrd(vecIdx uint32) (uint32, bool) {
	if s == nil || s.region == nil || vecIdx >= s.vecInfo.VectorCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(vecIdx) * 4
	return binary.LittleEndian.Uint32(s.vecToLocalRaw[off : off+4]), true
}

// VectorRawBytes returns a zero-copy 3-index read-only subslice of the raw
// encoded vector bytes at vecIdx (VectorDim*4 bytes for QuantFloat32, or
// VectorDim bytes for QuantSQ8). Valid only while s remains open. Zero allocations.
func (s *Segment) VectorRawBytes(vecIdx uint32) ([]byte, bool) {
	if s == nil || s.region == nil || vecIdx >= s.vecInfo.VectorCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	stride := int(s.vecInfo.StrideBytes)
	off := int(vecIdx) * stride
	end := off + stride
	return s.vecDataRaw[off:end:end], true
}

// VectorSQ8 returns the zero-copy 3-index unsigned 8-bit quantized code slice
// and per-vector affine parameters (minVal, scale) for vecIdx in a QuantSQ8
// block. Reconstructs coordinates identically across architectures as
// float32(float64(minVal) + float64(scale)*float64(codes[j])).
// Valid only while s remains open. Zero allocations.
func (s *Segment) VectorSQ8(vecIdx uint32) (codes []uint8, minVal, scale float32, ok bool) {
	if s == nil || s.region == nil || !s.region.Pin() {
		return nil, 0, 0, false
	}
	defer s.region.Unpin()
	return s.vectorSQ8Pinned(vecIdx)
}

func (s *Segment) vectorSQ8Pinned(vecIdx uint32) (codes []uint8, minVal, scale float32, ok bool) {
	if s.vecInfo.QuantKind != QuantSQ8 || vecIdx >= s.vecInfo.VectorCount {
		return nil, 0, 0, false
	}
	mOff := int(vecIdx) * int(sq8MetaEntrySize)
	minVal = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4]))
	scale = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8]))
	stride := int(s.vecInfo.StrideBytes)
	dOff := int(vecIdx) * stride
	dEnd := dOff + stride
	return s.vecDataRaw[dOff:dEnd:dEnd], minVal, scale, true
}

// VectorFloat32Into decodes (for QuantFloat32) or dequantizes (for QuantSQ8)
// vector vecIdx into dst, reusing dst's backing array with 0 allocs/op whenever
// cap(dst) >= VectorDim.
func (s *Segment) VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool) {
	if s == nil || s.region == nil || !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.vectorFloat32IntoPinned(vecIdx, dst)
}

func (s *Segment) vectorFloat32IntoPinned(vecIdx uint32, dst []float32) ([]float32, bool) {
	if vecIdx >= s.vecInfo.VectorCount {
		return nil, false
	}
	dim := int(s.vecInfo.VectorDim)
	var out []float32
	if cap(dst) >= dim {
		out = dst[:dim]
	} else {
		out = make([]float32, dim)
	}

	switch s.vecInfo.QuantKind {
	case QuantFloat32:
		off := int(vecIdx) * int(s.vecInfo.StrideBytes)
		raw := s.vecDataRaw[off : off+dim*4]
		for i := 0; i < dim; i++ {
			out[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4 : i*4+4]))
		}
		return out, true
	case QuantSQ8:
		mOff := int(vecIdx) * int(sq8MetaEntrySize)
		min64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4])))
		scale64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8])))
		dOff := int(vecIdx) * dim
		codes := s.vecDataRaw[dOff : dOff+dim]
		for i := 0; i < dim; i++ {
			out[i] = float32(min64 + scale64*float64(codes[i]))
		}
		return out, true
	default:
		return nil, false
	}
}
