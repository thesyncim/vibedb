package delta

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"unicode/utf8"

	"github.com/cespare/xxhash/v2"
)

// VDELTA01 binary format constants.
const (
	// Magic identifies the VDELTA01 immutable incremental delta segment format.
	Magic = "VDELTA01"

	// FormatVersion is the only VDELTA01 binary version produced and accepted.
	FormatVersion uint32 = 1

	// AlignBytes is the 64-byte alignment boundary for the header, every
	// non-empty section offset, and total file size.
	AlignBytes uint64 = 64

	// HeaderSize is the exact serialized byte size of the VDELTA01 header
	// (4 * 64 bytes).
	HeaderSize uint64 = 256

	// MaxSourceTagBytes is the maximum UTF-8 byte length of Header.SourceTag.
	MaxSourceTagBytes = 64

	// SectionCount is the fixed number of section table slots in VDELTA01.
	SectionCount = 5

	// Section indices inside Header.Sections.
	SectionShadowBitmap = 0
	SectionDocs         = 1
	SectionPostings     = 2
	SectionVectors      = 3
	SectionShadowedDF   = 4

	// Sub-header and fixed record sizes.
	shadowSubHeaderSize     uint64 = 32
	docsSubHeaderSize       uint64 = 32
	DeltaDocRecordSize      uint32 = 40
	extIndexEntrySize       uint64 = 16
	postingsSubHeaderSize   uint64 = 32
	termDictEntrySize       uint32 = 24
	vectorsSubHeaderSize    uint64 = 32
	sq8MetaEntrySize        uint32 = 8
	shadowedDFSubHeaderSize uint64 = 32
	shadowedDFEntrySize     uint32 = 12

	// maxDenseBitsetWords caps the inline packed bitset at 1<<20 uint64 words
	// (8 MiB, covering an ordinal span of 67,108,864). Extreme sparse spans
	// beyond this cap omit the packed bitset and fall back to O(log N) binary
	// search on the exact sorted ordinal list without risking OOM.
	maxDenseBitsetWords uint64 = 1 << 20

	headerBodyHashOff = 72
	headerHashOff     = 80
	headerHashEnd     = 88
	headerSourceOff   = 88
	headerSectionsOff = 160
)

// Header flag bits stored in Header.Flags.
const (
	FlagHasShadowBitmap uint32 = 1 << 0
	FlagHasDocs         uint32 = 1 << 1
	FlagHasPostings     uint32 = 1 << 2
	FlagHasVectors      uint32 = 1 << 3
	FlagHasShadowedDF   uint32 = 1 << 4

	knownHeaderFlags uint32 = FlagHasShadowBitmap | FlagHasDocs | FlagHasPostings | FlagHasVectors | FlagHasShadowedDF
)

var magicBytes = [8]byte{'V', 'D', 'E', 'L', 'T', 'A', '0', '1'}

// QuantKind selects the on-disk encoding of Section 4 (Compact Vector Block).
type QuantKind uint8

const (
	// QuantNone disables Section 4 vector storage.
	QuantNone QuantKind = 0
	// QuantFloat32 stores raw little-endian IEEE-754 float32 coordinates.
	QuantFloat32 QuantKind = 1
	// QuantSQ8 stores unsigned 8-bit affine quantized codes in [0, 255] with
	// per-vector (minVal, scale) float32 metadata reconstructed identically
	// across architectures as float32(float64(minVal) + float64(scale)*float64(code[j])).
	QuantSQ8 QuantKind = 2
)

// String returns a human-readable name for q.
func (q QuantKind) String() string {
	switch q {
	case QuantNone:
		return "none"
	case QuantFloat32:
		return "float32"
	case QuantSQ8:
		return "sq8"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(q))
	}
}

// Valid reports whether q is a defined QuantKind value.
func (q QuantKind) Valid() bool {
	return q == QuantNone || q == QuantFloat32 || q == QuantSQ8
}

// SectionDesc locates one VDELTA01 section inside the file.
// Empty sections must encode Offset == 0 and Length == 0.
// Non-empty sections must be 64-byte aligned, strictly ordered, and non-overlapping.
type SectionDesc struct {
	Offset uint64
	Length uint64
}

// Header describes the fixed 256-byte little-endian VDELTA01 file header at offset 0.
//
// Binary layout (256 bytes, 64-byte aligned, little-endian):
//
//	[0..8)     Magic           [8]byte        "VDELTA01"
//	[8..12)    Version         uint32         1
//	[12..16)   Flags           uint32         section presence flags
//	[16..24)   BaseGen         uint64         base corpus generation
//	[24..32)   DeltaSeq        uint64         strictly monotonic sequence number
//	[32..36)   MinOrdinal      uint32         minimum global ordinal in this delta
//	[36..40)   DocCount        uint32         number of delta documents in Section 2
//	[40..44)   TombstoneCount  uint32         total tombstones in Section 1 (base + external IDs)
//	[44..48)   VectorCount     uint32         number of vectors in Section 4 (<= DocCount)
//	[48..50)   VectorDim       uint16         fixed vector dimension (0 if QuantNone)
//	[50..51)   QuantKind       uint8          QuantNone | QuantFloat32 | QuantSQ8
//	[51..52)   SourceTagLen    uint8          UTF-8 byte length of SourceTag (0..64)
//	[52..56)   Reserved0       uint32         must be 0
//	[56..64)   TotalTokens     uint64         sum of TokenCount across all delta documents
//	[64..72)   FileSize        uint64         exact total file size in bytes (64-byte aligned)
//	[72..80)   BodyXXH64       uint64         XXH64 over body bytes [HeaderSize..FileSize)
//	[80..88)   HeaderXXH64     uint64         XXH64 over header [0..HeaderSize) with [80..88) zeroed
//	[88..152)  SourceTagBytes  [64]byte       UTF-8 SourceTag [:SourceTagLen], trailing bytes zero
//	[152..160) Reserved1       [8]byte        must be 0
//	[160..240) Sections        [5]SectionDesc 5 * (Offset uint64, Length uint64)
//	[240..256) Reserved2       [16]byte       must be 0
type Header struct {
	Magic          [8]byte
	Version        uint32
	Flags          uint32
	BaseGen        uint64
	DeltaSeq       uint64
	MinOrdinal     uint32
	DocCount       uint32
	TombstoneCount uint32
	VectorCount    uint32
	VectorDim      uint16
	QuantKind      QuantKind
	SourceTagLen   uint8
	Reserved0      uint32
	TotalTokens    uint64
	FileSize       uint64
	BodyXXH64      uint64
	HeaderXXH64    uint64
	SourceTagBytes [MaxSourceTagBytes]byte
	Reserved1      [8]byte
	Sections       [SectionCount]SectionDesc
	Reserved2      [16]byte
}

// SourceTag returns the validated UTF-8 source tag stored in h.
func (h Header) SourceTag() string {
	n := int(h.SourceTagLen)
	if n > MaxSourceTagBytes {
		n = MaxSourceTagBytes
	}
	return string(h.SourceTagBytes[:n])
}

// DeltaDoc describes one fixed-width document record in Section 2.
type DeltaDoc struct {
	ExternalID    uint64
	GlobalOrdinal uint32
	Flags         uint32
	TokenCount    uint32
	PayloadOffset uint64
	PayloadLen    uint32
	VectorIndex   int32
}

// VectorBlockInfo summarizes Section 4's vector block geometry and global SQ8
// summary parameters.
type VectorBlockInfo struct {
	VectorCount     uint32
	VectorDim       uint16
	QuantKind       QuantKind
	GlobalMin       float32
	GlobalScale     float32
	StrideBytes     uint32
	MetaStrideBytes uint32
}

// align64 rounds n up to the next multiple of 64, returning false on uint64 overflow.
func align64(n uint64) (uint64, bool) {
	rem := n & (AlignBytes - 1)
	if rem == 0 {
		return n, true
	}
	add := AlignBytes - rem
	if n > math.MaxUint64-add {
		return 0, false
	}
	return n + add, true
}

// align8 rounds n up to the next multiple of 8, returning false on uint64 overflow.
func align8(n uint64) (uint64, bool) {
	rem := n & 7
	if rem == 0 {
		return n, true
	}
	add := 8 - rem
	if n > math.MaxUint64-add {
		return 0, false
	}
	return n + add, true
}

func validateSourceTag(tag string, sentinel error) error {
	if len(tag) > MaxSourceTagBytes {
		return fmt.Errorf("%w: source_tag length %d exceeds max %d", sentinel, len(tag), MaxSourceTagBytes)
	}
	if !utf8.ValidString(tag) {
		return fmt.Errorf("%w: source_tag contains invalid UTF-8", sentinel)
	}
	for i := 0; i < len(tag); i++ {
		if tag[i] < 0x20 || tag[i] == 0x7f {
			return fmt.Errorf("%w: source_tag contains control character 0x%02x", sentinel, tag[i])
		}
	}
	return nil
}

func validateVectorConfig(dim uint16, quant QuantKind, sentinel error) error {
	if !quant.Valid() {
		return fmt.Errorf("%w: unknown quant kind %d", sentinel, quant)
	}
	if quant == QuantNone {
		if dim != 0 {
			return fmt.Errorf("%w: non-zero vector dim %d with QuantNone", sentinel, dim)
		}
		return nil
	}
	if dim == 0 {
		return fmt.Errorf("%w: vector dim must be > 0 for quant kind %s", sentinel, quant)
	}
	return nil
}

// encodeHeaderUnchecked writes h into dst[:HeaderSize] in deterministic
// little-endian order without validating fields.
func encodeHeaderUnchecked(dst []byte, h Header) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.Flags)
	binary.LittleEndian.PutUint64(dst[16:24], h.BaseGen)
	binary.LittleEndian.PutUint64(dst[24:32], h.DeltaSeq)
	binary.LittleEndian.PutUint32(dst[32:36], h.MinOrdinal)
	binary.LittleEndian.PutUint32(dst[36:40], h.DocCount)
	binary.LittleEndian.PutUint32(dst[40:44], h.TombstoneCount)
	binary.LittleEndian.PutUint32(dst[44:48], h.VectorCount)
	binary.LittleEndian.PutUint16(dst[48:50], h.VectorDim)
	dst[50] = uint8(h.QuantKind)
	dst[51] = h.SourceTagLen
	binary.LittleEndian.PutUint32(dst[52:56], h.Reserved0)
	binary.LittleEndian.PutUint64(dst[56:64], h.TotalTokens)
	binary.LittleEndian.PutUint64(dst[64:72], h.FileSize)
	binary.LittleEndian.PutUint64(dst[72:80], h.BodyXXH64)
	binary.LittleEndian.PutUint64(dst[80:88], h.HeaderXXH64)
	copy(dst[88:152], h.SourceTagBytes[:])
	copy(dst[152:160], h.Reserved1[:])
	for i := 0; i < SectionCount; i++ {
		off := headerSectionsOff + i*16
		binary.LittleEndian.PutUint64(dst[off:off+8], h.Sections[i].Offset)
		binary.LittleEndian.PutUint64(dst[off+8:off+16], h.Sections[i].Length)
	}
	copy(dst[240:256], h.Reserved2[:])
}

func decodeHeaderRaw(src []byte) Header {
	var h Header
	copy(h.Magic[:], src[0:8])
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	h.Flags = binary.LittleEndian.Uint32(src[12:16])
	h.BaseGen = binary.LittleEndian.Uint64(src[16:24])
	h.DeltaSeq = binary.LittleEndian.Uint64(src[24:32])
	h.MinOrdinal = binary.LittleEndian.Uint32(src[32:36])
	h.DocCount = binary.LittleEndian.Uint32(src[36:40])
	h.TombstoneCount = binary.LittleEndian.Uint32(src[40:44])
	h.VectorCount = binary.LittleEndian.Uint32(src[44:48])
	h.VectorDim = binary.LittleEndian.Uint16(src[48:50])
	h.QuantKind = QuantKind(src[50])
	h.SourceTagLen = src[51]
	h.Reserved0 = binary.LittleEndian.Uint32(src[52:56])
	h.TotalTokens = binary.LittleEndian.Uint64(src[56:64])
	h.FileSize = binary.LittleEndian.Uint64(src[64:72])
	h.BodyXXH64 = binary.LittleEndian.Uint64(src[72:80])
	h.HeaderXXH64 = binary.LittleEndian.Uint64(src[80:88])
	copy(h.SourceTagBytes[:], src[88:152])
	copy(h.Reserved1[:], src[152:160])
	for i := 0; i < SectionCount; i++ {
		off := headerSectionsOff + i*16
		h.Sections[i].Offset = binary.LittleEndian.Uint64(src[off : off+8])
		h.Sections[i].Length = binary.LittleEndian.Uint64(src[off+8 : off+16])
	}
	copy(h.Reserved2[:], src[240:256])
	return h
}

func computeHeaderXXH64(hdrBytes []byte) uint64 {
	var buf [HeaderSize]byte
	copy(buf[:], hdrBytes[:HeaderSize])
	clear(buf[headerHashOff:headerHashEnd])
	return xxhash.Sum64(buf[:])
}

func computeBodyXXH64(body []byte) uint64 {
	return xxhash.Sum64(body)
}

// DecodeHeader decodes and strictly validates a 256-byte VDELTA01 header from
// src, including Magic, Version, Flags, reserved zero bytes, SourceTag hygiene,
// HeaderXXH64 integrity, section alignment/ordering/non-overlap, and platform
// size limits.
func DecodeHeader(src []byte) (Header, error) {
	return decodeHeaderWithLimit(src, uint64(math.MaxInt))
}

func decodeHeaderWithLimit(src []byte, maxBytes uint64) (Header, error) {
	if uint64(len(src)) < HeaderSize {
		return Header{}, fmt.Errorf("%w: header length %d smaller than %d", ErrCorruptDelta, len(src), HeaderSize)
	}
	h := decodeHeaderRaw(src[:HeaderSize])
	// Verify magic, format version, and HeaderXXH64 BEFORE inspecting any
	// unauthenticated size or section fields so bit-flips in FileSize fail as
	// ErrCorruptDelta (ErrChecksumMismatch) rather than bare ErrTooLarge.
	if h.Magic != magicBytes {
		return Header{}, fmt.Errorf("%w: %w: got %q, want %q", ErrCorruptDelta, ErrBadMagic, h.Magic, Magic)
	}
	if h.Version != FormatVersion {
		return Header{}, fmt.Errorf("%w: %w: got %d, want %d", ErrCorruptDelta, ErrUnsupportedVersion, h.Version, FormatVersion)
	}
	gotHash := computeHeaderXXH64(src[:HeaderSize])
	if gotHash != h.HeaderXXH64 {
		return Header{}, fmt.Errorf("%w: %w: header xxh64 got 0x%016x, want 0x%016x",
			ErrCorruptDelta, ErrChecksumMismatch, gotHash, h.HeaderXXH64)
	}
	if err := validateHeaderFields(h, maxBytes); err != nil {
		return Header{}, err
	}
	return h, nil
}

func validateHeaderFields(h Header, maxBytes uint64) error {
	if h.Magic != magicBytes {
		return fmt.Errorf("%w: %w: got %q, want %q", ErrCorruptDelta, ErrBadMagic, h.Magic, Magic)
	}
	if h.Version != FormatVersion {
		return fmt.Errorf("%w: %w: got %d, want %d", ErrCorruptDelta, ErrUnsupportedVersion, h.Version, FormatVersion)
	}
	if h.Flags&^knownHeaderFlags != 0 {
		return fmt.Errorf("%w: unknown header flags 0x%x", ErrCorruptDelta, h.Flags)
	}
	if h.Reserved0 != 0 || h.Reserved1 != ([8]byte{}) || h.Reserved2 != ([16]byte{}) {
		return fmt.Errorf("%w: non-zero reserved header bytes", ErrCorruptDelta)
	}
	if int(h.SourceTagLen) > MaxSourceTagBytes {
		return fmt.Errorf("%w: source_tag_len %d exceeds %d", ErrCorruptDelta, h.SourceTagLen, MaxSourceTagBytes)
	}
	for i := int(h.SourceTagLen); i < MaxSourceTagBytes; i++ {
		if h.SourceTagBytes[i] != 0 {
			return fmt.Errorf("%w: non-zero trailing source_tag padding at byte %d", ErrCorruptDelta, i)
		}
	}
	if err := validateSourceTag(string(h.SourceTagBytes[:h.SourceTagLen]), ErrCorruptDelta); err != nil {
		return err
	}
	if err := validateVectorConfig(h.VectorDim, h.QuantKind, ErrCorruptDelta); err != nil {
		return err
	}
	if h.VectorCount > h.DocCount {
		return fmt.Errorf("%w: vector_count %d exceeds doc_count %d", ErrCorruptDelta, h.VectorCount, h.DocCount)
	}
	if h.QuantKind == QuantNone && h.VectorCount != 0 {
		return fmt.Errorf("%w: non-zero vector_count %d with QuantNone", ErrCorruptDelta, h.VectorCount)
	}
	if h.DocCount == 0 && h.TotalTokens != 0 {
		return fmt.Errorf("%w: non-zero total_tokens %d with zero doc_count", ErrCorruptDelta, h.TotalTokens)
	}
	if h.FileSize < HeaderSize {
		return fmt.Errorf("%w: file_size %d smaller than header size %d", ErrCorruptDelta, h.FileSize, HeaderSize)
	}
	if h.FileSize%AlignBytes != 0 {
		return fmt.Errorf("%w: file_size %d is not %d-byte aligned", ErrCorruptDelta, h.FileSize, AlignBytes)
	}
	if h.FileSize > maxBytes {
		return fmt.Errorf("%w: file_size %d exceeds platform limit %d", ErrTooLarge, h.FileSize, maxBytes)
	}

	// Validate section descriptors: alignment, strict monotonic non-overlap,
	// presence flags, count coupling, and canonical file size.
	var wantFlags uint32
	cursor := HeaderSize
	for i := 0; i < SectionCount; i++ {
		sec := h.Sections[i]
		if sec.Length == 0 {
			if sec.Offset != 0 {
				return fmt.Errorf("%w: empty section %d has non-zero offset %d", ErrCorruptDelta, i, sec.Offset)
			}
			continue
		}
		wantFlags |= uint32(1) << i
		if sec.Offset < HeaderSize {
			return fmt.Errorf("%w: section %d offset %d inside header", ErrCorruptDelta, i, sec.Offset)
		}
		if sec.Offset%AlignBytes != 0 {
			return fmt.Errorf("%w: section %d offset %d not %d-byte aligned", ErrCorruptDelta, i, sec.Offset, AlignBytes)
		}
		alignedCursor, ok := align64(cursor)
		if !ok {
			return fmt.Errorf("%w: section %d cursor alignment overflow", ErrCorruptDelta, i)
		}
		if sec.Offset != alignedCursor {
			return fmt.Errorf("%w: section %d offset %d != canonical aligned offset %d", ErrCorruptDelta, i, sec.Offset, alignedCursor)
		}
		end, carry := bits.Add64(sec.Offset, sec.Length, 0)
		if carry != 0 || end > h.FileSize {
			return fmt.Errorf("%w: section %d [%d, +%d) exceeds file_size %d", ErrCorruptDelta, i, sec.Offset, sec.Length, h.FileSize)
		}
		cursor = end
	}
	expectedFileSize, ok := align64(cursor)
	if !ok || expectedFileSize != h.FileSize {
		return fmt.Errorf("%w: file_size %d != canonical aligned end %d", ErrCorruptDelta, h.FileSize, expectedFileSize)
	}
	if h.Flags != wantFlags {
		return fmt.Errorf("%w: header flags 0x%x != section presence mask 0x%x", ErrCorruptDelta, h.Flags, wantFlags)
	}

	// Cross-check header counts against section presence.
	if (h.TombstoneCount > 0) != (h.Sections[SectionShadowBitmap].Length > 0) {
		return fmt.Errorf("%w: tombstone_count %d inconsistent with shadow bitmap section presence", ErrCorruptDelta, h.TombstoneCount)
	}
	if (h.DocCount > 0) != (h.Sections[SectionDocs].Length > 0) {
		return fmt.Errorf("%w: doc_count %d inconsistent with docs section presence", ErrCorruptDelta, h.DocCount)
	}
	if h.DocCount == 0 && h.Sections[SectionPostings].Length > 0 {
		return fmt.Errorf("%w: postings section present with zero doc_count", ErrCorruptDelta)
	}
	if (h.VectorCount > 0) != (h.Sections[SectionVectors].Length > 0) {
		return fmt.Errorf("%w: vector_count %d inconsistent with vectors section presence", ErrCorruptDelta, h.VectorCount)
	}
	return nil
}

func isAllZero(b []byte) bool {
	i := 0
	n := len(b)
	for ; i+32 <= n; i += 32 {
		w := (*[32]byte)(b[i : i+32])
		if binary.LittleEndian.Uint64(w[0:8])|
			binary.LittleEndian.Uint64(w[8:16])|
			binary.LittleEndian.Uint64(w[16:24])|
			binary.LittleEndian.Uint64(w[24:32]) != 0 {
			return false
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

func isFiniteFloat32(v float32) bool {
	f := float64(v)
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

func isNegZeroFloat32(v float32) bool {
	return math.Float32bits(v) == 0x80000000
}

func normalizeFloat32Zero(v float32) float32 {
	if v == 0 {
		return 0
	}
	return v
}

func decodeDeltaDocRaw(b []byte) (DeltaDoc, uint32) {
	return DeltaDoc{
		ExternalID:    binary.LittleEndian.Uint64(b[0:8]),
		GlobalOrdinal: binary.LittleEndian.Uint32(b[8:12]),
		Flags:         binary.LittleEndian.Uint32(b[12:16]),
		TokenCount:    binary.LittleEndian.Uint32(b[16:20]),
		PayloadLen:    binary.LittleEndian.Uint32(b[20:24]),
		PayloadOffset: binary.LittleEndian.Uint64(b[24:32]),
		VectorIndex:   int32(binary.LittleEndian.Uint32(b[32:36])),
	}, binary.LittleEndian.Uint32(b[36:40])
}

func encodeDeltaDocRaw(dst []byte, d DeltaDoc) {
	binary.LittleEndian.PutUint64(dst[0:8], d.ExternalID)
	binary.LittleEndian.PutUint32(dst[8:12], d.GlobalOrdinal)
	binary.LittleEndian.PutUint32(dst[12:16], d.Flags)
	binary.LittleEndian.PutUint32(dst[16:20], d.TokenCount)
	binary.LittleEndian.PutUint32(dst[20:24], d.PayloadLen)
	binary.LittleEndian.PutUint64(dst[24:32], d.PayloadOffset)
	binary.LittleEndian.PutUint32(dst[32:36], uint32(d.VectorIndex))
	binary.LittleEndian.PutUint32(dst[36:40], 0)
}

// compareBytesString compares b and s lexicographically with zero allocations
// using 8-byte big-endian word comparisons (SWAR).
func compareBytesString(b []byte, s string) int {
	n := len(b)
	if len(s) < n {
		n = len(s)
	}
	i := 0
	for ; i+8 <= n; i += 8 {
		wb := binary.BigEndian.Uint64(b[i : i+8])
		ws := uint64(s[i])<<56 | uint64(s[i+1])<<48 | uint64(s[i+2])<<40 | uint64(s[i+3])<<32 |
			uint64(s[i+4])<<24 | uint64(s[i+5])<<16 | uint64(s[i+6])<<8 | uint64(s[i+7])
		if wb != ws {
			if wb < ws {
				return -1
			}
			return 1
		}
	}
	for ; i < n; i++ {
		if b[i] != s[i] {
			if b[i] < s[i] {
				return -1
			}
			return 1
		}
	}
	if len(b) < len(s) {
		return -1
	}
	if len(b) > len(s) {
		return 1
	}
	return 0
}

// decodeCanonicalUvarint decodes one canonical unsigned varint from b.
// Rejects truncated varints, >64-bit overflows, and non-canonical overlong
// encodings (trailing 0x00 byte when len > 1). Zero allocations.
func decodeCanonicalUvarint(b []byte) (uint64, int, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, 0, false
	}
	if n > 1 && b[n-1] == 0 {
		return 0, 0, false
	}
	return v, n, true
}

// checkedMulAdd64 computes base + a*b in uint64, reporting false on overflow.
func checkedMulAdd64(base, a, b uint64) (uint64, bool) {
	hi, prod := bits.Mul64(a, b)
	if hi != 0 {
		return 0, false
	}
	sum, carry := bits.Add64(base, prod, 0)
	if carry != 0 {
		return 0, false
	}
	return sum, true
}
