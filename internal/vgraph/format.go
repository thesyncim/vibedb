package vgraph

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"

	"github.com/cespare/xxhash/v2"
)

// VGRAPH01 binary format constants.
const (
	// Magic identifies the sealed VGRAPH01 bidirectional graph binary format.
	Magic = "VGRAPH01"

	// FormatVersion is the binary format version for base VGRAPH01 images
	// (no per-edge-type fixed-width payload tables).
	FormatVersion uint32 = 1

	// FormatVersion2 is the backward-compatible VGRAPH01 v2 format version
	// carrying per-EdgeType fixed-width opaque edge payload metadata and
	// zero-duplicate canonical payload storage.
	FormatVersion2 uint32 = 2

	// HeaderFlagEdgePayloads indicates that FileHeader is followed at offset
	// HeaderSize by a 512-byte PayloadHeader describing fixed-width edge
	// payloads. Required in FormatVersion2 and forbidden in FormatVersion (v1).
	HeaderFlagEdgePayloads uint32 = 1 << 0

	// MaxEdgePayloadWidth is the maximum fixed payload width in bytes allowed
	// for any EdgeType (0 disables payloads; 1..64 enables fixed-width payloads).
	MaxEdgePayloadWidth uint8 = 64

	// FileAlign is the 64 KB region and file-size alignment. It aligns cleanly
	// with 4 KB, 16 KB (Apple Silicon), and 64 KB OS page granularities as well
	// as Windows 64 KB allocation granularity.
	FileAlign uint64 = 65536

	// ArrayAlign is the 128-byte intra-region array alignment, matching Apple
	// Silicon L1/L2 cache-line size and satisfying every struct's natural
	// alignment on both 32-bit and 64-bit architectures.
	ArrayAlign uint64 = 128

	// HeaderSize is the exact serialized size of FileHeader in bytes.
	HeaderSize uint64 = 768

	// PayloadHeaderSize is the exact serialized size of PayloadHeader in bytes
	// stored at [HeaderSize, HeaderSize+PayloadHeaderSize) in FormatVersion2.
	PayloadHeaderSize uint64 = 512

	// SectionCount is the fixed number of base section descriptors in FileHeader.
	SectionCount = 18

	// PayloadSectionCount is the fixed number of edge-payload section
	// descriptors in PayloadHeader for FormatVersion2 images.
	PayloadSectionCount = 5

	// InvalidNodeID is the sentinel node ordinal denoting absence (e.g. root parent).
	InvalidNodeID uint32 = math.MaxUint32

	// InvalidSpanID is the sentinel span ordinal denoting no attached provenance span.
	InvalidSpanID uint32 = math.MaxUint32

	// UnknownDay marks an unspecified, conditional, or open-ended calendar day.
	// It is strictly distinct from all finite positive, zero, and negative days.
	UnknownDay int32 = math.MinInt32

	// MinFiniteDay is the smallest finite signed calendar day offset from 1970-01-01.
	MinFiniteDay int32 = math.MinInt32 + 1

	// MaxFiniteDay is the largest finite signed calendar day offset from 1970-01-01.
	MaxFiniteDay int32 = math.MaxInt32 - 1

	// MaxImplicitDocSpanCount caps implicit [Start, Start+Count) document-ordinal
	// expansion when no explicit SecDocSpans table is present, preventing crafted
	// small files from triggering unbounded heap allocation in DocOrdsInto.
	MaxImplicitDocSpanCount uint32 = 1 << 20
)

// Fixed section indices inside FileHeader.Sections.
//
// Sections [SecHashTable..SecTreeLinks] reside in the 64 KB-aligned MADV_RANDOM
// region. Sections [SecOutOffsets..SecColdBlob] reside in the 64 KB-aligned
// MADV_SEQUENTIAL region.
const (
	SecHashTable    = 0
	SecKinds        = 1
	SecScopeMasks   = 2
	SecFromDays     = 3
	SecToDays       = 4
	SecFlags        = 5
	SecKeyHashes    = 6
	SecTreeLinks    = 7
	SecOutOffsets   = 8
	SecOutEdges     = 9
	SecInOffsets    = 10
	SecInEdges      = 11
	SecSpans        = 12
	SecHyperOffsets = 13
	SecHyperTuples  = 14
	SecDocSpans     = 15
	SecColdOffsets  = 16
	SecColdBlob     = 17
)

// Fixed section indices inside PayloadHeader.Sections for FormatVersion2.
// All non-empty payload sections reside in the 64 KB-aligned sequential/CSR
// region immediately after the base CSR sections.
const (
	PayloadSecOutRank = 0
	PayloadSecInRank  = 1
	PayloadSecOffsets = 2
	PayloadSecInMap   = 3
	PayloadSecBlob    = 4
)

// EdgeTypeMask is a 256-bit bitmask over all possible uint8 edge types [0, 255].
// The zero value (and EdgeTypeMaskOf() with no arguments) matches ZERO edge
// types (fail-closed); use AllEdgeTypesMask() to match every edge type, or
// EdgeTypeMaskOf / With to select specific types without heap allocations.
type EdgeTypeMask [4]uint64

// AllEdgeTypesMask returns an EdgeTypeMask with all 256 edge-type bits set.
func AllEdgeTypesMask() EdgeTypeMask {
	return EdgeTypeMask{math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64}
}

// EdgeTypeMaskOf builds an EdgeTypeMask selecting the provided edge types.
// Calling EdgeTypeMaskOf() with no arguments returns the empty (match-none) mask.
func EdgeTypeMaskOf(types ...uint8) EdgeTypeMask {
	var m EdgeTypeMask
	for _, t := range types {
		m[t>>6] |= uint64(1) << (t & 63)
	}
	return m
}

// IsZero reports whether m has no edge-type bits set (matches zero edge types).
func (m EdgeTypeMask) IsZero() bool {
	return (m[0] | m[1] | m[2] | m[3]) == 0
}

// IsAll reports whether all 256 edge-type bits are set in m.
func (m EdgeTypeMask) IsAll() bool {
	return (m[0] & m[1] & m[2] & m[3]) == math.MaxUint64
}

// With returns a copy of m with edge type t enabled.
func (m EdgeTypeMask) With(t uint8) EdgeTypeMask {
	m[t>>6] |= uint64(1) << (t & 63)
	return m
}

// Without returns a copy of m with edge type t cleared.
func (m EdgeTypeMask) Without(t uint8) EdgeTypeMask {
	m[t>>6] &^= uint64(1) << (t & 63)
	return m
}

// Has reports whether bit t is set in m.
func (m EdgeTypeMask) Has(t uint8) bool {
	return (m[t>>6] & (uint64(1) << (t & 63))) != 0
}

// Matches reports whether edge type t passes m (equivalent to Has(t); empty
// masks fail closed and match no edge types).
func (m EdgeTypeMask) Matches(t uint8) bool {
	return m.Has(t)
}

// PayloadRankBlock is the exact 16-byte rank directory entry covering 64
// consecutive CSR edge ordinals [block*64, block*64+64).
// Bit (i & 63) of Mask is 1 iff CSR edge i belongs to an EdgeType with
// PayloadWidth > 0, and Base stores the exact popcount of all payload-bearing
// edges strictly before block*64, enabling O(1) rank lookup via POPCNT.
type PayloadRankBlock struct {
	Mask uint64
	Base uint64
}

// PayloadHeader is the exact 512-byte FormatVersion2 extension header located
// at file offset HeaderSize (768). Every uint64 field sits on an 8-byte
// boundary so its binary layout is identical across 32-bit and 64-bit targets.
type PayloadHeader struct {
	PayloadEdgeCount    uint64
	Flags               uint32
	Reserved0           uint32
	Widths              [256]uint8
	Sections            [PayloadSectionCount]SectionDesc
	Reserved1           [76]byte
	PayloadHeaderCRC32C uint32
}

// Direction selects adjacency traversal orientation.
type Direction uint8

const (
	// DirOut follows outgoing edges.
	DirOut Direction = 1
	// DirIn follows incoming edges.
	DirIn Direction = 2
	// DirBoth follows both outgoing and incoming edges.
	DirBoth Direction = DirOut | DirIn
)

// TreeLink is the exact 16-byte pre-order hierarchy link stored per node.
// Containment is O(1): ancestor <= desc && desc <= tree[ancestor].SubtreeEnd.
type TreeLink struct {
	Parent       uint32
	SubtreeEnd   uint32
	DocSpanStart uint32
	DocSpanCount uint32
}

// DocSpanSource explicitly tags the namespace of a DocSpanRange so implicit
// ordinal ranges, sealed base tables, and overlay appended tables never collide.
type DocSpanSource uint8

const (
	// DocSpanSourceImplicit represents direct dense ordinals [Start, Start+Count).
	DocSpanSourceImplicit DocSpanSource = iota
	// DocSpanSourceBaseTable indexes the sealed VGRAPH01 SecDocSpans table.
	DocSpanSourceBaseTable
	// DocSpanSourceOverlayTable indexes a DeltaOverlay's appended doc-ordinal table.
	DocSpanSourceOverlayTable
)

// DocSpanRange identifies one contiguous range [Start, Start+Count) of dense
// document ordinals owned by a node within an explicit Source namespace.
type DocSpanRange struct {
	Start  uint32
	Count  uint32
	Source DocSpanSource
}

// CSREdge is the exact 16-byte directed adjacency record stored in both
// OutEdges and InEdges CSR arrays. Inlining FromDay avoids an extra random load
// during temporal filtering.
type CSREdge struct {
	Target  uint32
	Span    uint32
	FromDay int32
	Type    uint8
	Conf    uint8
	Cond    uint16
}

// ProvenanceSpan is the exact 16-byte half-open UTF-8 byte slice inside a
// dense generation-scoped document ordinal.
type ProvenanceSpan struct {
	DocOrd    uint32
	StartByte uint32
	EndByte   uint32
	Flags     uint32
}

// HyperTuple is the exact 24-byte 3-ary contextual relation record indexed by
// Context in the HyperTuples CSR.
type HyperTuple struct {
	Context uint32
	Subject uint32
	Object  uint32
	Span    uint32
	FromDay int32
	Type    uint8
	Role    uint8
	Flags   uint16
}

// HashSlot is the exact 16-byte fixed-seed open-addressing hash table entry.
// KeyHash == 0 is reserved as the empty slot sentinel. Explicit Pad guarantees
// identical 16-byte size and layout on both 32-bit (386) and 64-bit platforms.
type HashSlot struct {
	KeyHash uint64
	NodeID  uint32
	Pad     uint32
}

// SectionDesc is the exact 32-byte section descriptor embedded in FileHeader.
type SectionDesc struct {
	Offset uint64
	Length uint64
	XXH64  uint64
	CRC32C uint32
	Flags  uint32
}

// FileHeader is the exact 768-byte VGRAPH01 header at file offset 0.
// Every uint64 field sits on an 8-byte boundary with explicit padding so the
// layout is identical across 32-bit and 64-bit architectures.
type FileHeader struct {
	Magic             [8]byte
	Version           uint32
	HeaderFlags       uint32
	Generation        uint64
	HashSeed          uint64
	FileSize          uint64
	RandomRegionOff   uint64
	RandomRegionLen   uint64
	SeqRegionOff      uint64
	SeqRegionLen      uint64
	OutEdgeCount      uint64
	InEdgeCount       uint64
	NodeCount         uint32
	SpanCount         uint32
	HyperCount        uint32
	HashCap           uint32
	DocSpanCount      uint32
	Reserved0         uint32
	NormalizerHash    [32]byte
	BaseContentSHA256 [32]byte
	Sections          [SectionCount]SectionDesc
	Reserved1         [12]byte
	HeaderCRC32C      uint32
}

// NodeMeta carries the combined SoA hot fields and TreeLink for a single node.
type NodeMeta struct {
	KeyHash   uint64
	ID        uint32
	ScopeMask uint32
	FromDay   int32
	ToDay     int32
	Flags     uint32
	Kind      uint16
	Tree      TreeLink
}

// EdgeFilter constrains adjacency reads and traversals without closure allocations.
// The zero value matches all edges, including negative, zero, and UnknownDay values.
type EdgeFilter struct {
	HasType       bool
	Type          uint8
	HasMaxFromDay bool
	MaxFromDay    int32
	MinConfidence uint8
}

// IsZero reports whether f imposes no filter constraints.
func (f EdgeFilter) IsZero() bool {
	return !f.HasType && !f.HasMaxFromDay && f.MinConfidence == 0
}

// Matches reports whether e satisfies f.
func (f EdgeFilter) Matches(e CSREdge) bool {
	if f.HasType && e.Type != f.Type {
		return false
	}
	if f.MinConfidence > 0 && e.Conf < f.MinConfidence {
		return false
	}
	if f.HasMaxFromDay && f.MaxFromDay != UnknownDay && e.FromDay != UnknownDay && e.FromDay > f.MaxFromDay {
		return false
	}
	return true
}

// HyperFilter constrains 3-ary hyperedge reads without closure allocations.
type HyperFilter struct {
	HasType       bool
	Type          uint8
	HasRole       bool
	Role          uint8
	HasMaxFromDay bool
	MaxFromDay    int32
}

// IsZero reports whether f imposes no filter constraints.
func (f HyperFilter) IsZero() bool {
	return !f.HasType && !f.HasRole && !f.HasMaxFromDay
}

// Matches reports whether h satisfies f.
func (f HyperFilter) Matches(h HyperTuple) bool {
	if f.HasType && h.Type != f.Type {
		return false
	}
	if f.HasRole && h.Role != f.Role {
		return false
	}
	if f.HasMaxFromDay && f.MaxFromDay != UnknownDay && h.FromDay != UnknownDay && h.FromDay > f.MaxFromDay {
		return false
	}
	return true
}

var crc32cTable = crc32c.Table

// sectionChecksums computes both Castagnoli CRC32C and XXH64 over payload bytes.
func sectionChecksums(b []byte) (uint32, uint64) {
	if len(b) == 0 {
		return 0, 0
	}
	return crc32.Checksum(b, crc32cTable), xxhash.Sum64(b)
}

// mix64 is the architecture-independent SplitMix64 finalizer used for
// deterministic open-addressing probe indexing across 32-bit and 64-bit CPUs.
func mix64(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// HashKey computes a deterministic, architecture-independent 64-bit external
// key hash parameterized by a generation's fixed HashSeed. A raw value of 0 is
// remapped to 1 because KeyHash == 0 is reserved as the empty sentinel.
func HashKey(seed uint64, key []byte) uint64 {
	var d xxhash.Digest
	var seedBuf [8]byte
	binary.LittleEndian.PutUint64(seedBuf[:], seed)
	_, _ = d.Write(seedBuf[:])
	_, _ = d.Write(key)
	h := mix64(d.Sum64() ^ seed)
	if h == 0 {
		return 1
	}
	return h
}

func hashSlotStart(seed, keyHash, mask uint64) uint64 {
	return mix64(keyHash^seed) & mask
}

func alignUp(n, align uint64) uint64 {
	if align <= 1 {
		return n
	}
	rem := n % align
	if rem == 0 {
		return n
	}
	return n + (align - rem)
}

func alignUpChecked(n, align uint64) (uint64, bool) {
	if align <= 1 {
		return n, true
	}
	rem := n % align
	if rem == 0 {
		return n, true
	}
	return addUint64(n, align-rem)
}

func mulUint64(a, b uint64) (uint64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if a > math.MaxUint64/b {
		return 0, false
	}
	return a * b, true
}

func addUint64(a, b uint64) (uint64, bool) {
	if a > math.MaxUint64-b {
		return 0, false
	}
	return a + b, true
}

func rankBlockCount(edgeCount uint64) uint64 {
	if edgeCount == 0 {
		return 0
	}
	return ((edgeCount - 1) >> 6) + 1
}

// checkPayloadLayoutLimits validates payload counts and total section byte
// footprints against structural invariants and architecture addressable limits
// (such as math.MaxInt32 on 32-bit 386 targets).
func checkPayloadLayoutLimits(edgeCount, payloadEdgeCount, payloadBlobLen, maxBytes uint64) error {
	if payloadEdgeCount > edgeCount {
		return fmt.Errorf("%w: payload_edge_count=%d exceeds edge_count=%d", ErrCorrupt, payloadEdgeCount, edgeCount)
	}
	if payloadEdgeCount == 0 {
		if payloadBlobLen != 0 {
			return fmt.Errorf("%w: payload_blob_len=%d with zero payload edges", ErrCorrupt, payloadBlobLen)
		}
		return nil
	}
	if payloadEdgeCount > uint64(math.MaxUint32) {
		return fmt.Errorf("%w: payload_edge_count=%d exceeds uint32 index capacity", ErrTooLarge, payloadEdgeCount)
	}
	if payloadBlobLen < payloadEdgeCount {
		return fmt.Errorf("%w: payload_blob_len=%d < payload_edge_count=%d", ErrCorrupt, payloadBlobLen, payloadEdgeCount)
	}
	maxBlob, ok := mulUint64(payloadEdgeCount, uint64(MaxEdgePayloadWidth))
	if !ok || payloadBlobLen > maxBlob {
		return fmt.Errorf("%w: payload_blob_len=%d exceeds max possible %d", ErrCorrupt, payloadBlobLen, maxBlob)
	}

	rankBlocks := rankBlockCount(edgeCount)
	if rankBlocks > maxBytes || payloadEdgeCount >= maxBytes {
		return ErrTooLarge
	}
	rankBytes, ok := mulUint64(rankBlocks, 16)
	if !ok || rankBytes > maxBytes {
		return ErrTooLarge
	}
	offBytes, ok := mulUint64(payloadEdgeCount+1, 8)
	if !ok || offBytes > maxBytes {
		return ErrTooLarge
	}
	mapBytes, ok := mulUint64(payloadEdgeCount, 4)
	if !ok || mapBytes > maxBytes {
		return ErrTooLarge
	}
	if payloadBlobLen > maxBytes {
		return ErrTooLarge
	}
	total, ok := addUint64(rankBytes, rankBytes)
	if !ok || total > maxBytes {
		return ErrTooLarge
	}
	if total, ok = addUint64(total, offBytes); !ok || total > maxBytes {
		return ErrTooLarge
	}
	if total, ok = addUint64(total, mapBytes); !ok || total > maxBytes {
		return ErrTooLarge
	}
	if total, ok = addUint64(total, payloadBlobLen); !ok || total > maxBytes {
		return ErrTooLarge
	}
	return nil
}

// Header offsets for BaseContentSHA256, HeaderCRC32C, and PayloadHeaderCRC32C
// used during canonical serialization and SHA-256 verification.
const (
	headerBaseSHAOff       = 144
	headerBaseSHAEnd       = 176
	headerCRC32COff        = 764
	payloadHeaderCRC32COff = 508
)

// encodePayloadHeader serializes ph into dst (len >= PayloadHeaderSize) in
// deterministic little-endian byte order.
func encodePayloadHeader(dst []byte, ph *PayloadHeader) {
	binary.LittleEndian.PutUint64(dst[0:8], ph.PayloadEdgeCount)
	binary.LittleEndian.PutUint32(dst[8:12], ph.Flags)
	binary.LittleEndian.PutUint32(dst[12:16], ph.Reserved0)
	copy(dst[16:272], ph.Widths[:])
	off := 272
	for i := range PayloadSectionCount {
		s := ph.Sections[i]
		binary.LittleEndian.PutUint64(dst[off:off+8], s.Offset)
		binary.LittleEndian.PutUint64(dst[off+8:off+16], s.Length)
		binary.LittleEndian.PutUint64(dst[off+16:off+24], s.XXH64)
		binary.LittleEndian.PutUint32(dst[off+24:off+28], s.CRC32C)
		binary.LittleEndian.PutUint32(dst[off+28:off+32], s.Flags)
		off += 32
	}
	copy(dst[432:508], ph.Reserved1[:])
	binary.LittleEndian.PutUint32(dst[508:512], ph.PayloadHeaderCRC32C)
}

// decodePayloadHeader deserializes a FormatVersion2 PayloadHeader from src
// (len >= PayloadHeaderSize).
func decodePayloadHeader(src []byte) PayloadHeader {
	var ph PayloadHeader
	ph.PayloadEdgeCount = binary.LittleEndian.Uint64(src[0:8])
	ph.Flags = binary.LittleEndian.Uint32(src[8:12])
	ph.Reserved0 = binary.LittleEndian.Uint32(src[12:16])
	copy(ph.Widths[:], src[16:272])
	off := 272
	for i := range PayloadSectionCount {
		ph.Sections[i] = SectionDesc{
			Offset: binary.LittleEndian.Uint64(src[off : off+8]),
			Length: binary.LittleEndian.Uint64(src[off+8 : off+16]),
			XXH64:  binary.LittleEndian.Uint64(src[off+16 : off+24]),
			CRC32C: binary.LittleEndian.Uint32(src[off+24 : off+28]),
			Flags:  binary.LittleEndian.Uint32(src[off+28 : off+32]),
		}
		off += 32
	}
	copy(ph.Reserved1[:], src[432:508])
	ph.PayloadHeaderCRC32C = binary.LittleEndian.Uint32(src[508:512])
	return ph
}

// encodeHeader serializes h into dst (which must have length >= HeaderSize) in
// deterministic little-endian byte order.
func encodeHeader(dst []byte, h *FileHeader) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.HeaderFlags)
	binary.LittleEndian.PutUint64(dst[16:24], h.Generation)
	binary.LittleEndian.PutUint64(dst[24:32], h.HashSeed)
	binary.LittleEndian.PutUint64(dst[32:40], h.FileSize)
	binary.LittleEndian.PutUint64(dst[40:48], h.RandomRegionOff)
	binary.LittleEndian.PutUint64(dst[48:56], h.RandomRegionLen)
	binary.LittleEndian.PutUint64(dst[56:64], h.SeqRegionOff)
	binary.LittleEndian.PutUint64(dst[64:72], h.SeqRegionLen)
	binary.LittleEndian.PutUint64(dst[72:80], h.OutEdgeCount)
	binary.LittleEndian.PutUint64(dst[80:88], h.InEdgeCount)
	binary.LittleEndian.PutUint32(dst[88:92], h.NodeCount)
	binary.LittleEndian.PutUint32(dst[92:96], h.SpanCount)
	binary.LittleEndian.PutUint32(dst[96:100], h.HyperCount)
	binary.LittleEndian.PutUint32(dst[100:104], h.HashCap)
	binary.LittleEndian.PutUint32(dst[104:108], h.DocSpanCount)
	binary.LittleEndian.PutUint32(dst[108:112], h.Reserved0)
	copy(dst[112:144], h.NormalizerHash[:])
	copy(dst[144:176], h.BaseContentSHA256[:])
	off := 176
	for i := range SectionCount {
		s := h.Sections[i]
		binary.LittleEndian.PutUint64(dst[off:off+8], s.Offset)
		binary.LittleEndian.PutUint64(dst[off+8:off+16], s.Length)
		binary.LittleEndian.PutUint64(dst[off+16:off+24], s.XXH64)
		binary.LittleEndian.PutUint32(dst[off+24:off+28], s.CRC32C)
		binary.LittleEndian.PutUint32(dst[off+28:off+32], s.Flags)
		off += 32
	}
	copy(dst[752:764], h.Reserved1[:])
	binary.LittleEndian.PutUint32(dst[764:768], h.HeaderCRC32C)
}

// decodeHeader deserializes a VGRAPH01 FileHeader from src (len >= HeaderSize).
func decodeHeader(src []byte) FileHeader {
	var h FileHeader
	copy(h.Magic[:], src[0:8])
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	h.HeaderFlags = binary.LittleEndian.Uint32(src[12:16])
	h.Generation = binary.LittleEndian.Uint64(src[16:24])
	h.HashSeed = binary.LittleEndian.Uint64(src[24:32])
	h.FileSize = binary.LittleEndian.Uint64(src[32:40])
	h.RandomRegionOff = binary.LittleEndian.Uint64(src[40:48])
	h.RandomRegionLen = binary.LittleEndian.Uint64(src[48:56])
	h.SeqRegionOff = binary.LittleEndian.Uint64(src[56:64])
	h.SeqRegionLen = binary.LittleEndian.Uint64(src[64:72])
	h.OutEdgeCount = binary.LittleEndian.Uint64(src[72:80])
	h.InEdgeCount = binary.LittleEndian.Uint64(src[80:88])
	h.NodeCount = binary.LittleEndian.Uint32(src[88:92])
	h.SpanCount = binary.LittleEndian.Uint32(src[92:96])
	h.HyperCount = binary.LittleEndian.Uint32(src[96:100])
	h.HashCap = binary.LittleEndian.Uint32(src[100:104])
	h.DocSpanCount = binary.LittleEndian.Uint32(src[104:108])
	h.Reserved0 = binary.LittleEndian.Uint32(src[108:112])
	copy(h.NormalizerHash[:], src[112:144])
	copy(h.BaseContentSHA256[:], src[144:176])
	off := 176
	for i := range SectionCount {
		h.Sections[i] = SectionDesc{
			Offset: binary.LittleEndian.Uint64(src[off : off+8]),
			Length: binary.LittleEndian.Uint64(src[off+8 : off+16]),
			XXH64:  binary.LittleEndian.Uint64(src[off+16 : off+24]),
			CRC32C: binary.LittleEndian.Uint32(src[off+24 : off+28]),
			Flags:  binary.LittleEndian.Uint32(src[off+28 : off+32]),
		}
		off += 32
	}
	copy(h.Reserved1[:], src[752:764])
	h.HeaderCRC32C = binary.LittleEndian.Uint32(src[764:768])
	return h
}

// computeBaseContentSHA256 hashes the canonical header (with BaseContentSHA256
// and HeaderCRC32C zeroed) followed by EVERY remaining byte of the file from
// HeaderSize through FileSize (including header tail padding [HeaderSize, FileAlign)
// and all inter-section and region-tail padding).
func computeBaseContentSHA256(fileBytes []byte) [32]byte {
	h := sha256.New()
	var zero32 [32]byte
	var zero4 [4]byte
	h.Write(fileBytes[0:headerBaseSHAOff])
	h.Write(zero32[:])
	h.Write(fileBytes[headerBaseSHAEnd:headerCRC32COff])
	h.Write(zero4[:])
	if uint64(len(fileBytes)) > HeaderSize {
		h.Write(fileBytes[HeaderSize:])
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}
