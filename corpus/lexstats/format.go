package lexstats

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/cespare/xxhash/v2"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// VLXS0001 binary sidecar format constants.
const (
	// Magic identifies the VLXS0001 immutable lexical statistics sidecar format.
	Magic = "VLXS0001"

	// FormatVersion is the only VLXS0001 binary format version produced and accepted.
	FormatVersion uint32 = 1

	// SectionAlign is the 64 KiB alignment boundary for the header page, every
	// non-empty section offset, and total file size (matching storeio.SectionAlign).
	SectionAlign uint64 = storeio.SectionAlign

	// HeaderSize is the exact serialized byte size of the fixed VLXS0001 header
	// at offset 0 (zero-padded to SectionAlign).
	HeaderSize uint64 = 256

	// SectionCount is the fixed number of section descriptor slots in VLXS0001.
	SectionCount = 2

	// Section indices inside Header.Sections.
	SectionTermStats = 0
	SectionTermDict  = 1

	// Sub-header and fixed record sizes.
	termStatsSubHeaderSize uint64 = 32
	TermStatRecordSize     uint32 = 16

	termDictSubHeaderSize uint64 = 32
	termDictEntrySize     uint32 = 16

	headerBodyHashOff = 88
	headerHashOff     = 96
	headerHashEnd     = 104
	headerSectionsOff = 128
)

// Header flag bits stored in Header.Flags.
const (
	// FlagHasTermStats indicates Section 0 (sorted TermID -> DF table) is present.
	FlagHasTermStats uint32 = 1 << 0
	// FlagHasTermDict indicates Section 1 (sorted UTF-8 term -> TermID/EntryIdx
	// dictionary) is present.
	FlagHasTermDict uint32 = 1 << 1
	// FlagDenseTermIDs indicates Section 0 TermIDs are strictly dense 0..VocabSize-1
	// (enabling O(1) direct indexing on DF/IDF/BM25Score).
	FlagDenseTermIDs uint32 = 1 << 2

	knownHeaderFlags uint32 = FlagHasTermStats | FlagHasTermDict | FlagDenseTermIDs
)

var magicBytes = [8]byte{'V', 'L', 'X', 'S', '0', '0', '0', '1'}

// SectionDesc locates one VLXS0001 section inside the file.
// Empty sections must encode Offset == 0 and Length == 0.
// Non-empty sections must be 64 KiB-aligned, strictly ordered, and non-overlapping.
type SectionDesc struct {
	Offset uint64
	Length uint64
}

// Header describes the fixed 256-byte little-endian VLXS0001 file header at offset 0.
//
// Binary layout (256 bytes, little-endian, followed by zero padding to 64 KiB):
//
//	[0..8)     Magic                 [8]byte        "VLXS0001"
//	[8..12)    Version               uint32         1
//	[12..16)   Flags                 uint32         presence and dense-ID flags
//	[16..24)   BaseGen               uint64         base corpus generation
//	[24..32)   DeltaSeq              uint64         highest applied delta sequence
//	[32..40)   LiveDocCount          uint64         exact live document count (N)
//	[40..48)   LiveTotalDocLen       uint64         exact total token length across live docs
//	[48..56)   VocabSize             uint64         exact count of live terms (DF > 0)
//	[56..64)   BaseDocCount          uint64         base document count before shadowing
//	[64..72)   ShadowedBaseDocCount  uint64         exact disjoint shadowed base doc count
//	[72..80)   LiveDeltaDocCount     uint64         exact live delta doc count
//	[80..88)   FileSize              uint64         exact total file size (64 KiB-aligned)
//	[88..96)   BodyXXH64             uint64         XXH64 over [HeaderSize..FileSize)
//	[96..104)  HeaderXXH64           uint64         XXH64 over [0..HeaderSize) with [96..104) zeroed
//	[104..112) AvgDocLenBits         uint64         IEEE-754 bits of canonical AvgDocLen
//	[112..120) MaxDF                 uint64         maximum DF across all live terms
//	[120..128) Reserved0             uint64         must be 0
//	[128..160) Sections              [2]SectionDesc 2 * (Offset uint64, Length uint64)
//	[160..256) Reserved1             [96]byte       must be 0
type Header struct {
	Magic                [8]byte
	Version              uint32
	Flags                uint32
	BaseGen              uint64
	DeltaSeq             uint64
	LiveDocCount         uint64
	LiveTotalDocLen      uint64
	VocabSize            uint64
	BaseDocCount         uint64
	ShadowedBaseDocCount uint64
	LiveDeltaDocCount    uint64
	FileSize             uint64
	BodyXXH64            uint64
	HeaderXXH64          uint64
	AvgDocLenBits        uint64
	MaxDF                uint64
	Reserved0            uint64
	Sections             [SectionCount]SectionDesc
	Reserved1            [96]byte
}

// AvgDocLen returns the decoded canonical average document length stored in h.
func (h Header) AvgDocLen() float64 {
	return math.Float64frombits(h.AvgDocLenBits)
}

// Summary reports exact aggregate corpus lexical statistics and manifest-compatible
// digests for a built or written VLXS0001 sidecar. DocCount, TotalTokens,
// AvgDocLen, and VocabSize map directly to corpus/manifest.LexStats; SizeBytes
// and SHA256 map directly to corpus/manifest.SidecarRef.
type Summary struct {
	BaseGen              uint64
	DeltaSeq             uint64
	DocCount             uint64
	TotalTokens          uint64
	AvgDocLen            float64
	VocabSize            uint64
	BaseDocCount         uint64
	ShadowedBaseDocCount uint64
	LiveDeltaDocCount    uint64
	MaxDF                uint64
	HasTermDict          bool
	DenseTermIDs         bool
	SizeBytes            int64
	SHA256               string
	HeaderXXH64          uint64
	BodyXXH64            uint64
}

func align64KiB(n uint64) (uint64, bool) {
	rem := n & (SectionAlign - 1)
	if rem == 0 {
		return n, true
	}
	add := SectionAlign - rem
	if n > math.MaxUint64-add {
		return 0, false
	}
	return n + add, true
}

func encodeHeaderUnchecked(dst []byte, h Header) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.Flags)
	binary.LittleEndian.PutUint64(dst[16:24], h.BaseGen)
	binary.LittleEndian.PutUint64(dst[24:32], h.DeltaSeq)
	binary.LittleEndian.PutUint64(dst[32:40], h.LiveDocCount)
	binary.LittleEndian.PutUint64(dst[40:48], h.LiveTotalDocLen)
	binary.LittleEndian.PutUint64(dst[48:56], h.VocabSize)
	binary.LittleEndian.PutUint64(dst[56:64], h.BaseDocCount)
	binary.LittleEndian.PutUint64(dst[64:72], h.ShadowedBaseDocCount)
	binary.LittleEndian.PutUint64(dst[72:80], h.LiveDeltaDocCount)
	binary.LittleEndian.PutUint64(dst[80:88], h.FileSize)
	binary.LittleEndian.PutUint64(dst[88:96], h.BodyXXH64)
	binary.LittleEndian.PutUint64(dst[96:104], h.HeaderXXH64)
	binary.LittleEndian.PutUint64(dst[104:112], h.AvgDocLenBits)
	binary.LittleEndian.PutUint64(dst[112:120], h.MaxDF)
	binary.LittleEndian.PutUint64(dst[120:128], h.Reserved0)
	for i := 0; i < SectionCount; i++ {
		off := headerSectionsOff + i*16
		binary.LittleEndian.PutUint64(dst[off:off+8], h.Sections[i].Offset)
		binary.LittleEndian.PutUint64(dst[off+8:off+16], h.Sections[i].Length)
	}
	copy(dst[160:256], h.Reserved1[:])
}

func decodeHeaderRaw(src []byte) Header {
	var h Header
	copy(h.Magic[:], src[0:8])
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	h.Flags = binary.LittleEndian.Uint32(src[12:16])
	h.BaseGen = binary.LittleEndian.Uint64(src[16:24])
	h.DeltaSeq = binary.LittleEndian.Uint64(src[24:32])
	h.LiveDocCount = binary.LittleEndian.Uint64(src[32:40])
	h.LiveTotalDocLen = binary.LittleEndian.Uint64(src[40:48])
	h.VocabSize = binary.LittleEndian.Uint64(src[48:56])
	h.BaseDocCount = binary.LittleEndian.Uint64(src[56:64])
	h.ShadowedBaseDocCount = binary.LittleEndian.Uint64(src[64:72])
	h.LiveDeltaDocCount = binary.LittleEndian.Uint64(src[72:80])
	h.FileSize = binary.LittleEndian.Uint64(src[80:88])
	h.BodyXXH64 = binary.LittleEndian.Uint64(src[88:96])
	h.HeaderXXH64 = binary.LittleEndian.Uint64(src[96:104])
	h.AvgDocLenBits = binary.LittleEndian.Uint64(src[104:112])
	h.MaxDF = binary.LittleEndian.Uint64(src[112:120])
	h.Reserved0 = binary.LittleEndian.Uint64(src[120:128])
	for i := 0; i < SectionCount; i++ {
		off := headerSectionsOff + i*16
		h.Sections[i].Offset = binary.LittleEndian.Uint64(src[off : off+8])
		h.Sections[i].Length = binary.LittleEndian.Uint64(src[off+8 : off+16])
	}
	copy(h.Reserved1[:], src[160:256])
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

// DecodeHeader decodes and strictly validates a 256-byte VLXS0001 header from
// src, including Magic, Version, HeaderXXH64 integrity, reserved zero bytes,
// count/avgdl/provenance invariants, 64 KiB section alignment and ordering, and
// platform addressable bounds.
func DecodeHeader(src []byte) (Header, error) {
	return decodeHeaderWithLimit(src, uint64(math.MaxInt))
}

func decodeHeaderWithLimit(src []byte, maxBytes uint64) (Header, error) {
	if uint64(len(src)) < HeaderSize {
		return Header{}, fmt.Errorf("%w: header length %d smaller than %d", ErrCorruptStats, len(src), HeaderSize)
	}
	h := decodeHeaderRaw(src[:HeaderSize])
	// Authenticate Magic, Version, and HeaderXXH64 BEFORE inspecting any size or
	// section fields so bit-flips in FileSize fail as ErrCorruptStats
	// (ErrChecksumMismatch) rather than bare ErrTooLarge.
	if h.Magic != magicBytes {
		return Header{}, fmt.Errorf("%w: %w: got %q, want %q", ErrCorruptStats, ErrBadMagic, h.Magic, Magic)
	}
	if h.Version != FormatVersion {
		return Header{}, fmt.Errorf("%w: %w: got %d, want %d", ErrCorruptStats, ErrUnsupportedVersion, h.Version, FormatVersion)
	}
	gotHash := computeHeaderXXH64(src[:HeaderSize])
	if gotHash != h.HeaderXXH64 {
		return Header{}, fmt.Errorf("%w: %w: header xxh64 got 0x%016x, want 0x%016x",
			ErrCorruptStats, ErrChecksumMismatch, gotHash, h.HeaderXXH64)
	}
	if err := validateHeaderFields(h, maxBytes); err != nil {
		return Header{}, err
	}
	return h, nil
}

func validateHeaderFields(h Header, maxBytes uint64) error {
	if h.Magic != magicBytes {
		return fmt.Errorf("%w: %w: got %q, want %q", ErrCorruptStats, ErrBadMagic, h.Magic, Magic)
	}
	if h.Version != FormatVersion {
		return fmt.Errorf("%w: %w: got %d, want %d", ErrCorruptStats, ErrUnsupportedVersion, h.Version, FormatVersion)
	}
	if h.Flags&^knownHeaderFlags != 0 {
		return fmt.Errorf("%w: unknown header flags 0x%x", ErrCorruptStats, h.Flags)
	}
	if h.Reserved0 != 0 || h.Reserved1 != ([96]byte{}) {
		return fmt.Errorf("%w: non-zero reserved header bytes", ErrCorruptStats)
	}
	if h.VocabSize > math.MaxUint32 {
		return fmt.Errorf("%w: vocab_size %d exceeds uint32", ErrTooLarge, h.VocabSize)
	}
	if h.ShadowedBaseDocCount > h.BaseDocCount {
		return fmt.Errorf("%w: shadowed_base_doc_count %d exceeds base_doc_count %d",
			ErrCorruptStats, h.ShadowedBaseDocCount, h.BaseDocCount)
	}
	survivingBase := h.BaseDocCount - h.ShadowedBaseDocCount
	expectedLive, carry := bits.Add64(survivingBase, h.LiveDeltaDocCount, 0)
	if carry != 0 || expectedLive != h.LiveDocCount {
		return fmt.Errorf("%w: provenance (%d - %d + %d) != live_doc_count %d",
			ErrCorruptStats, h.BaseDocCount, h.ShadowedBaseDocCount, h.LiveDeltaDocCount, h.LiveDocCount)
	}
	if h.LiveDocCount == 0 {
		if h.LiveTotalDocLen != 0 {
			return fmt.Errorf("%w: non-zero live_total_doc_len %d with zero live_doc_count",
				ErrCorruptStats, h.LiveTotalDocLen)
		}
		if h.VocabSize != 0 {
			return fmt.Errorf("%w: non-zero vocab_size %d with zero live_doc_count",
				ErrCorruptStats, h.VocabSize)
		}
		if h.MaxDF != 0 {
			return fmt.Errorf("%w: non-zero max_df %d with zero live_doc_count",
				ErrCorruptStats, h.MaxDF)
		}
	}
	if h.VocabSize == 0 && h.MaxDF != 0 {
		return fmt.Errorf("%w: non-zero max_df %d with zero vocab_size", ErrCorruptStats, h.MaxDF)
	}
	if h.VocabSize > 0 && h.MaxDF == 0 {
		return fmt.Errorf("%w: zero max_df with non-zero vocab_size %d", ErrCorruptStats, h.VocabSize)
	}
	if h.MaxDF > h.LiveDocCount {
		return fmt.Errorf("%w: max_df %d exceeds live_doc_count %d", ErrCorruptStats, h.MaxDF, h.LiveDocCount)
	}
	wantAvgBits := math.Float64bits(AvgDocLenFrom(h.LiveTotalDocLen, h.LiveDocCount))
	if h.AvgDocLenBits != wantAvgBits {
		return fmt.Errorf("%w: avg_doc_len bits 0x%016x != canonical 0x%016x",
			ErrCorruptStats, h.AvgDocLenBits, wantAvgBits)
	}

	if h.FileSize < SectionAlign {
		return fmt.Errorf("%w: file_size %d smaller than aligned header page %d", ErrCorruptStats, h.FileSize, SectionAlign)
	}
	if h.FileSize%SectionAlign != 0 {
		return fmt.Errorf("%w: file_size %d is not %d-byte aligned", ErrCorruptStats, h.FileSize, SectionAlign)
	}
	if h.FileSize > maxBytes {
		return fmt.Errorf("%w: file_size %d exceeds platform limit %d", ErrTooLarge, h.FileSize, maxBytes)
	}

	var wantPresenceFlags uint32
	cursor := SectionAlign
	for i := 0; i < SectionCount; i++ {
		sec := h.Sections[i]
		if sec.Length == 0 {
			if sec.Offset != 0 {
				return fmt.Errorf("%w: empty section %d has non-zero offset %d", ErrCorruptStats, i, sec.Offset)
			}
			continue
		}
		wantPresenceFlags |= uint32(1) << i
		if sec.Offset < SectionAlign {
			return fmt.Errorf("%w: section %d offset %d inside header page", ErrCorruptStats, i, sec.Offset)
		}
		if sec.Offset%SectionAlign != 0 {
			return fmt.Errorf("%w: section %d offset %d not %d-byte aligned", ErrCorruptStats, i, sec.Offset, SectionAlign)
		}
		alignedCursor, ok := align64KiB(cursor)
		if !ok {
			return fmt.Errorf("%w: section %d cursor alignment overflow", ErrCorruptStats, i)
		}
		if sec.Offset != alignedCursor {
			return fmt.Errorf("%w: section %d offset %d != canonical aligned offset %d",
				ErrCorruptStats, i, sec.Offset, alignedCursor)
		}
		end, endCarry := bits.Add64(sec.Offset, sec.Length, 0)
		if endCarry != 0 || end > h.FileSize {
			return fmt.Errorf("%w: section %d [%d, +%d) exceeds file_size %d",
				ErrCorruptStats, i, sec.Offset, sec.Length, h.FileSize)
		}
		cursor = end
	}
	expectedFileSize, ok := align64KiB(cursor)
	if !ok || expectedFileSize != h.FileSize {
		return fmt.Errorf("%w: file_size %d != canonical aligned end %d", ErrCorruptStats, h.FileSize, expectedFileSize)
	}
	if h.Flags&(FlagHasTermStats|FlagHasTermDict) != wantPresenceFlags {
		return fmt.Errorf("%w: header section flags 0x%x != section presence mask 0x%x",
			ErrCorruptStats, h.Flags&(FlagHasTermStats|FlagHasTermDict), wantPresenceFlags)
	}
	if (h.VocabSize > 0) != (h.Sections[SectionTermStats].Length > 0) {
		return fmt.Errorf("%w: vocab_size %d inconsistent with term stats section presence", ErrCorruptStats, h.VocabSize)
	}
	if h.VocabSize == 0 {
		if h.Sections[SectionTermDict].Length > 0 {
			return fmt.Errorf("%w: term dict section present with zero vocab_size", ErrCorruptStats)
		}
		if h.Flags&FlagDenseTermIDs != 0 {
			return fmt.Errorf("%w: FlagDenseTermIDs set with zero vocab_size", ErrCorruptStats)
		}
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
