package vgraph

import (
	"math"
	"unsafe"
)

// Compile-time struct size and field offset assertions guaranteeing identical
// binary layout across 32-bit (386) and 64-bit (amd64/arm64) architectures.
var (
	// TreeLink: exact 16 bytes.
	_ [16 - unsafe.Sizeof(TreeLink{})]byte
	_ [unsafe.Sizeof(TreeLink{}) - 16]byte
	_ [0 - unsafe.Offsetof(TreeLink{}.Parent)]byte
	_ [unsafe.Offsetof(TreeLink{}.Parent) - 0]byte
	_ [4 - unsafe.Offsetof(TreeLink{}.SubtreeEnd)]byte
	_ [unsafe.Offsetof(TreeLink{}.SubtreeEnd) - 4]byte
	_ [8 - unsafe.Offsetof(TreeLink{}.DocSpanStart)]byte
	_ [unsafe.Offsetof(TreeLink{}.DocSpanStart) - 8]byte
	_ [12 - unsafe.Offsetof(TreeLink{}.DocSpanCount)]byte
	_ [unsafe.Offsetof(TreeLink{}.DocSpanCount) - 12]byte

	// CSREdge: exact 16 bytes.
	_ [16 - unsafe.Sizeof(CSREdge{})]byte
	_ [unsafe.Sizeof(CSREdge{}) - 16]byte
	_ [0 - unsafe.Offsetof(CSREdge{}.Target)]byte
	_ [unsafe.Offsetof(CSREdge{}.Target) - 0]byte
	_ [4 - unsafe.Offsetof(CSREdge{}.Span)]byte
	_ [unsafe.Offsetof(CSREdge{}.Span) - 4]byte
	_ [8 - unsafe.Offsetof(CSREdge{}.FromDay)]byte
	_ [unsafe.Offsetof(CSREdge{}.FromDay) - 8]byte
	_ [12 - unsafe.Offsetof(CSREdge{}.Type)]byte
	_ [unsafe.Offsetof(CSREdge{}.Type) - 12]byte
	_ [13 - unsafe.Offsetof(CSREdge{}.Conf)]byte
	_ [unsafe.Offsetof(CSREdge{}.Conf) - 13]byte
	_ [14 - unsafe.Offsetof(CSREdge{}.Cond)]byte
	_ [unsafe.Offsetof(CSREdge{}.Cond) - 14]byte

	// ProvenanceSpan: exact 16 bytes.
	_ [16 - unsafe.Sizeof(ProvenanceSpan{})]byte
	_ [unsafe.Sizeof(ProvenanceSpan{}) - 16]byte
	_ [0 - unsafe.Offsetof(ProvenanceSpan{}.DocOrd)]byte
	_ [unsafe.Offsetof(ProvenanceSpan{}.DocOrd) - 0]byte
	_ [4 - unsafe.Offsetof(ProvenanceSpan{}.StartByte)]byte
	_ [unsafe.Offsetof(ProvenanceSpan{}.StartByte) - 4]byte
	_ [8 - unsafe.Offsetof(ProvenanceSpan{}.EndByte)]byte
	_ [unsafe.Offsetof(ProvenanceSpan{}.EndByte) - 8]byte
	_ [12 - unsafe.Offsetof(ProvenanceSpan{}.Flags)]byte
	_ [unsafe.Offsetof(ProvenanceSpan{}.Flags) - 12]byte

	// HyperTuple: exact 24 bytes.
	_ [24 - unsafe.Sizeof(HyperTuple{})]byte
	_ [unsafe.Sizeof(HyperTuple{}) - 24]byte
	_ [0 - unsafe.Offsetof(HyperTuple{}.Context)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Context) - 0]byte
	_ [4 - unsafe.Offsetof(HyperTuple{}.Subject)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Subject) - 4]byte
	_ [8 - unsafe.Offsetof(HyperTuple{}.Object)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Object) - 8]byte
	_ [12 - unsafe.Offsetof(HyperTuple{}.Span)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Span) - 12]byte
	_ [16 - unsafe.Offsetof(HyperTuple{}.FromDay)]byte
	_ [unsafe.Offsetof(HyperTuple{}.FromDay) - 16]byte
	_ [20 - unsafe.Offsetof(HyperTuple{}.Type)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Type) - 20]byte
	_ [21 - unsafe.Offsetof(HyperTuple{}.Role)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Role) - 21]byte
	_ [22 - unsafe.Offsetof(HyperTuple{}.Flags)]byte
	_ [unsafe.Offsetof(HyperTuple{}.Flags) - 22]byte

	// HashSlot: exact 16 bytes (explicit Pad ensures 32-bit == 64-bit size).
	_ [16 - unsafe.Sizeof(HashSlot{})]byte
	_ [unsafe.Sizeof(HashSlot{}) - 16]byte
	_ [0 - unsafe.Offsetof(HashSlot{}.KeyHash)]byte
	_ [unsafe.Offsetof(HashSlot{}.KeyHash) - 0]byte
	_ [8 - unsafe.Offsetof(HashSlot{}.NodeID)]byte
	_ [unsafe.Offsetof(HashSlot{}.NodeID) - 8]byte
	_ [12 - unsafe.Offsetof(HashSlot{}.Pad)]byte
	_ [unsafe.Offsetof(HashSlot{}.Pad) - 12]byte

	// SectionDesc: exact 32 bytes.
	_ [32 - unsafe.Sizeof(SectionDesc{})]byte
	_ [unsafe.Sizeof(SectionDesc{}) - 32]byte
	_ [0 - unsafe.Offsetof(SectionDesc{}.Offset)]byte
	_ [unsafe.Offsetof(SectionDesc{}.Offset) - 0]byte
	_ [8 - unsafe.Offsetof(SectionDesc{}.Length)]byte
	_ [unsafe.Offsetof(SectionDesc{}.Length) - 8]byte
	_ [16 - unsafe.Offsetof(SectionDesc{}.XXH64)]byte
	_ [unsafe.Offsetof(SectionDesc{}.XXH64) - 16]byte
	_ [24 - unsafe.Offsetof(SectionDesc{}.CRC32C)]byte
	_ [unsafe.Offsetof(SectionDesc{}.CRC32C) - 24]byte
	_ [28 - unsafe.Offsetof(SectionDesc{}.Flags)]byte
	_ [unsafe.Offsetof(SectionDesc{}.Flags) - 28]byte

	// FileHeader: exact 768 bytes with verified critical field offsets.
	_ [uintptr(HeaderSize) - unsafe.Sizeof(FileHeader{})]byte
	_ [unsafe.Sizeof(FileHeader{}) - uintptr(HeaderSize)]byte
	_ [0 - unsafe.Offsetof(FileHeader{}.Magic)]byte
	_ [unsafe.Offsetof(FileHeader{}.Magic) - 0]byte
	_ [16 - unsafe.Offsetof(FileHeader{}.Generation)]byte
	_ [unsafe.Offsetof(FileHeader{}.Generation) - 16]byte
	_ [24 - unsafe.Offsetof(FileHeader{}.HashSeed)]byte
	_ [unsafe.Offsetof(FileHeader{}.HashSeed) - 24]byte
	_ [32 - unsafe.Offsetof(FileHeader{}.FileSize)]byte
	_ [unsafe.Offsetof(FileHeader{}.FileSize) - 32]byte
	_ [72 - unsafe.Offsetof(FileHeader{}.OutEdgeCount)]byte
	_ [unsafe.Offsetof(FileHeader{}.OutEdgeCount) - 72]byte
	_ [88 - unsafe.Offsetof(FileHeader{}.NodeCount)]byte
	_ [unsafe.Offsetof(FileHeader{}.NodeCount) - 88]byte
	_ [112 - unsafe.Offsetof(FileHeader{}.NormalizerHash)]byte
	_ [unsafe.Offsetof(FileHeader{}.NormalizerHash) - 112]byte
	_ [headerBaseSHAOff - unsafe.Offsetof(FileHeader{}.BaseContentSHA256)]byte
	_ [unsafe.Offsetof(FileHeader{}.BaseContentSHA256) - headerBaseSHAOff]byte
	_ [headerBaseSHAEnd - unsafe.Offsetof(FileHeader{}.Sections)]byte
	_ [unsafe.Offsetof(FileHeader{}.Sections) - headerBaseSHAEnd]byte
	_ [headerCRC32COff - unsafe.Offsetof(FileHeader{}.HeaderCRC32C)]byte
	_ [unsafe.Offsetof(FileHeader{}.HeaderCRC32C) - headerCRC32COff]byte

	// PayloadRankBlock: exact 16 bytes.
	_ [16 - unsafe.Sizeof(PayloadRankBlock{})]byte
	_ [unsafe.Sizeof(PayloadRankBlock{}) - 16]byte
	_ [0 - unsafe.Offsetof(PayloadRankBlock{}.Mask)]byte
	_ [unsafe.Offsetof(PayloadRankBlock{}.Mask) - 0]byte
	_ [8 - unsafe.Offsetof(PayloadRankBlock{}.Base)]byte
	_ [unsafe.Offsetof(PayloadRankBlock{}.Base) - 8]byte

	// PayloadHeader: exact 512 bytes with verified field offsets.
	_ [uintptr(PayloadHeaderSize) - unsafe.Sizeof(PayloadHeader{})]byte
	_ [unsafe.Sizeof(PayloadHeader{}) - uintptr(PayloadHeaderSize)]byte
	_ [0 - unsafe.Offsetof(PayloadHeader{}.PayloadEdgeCount)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.PayloadEdgeCount) - 0]byte
	_ [8 - unsafe.Offsetof(PayloadHeader{}.Flags)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.Flags) - 8]byte
	_ [12 - unsafe.Offsetof(PayloadHeader{}.Reserved0)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.Reserved0) - 12]byte
	_ [16 - unsafe.Offsetof(PayloadHeader{}.Widths)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.Widths) - 16]byte
	_ [272 - unsafe.Offsetof(PayloadHeader{}.Sections)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.Sections) - 272]byte
	_ [432 - unsafe.Offsetof(PayloadHeader{}.Reserved1)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.Reserved1) - 432]byte
	_ [payloadHeaderCRC32COff - unsafe.Offsetof(PayloadHeader{}.PayloadHeaderCRC32C)]byte
	_ [unsafe.Offsetof(PayloadHeader{}.PayloadHeaderCRC32C) - payloadHeaderCRC32COff]byte

	// 64-bit atomic lifetime fields must be 8-byte aligned on 32-bit (386) targets.
	_ [0 - (unsafe.Offsetof(Reader{}.pinState) % 8)]byte
	_ [0 - (unsafe.Offsetof(DeltaOverlay{}.pinState) % 8)]byte
)

var hostLittleEndian = func() bool {
	var v uint16 = 0x0102
	return *(*byte)(unsafe.Pointer(&v)) == 0x02
}()

// bytesAligned reports whether the first byte of b is aligned to align bytes.
func bytesAligned(b []byte, align uintptr) bool {
	if len(b) == 0 || align <= 1 {
		return true
	}
	return uintptr(unsafe.Pointer(&b[0]))%align == 0
}

// sliceAddrRange returns the half-open virtual address interval [base, end)
// occupied by b for address-scoped memory-fault classification.
func sliceAddrRange(b []byte) (uintptr, uintptr) {
	if len(b) == 0 {
		return 0, 0
	}
	base := uintptr(unsafe.Pointer(&b[0]))
	return base, base + uintptr(len(b))
}

// unsafeSlice3 projects a validated, naturally aligned little-endian byte slice
// into a read-only 3-index typed slice with cap == len == n so callers can
// never append into read-only mapped memory (preventing SIGBUS on Darwin/Unix).
func unsafeSlice3[T any](raw []byte, n int) ([]T, error) {
	if n == 0 {
		return nil, nil
	}
	var zero T
	elemSize := int(unsafe.Sizeof(zero))
	elemAlign := int(unsafe.Alignof(zero))
	if n < 0 || elemSize <= 0 || n > math.MaxInt/elemSize {
		return nil, ErrCorrupt
	}
	need := n * elemSize
	if len(raw) < need {
		return nil, ErrCorrupt
	}
	ptr := unsafe.Pointer(&raw[0])
	if uintptr(ptr)%uintptr(elemAlign) != 0 {
		return nil, ErrBadAlignment
	}
	s := unsafe.Slice((*T)(ptr), n)
	return s[:n:n], nil
}
