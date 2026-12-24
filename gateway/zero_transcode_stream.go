package gateway

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// VZT1 ("Vibe Zero-Transcode v1") is a zero-copy, zero-unsafe, CRC32C-protected
// columnar tunnel bridging encoded storage chunks (VPK/VCS1/raw typed streams
// or validated CWPT passthrough frames) directly onto the wire without row
// materialization, JSON encoding, or intermediate heap copies.
//
// Wire layout (all integers little-endian):
//
//	Header (32 bytes):
//	  [0:4]   magic      = "VZT1"
//	  [4]     version    = 1 (uint8)
//	  [5]     flags      = uint8 (VZT1Flag*)
//	  [6:8]   colCount   = uint16
//	  [8:12]  rowCount   = uint32
//	  [12:16] keepRows   = uint32 (popcount(selMask) if VZT1FlagHasSelMask, else rowCount)
//	  [16:20] chunkSeq   = uint32
//	  [20:24] metaLen    = uint32 (pushdown section + colCount*20 descriptors)
//	  [24:28] payloadLen = uint32 (contiguous raw column null masks + payloads)
//	  [28:32] headerCRC  = uint32 (Castagnoli CRC32C of header[0:28])
//
//	Optional pushdown section (inside metaLen, ordered by flag bit):
//	  VZT1FlagHasSelMask: ceil(rowCount/8) bytes (LSB-first; unused high bits must be 0)
//	  VZT1FlagHasBloom:   magic("DBL1",4B) | kHashes(u8) | reserved(u8=0) |
//	                      blockCount(u16) | bloomLen(u32) | bloomBytes(bloomLen)
//	  VZT1FlagHasBWV1:    bwv1Len(u32) | bwv1Bytes(bwv1Len)
//
//	Column descriptors (colCount * 20 bytes inside metaLen):
//	  [0]     encoding   = uint8 (VZT1Encoding or storeio.RawStreamKind)
//	  [1]     subKind    = uint8
//	  [2]     colFlags   = uint8 (VZT1ColFlag*)
//	  [3]     reserved   = uint8 (must be 0)
//	  [4:8]   nullOff    = uint32 (offset within payload; 0 when no null mask)
//	  [8:12]  nullLen    = uint32 (ceil(rowCount/8) when VZT1ColFlagHasNullMask, else 0)
//	  [12:16] dataOff    = uint32 (offset within payload)
//	  [16:20] dataLen    = uint32 (raw encoded column payload byte length)
//
//	Payload (payloadLen bytes):
//	  Concatenated column null masks and raw payloads in strictly monotonic
//	  non-overlapping descriptor order.
//
//	Trailer (4 bytes):
//	  frameCRC = uint32 (Castagnoli CRC32C of frame[0 : 32 + metaLen + payloadLen])
const (
	vzt1Magic0 = 'V'
	vzt1Magic1 = 'Z'
	vzt1Magic2 = 'T'
	vzt1Magic3 = '1'

	vzt1BloomMagic0 = 'D'
	vzt1BloomMagic1 = 'B'
	vzt1BloomMagic2 = 'L'
	vzt1BloomMagic3 = '1'

	vzt1Version         byte = 1
	vzt1HeaderLen            = 32
	vzt1HeaderCRCOff         = 28
	vzt1TrailerLen           = 4
	vzt1ColDescLen           = 20
	vzt1BloomHdrLen          = 12
	vzt1BWV1HdrLen           = 4
	vzt1DefaultMaxFrame      = 64 << 20 // 64 MiB
)

// VZT1 frame header flags.
const (
	// VZT1FlagHasSelMask marks an LSB-first row-selection bitmask in the pushdown section.
	VZT1FlagHasSelMask uint8 = 1 << iota
	// VZT1FlagHasBloom marks a DBLM1 bloom filter mask section in the pushdown header.
	VZT1FlagHasBloom
	// VZT1FlagHasBWV1 marks a validated BWV1 byte-slice predicate payload in the pushdown header.
	VZT1FlagHasBWV1
	// VZT1FlagCWPTPayload indicates column payloads wrap validated CWPT passthrough frames.
	VZT1FlagCWPTPayload
	// VZT1FlagFinalChunk marks the terminal chunk in a multi-chunk VZT1 stream.
	VZT1FlagFinalChunk

	vzt1KnownFlags = VZT1FlagHasSelMask | VZT1FlagHasBloom | VZT1FlagHasBWV1 |
		VZT1FlagCWPTPayload | VZT1FlagFinalChunk
)

// VZT1 per-column descriptor flags.
const (
	// VZT1ColFlagHasNullMask indicates NullMask carries ceil(rowCount/8) LSB-first null bits.
	VZT1ColFlagHasNullMask uint8 = 1 << iota
	// VZT1ColFlagEmpty indicates a column with zero payload bytes (e.g. empty chunk or absent column).
	VZT1ColFlagEmpty
	// VZT1ColFlagAllNull indicates every row in the column is NULL (Data must be empty).
	VZT1ColFlagAllNull

	vzt1KnownColFlags = VZT1ColFlagHasNullMask | VZT1ColFlagEmpty | VZT1ColFlagAllNull
)

// VZT1 encoding tags share low values with storeio.RawStreamKind (0..10) and
// define raw typed columnar encodings in [0x80..0x8F].
const (
	VZT1EncRawI64    uint8 = 0x80
	VZT1EncRawF64    uint8 = 0x81
	VZT1EncRawU32    uint8 = 0x82
	VZT1EncRawBool   uint8 = 0x83
	VZT1EncRawBytes  uint8 = 0x84
	VZT1EncCWPTFrame uint8 = 0x85
)

var (
	vzt1CRC32CTable = crc32c.Table

	ErrVZT1Truncated     = errors.New("gateway: VZT1 frame truncated")
	ErrVZT1BadMagic      = errors.New("gateway: VZT1 bad magic")
	ErrVZT1BadVersion    = errors.New("gateway: VZT1 unsupported version")
	ErrVZT1BadFlags      = errors.New("gateway: VZT1 unknown flags")
	ErrVZT1BadCRC        = errors.New("gateway: VZT1 CRC32C mismatch")
	ErrVZT1Overflow      = errors.New("gateway: VZT1 length overflow")
	ErrVZT1BadPushdown   = errors.New("gateway: VZT1 invalid pushdown section")
	ErrVZT1BadDescriptor = errors.New("gateway: VZT1 invalid column descriptor")
	ErrVZT1LimitExceeded = errors.New("gateway: VZT1 frame exceeds configured limits")
	ErrVZT1BadSequence   = errors.New("gateway: VZT1 unexpected chunk sequence")
)

// VZT1Limits bounds untrusted VZT1 frames during decode. Zero fields use safe defaults.
type VZT1Limits struct {
	MaxRows         uint32
	MaxCols         uint16
	MaxMetaBytes    uint32
	MaxPayloadBytes uint32
	MaxFrameBytes   int
}

func (l VZT1Limits) maxFrameBytes() int {
	if l.MaxFrameBytes > 0 {
		return l.MaxFrameBytes
	}
	return vzt1DefaultMaxFrame
}

// VZT1ColumnInput describes one encoded column payload to write into a VZT1 frame.
type VZT1ColumnInput struct {
	Encoding uint8
	SubKind  uint8
	Flags    uint8
	NullMask []byte // optional LSB-first bitmap, length ceil(RowCount/8)
	Data     []byte // raw encoded column bytes (VPK/VCS1/raw/CWPT); borrowed during encode
}

// VZT1ChunkSpec specifies one VZT1 frame to encode via EncodeVZT1Into.
type VZT1ChunkSpec struct {
	Cols        []VZT1ColumnInput
	RowCount    uint32
	ChunkSeq    uint32
	Flags       uint8 // caller may set VZT1FlagCWPTPayload / VZT1FlagFinalChunk
	SelMask     []byte
	Bloom       []byte // optional DBLM1 bloom filter mask bytes
	BloomK      uint8
	BloomBlocks uint16
	BWV1        []byte // optional BWV1 serialized column bytes (validated via storeio.OpenBWV1View)
}

// VZT1ColumnView exposes zero-copy borrowed slices into the caller's wire buffer.
type VZT1ColumnView struct {
	Encoding uint8
	SubKind  uint8
	Flags    uint8
	NullMask []byte
	Data     []byte
}

// IsNull reports whether row is marked NULL in NullMask (or VZT1ColFlagAllNull is set).
func (c *VZT1ColumnView) IsNull(row uint32) bool {
	if c.Flags&VZT1ColFlagAllNull != 0 {
		return true
	}
	if len(c.NullMask) == 0 {
		return false
	}
	idx := row >> 3
	if uint64(idx) >= uint64(len(c.NullMask)) {
		return false
	}
	return (c.NullMask[idx]>>(row&7))&1 != 0
}

// VZT1FrameView holds decoded metadata and zero-copy column views over a validated
// VZT1 frame. Reusing the same VZT1FrameView across DecodeVZT1ViewInto calls
// allocates 0 bytes / 0 allocs warm.
type VZT1FrameView struct {
	Version     uint8
	Flags       uint8
	ColCount    uint16
	RowCount    uint32
	KeepRows    uint32
	ChunkSeq    uint32
	SelMask     []byte
	Bloom       []byte
	BloomK      uint8
	BloomBlocks uint16
	BWV1        []byte
	Cols        []VZT1ColumnView
	RawFrame    []byte
	Consumed    int
}

func (v *VZT1FrameView) reset() {
	cols := v.Cols[:0]
	*v = VZT1FrameView{Cols: cols}
}

// ShouldSkipChunk reports whether a pushdown selection mask eliminates every row
// in this chunk so downstream consumers can skip decoding all column payloads.
func (v *VZT1FrameView) ShouldSkipChunk() bool {
	return v.Flags&VZT1FlagHasSelMask != 0 && v.KeepRows == 0
}

// IsCWPTPayload reports whether the frame wraps validated CWPT passthrough frames.
func (v *VZT1FrameView) IsCWPTPayload() bool { return v.Flags&VZT1FlagCWPTPayload != 0 }

// IsFinalChunk reports whether the frame is the terminal chunk of a stream.
func (v *VZT1FrameView) IsFinalChunk() bool { return v.Flags&VZT1FlagFinalChunk != 0 }

// IsSelected reports whether row passes the pushdown selection mask (always true when absent).
func (v *VZT1FrameView) IsSelected(row uint32) bool {
	if row >= v.RowCount {
		return false
	}
	if v.Flags&VZT1FlagHasSelMask == 0 {
		return true
	}
	return (v.SelMask[row>>3]>>(row&7))&1 != 0
}

// ForEachSelected invokes fn for every selected row index in ascending order using
// 64-bit word TrailingZeros64 iteration without allocating.
func (v *VZT1FrameView) ForEachSelected(fn func(row uint32)) {
	if v.RowCount == 0 || fn == nil {
		return
	}
	if v.Flags&VZT1FlagHasSelMask == 0 {
		for r := uint32(0); r < v.RowCount; r++ {
			fn(r)
		}
		return
	}
	if v.KeepRows == 0 {
		return
	}
	mask := v.SelMask
	i := 0
	for i+8 <= len(mask) {
		w := binary.LittleEndian.Uint64(mask[i : i+8])
		base := uint32(i << 3)
		for w != 0 {
			tz := uint32(bits.TrailingZeros64(w))
			r := base + tz
			if r < v.RowCount {
				fn(r)
			}
			w &= w - 1
		}
		i += 8
	}
	for ; i < len(mask); i++ {
		b := mask[i]
		base := uint32(i << 3)
		for b != 0 {
			tz := uint32(bits.TrailingZeros8(b))
			r := base + tz
			if r < v.RowCount {
				fn(r)
			}
			b &= b - 1
		}
	}
}

// OpenBWV1 opens the embedded BWV1 byte-slice predicate column without copying.
func (v *VZT1FrameView) OpenBWV1() (storeio.BWV1Column, bool, error) {
	if v.Flags&VZT1FlagHasBWV1 == 0 {
		return storeio.BWV1Column{}, false, nil
	}
	col, err := storeio.OpenBWV1View(v.BWV1)
	if err != nil {
		return storeio.BWV1Column{}, false, err
	}
	return col, true, nil
}

// ScanCWPTColumn validates a wrapped CWPT passthrough column using colwire.ScanPassthroughStream
// without copying or allocating.
func (v *VZT1FrameView) ScanCWPTColumn(col int, limits colwire.DecodeLimits) (int, error) {
	if col < 0 || col >= len(v.Cols) {
		return 0, ErrVZT1BadDescriptor
	}
	c := &v.Cols[col]
	if c.Encoding != VZT1EncCWPTFrame {
		return 0, ErrVZT1BadDescriptor
	}
	rows, rest, err := colwire.ScanPassthroughStream(c.Data, limits)
	if err != nil || len(rest) != 0 {
		if err == nil {
			err = ErrVZT1BadDescriptor
		}
		return 0, err
	}
	return rows, nil
}

// IsVZT1 reports whether src starts with the 4-byte "VZT1" frame magic.
func IsVZT1(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == vzt1Magic0 && src[1] == vzt1Magic1 &&
		src[2] == vzt1Magic2 && src[3] == vzt1Magic3
}

func vzt1MaskBytes(rows uint32) uint64 {
	return (uint64(rows) + 7) >> 3
}

func vzt1PopcountAndCheckMask(mask []byte, rows uint32) (uint32, bool) {
	want := vzt1MaskBytes(rows)
	if uint64(len(mask)) != want {
		return 0, false
	}
	if rows == 0 {
		return 0, true
	}
	if rem := rows & 7; rem != 0 {
		validBits := byte((1 << rem) - 1)
		if mask[len(mask)-1]&^validBits != 0 {
			return 0, false
		}
	}
	var sum uint64
	i := 0
	for i+8 <= len(mask) {
		sum += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(mask[i : i+8])))
		i += 8
	}
	for ; i < len(mask); i++ {
		sum += uint64(bits.OnesCount8(mask[i]))
	}
	if sum > uint64(rows) {
		return 0, false
	}
	return uint32(sum), true
}

// EncodeVZT1Into appends one CRC32C-protected VZT1 frame to dst using caller-owned
// buffer capacity (0 B/op, 0 allocs/op when dst has sufficient capacity).
func EncodeVZT1Into(dst []byte, spec *VZT1ChunkSpec) ([]byte, error) {
	if spec == nil {
		return dst, ErrVZT1BadDescriptor
	}
	if len(spec.Cols) > math.MaxUint16 {
		return dst, ErrVZT1Overflow
	}
	// Caller-controlled flags may only carry non-structural flags; pushdown flags
	// are derived strictly from the supplied pushdown slices.
	if spec.Flags&^(VZT1FlagCWPTPayload|VZT1FlagFinalChunk) != 0 {
		return dst, ErrVZT1BadFlags
	}
	flags := spec.Flags
	rowCount := spec.RowCount
	keepRows := rowCount
	metaLen := uint64(0)

	if spec.SelMask != nil {
		pop, ok := vzt1PopcountAndCheckMask(spec.SelMask, rowCount)
		if !ok {
			return dst, ErrVZT1BadPushdown
		}
		flags |= VZT1FlagHasSelMask
		keepRows = pop
		metaLen += uint64(len(spec.SelMask))
	}
	if len(spec.Bloom) > 0 {
		if uint64(len(spec.Bloom)) > math.MaxUint32 {
			return dst, ErrVZT1Overflow
		}
		flags |= VZT1FlagHasBloom
		metaLen += vzt1BloomHdrLen + uint64(len(spec.Bloom))
	}
	if len(spec.BWV1) > 0 {
		if uint64(len(spec.BWV1)) > math.MaxUint32 {
			return dst, ErrVZT1Overflow
		}
		if _, err := storeio.OpenBWV1View(spec.BWV1); err != nil {
			return dst, ErrVZT1BadPushdown
		}
		flags |= VZT1FlagHasBWV1
		metaLen += vzt1BWV1HdrLen + uint64(len(spec.BWV1))
	}
	descBytes := uint64(len(spec.Cols)) * vzt1ColDescLen
	if metaLen > math.MaxUint32-descBytes {
		return dst, ErrVZT1Overflow
	}
	metaLen += descBytes

	wantNullBytes := vzt1MaskBytes(rowCount)
	payloadLen := uint64(0)
	for i := range spec.Cols {
		c := &spec.Cols[i]
		if c.Flags&^vzt1KnownColFlags != 0 {
			return dst, ErrVZT1BadDescriptor
		}
		if len(c.NullMask) > 0 || c.Flags&VZT1ColFlagHasNullMask != 0 {
			if uint64(len(c.NullMask)) != wantNullBytes {
				return dst, ErrVZT1BadDescriptor
			}
			if payloadLen > math.MaxUint32-wantNullBytes {
				return dst, ErrVZT1Overflow
			}
			payloadLen += wantNullBytes
		}
		if (c.Flags&VZT1ColFlagAllNull != 0 || c.Flags&VZT1ColFlagEmpty != 0) && len(c.Data) != 0 {
			return dst, ErrVZT1BadDescriptor
		}
		if uint64(len(c.Data)) > math.MaxUint32-payloadLen {
			return dst, ErrVZT1Overflow
		}
		payloadLen += uint64(len(c.Data))
	}

	totalU64 := uint64(vzt1HeaderLen) + metaLen + payloadLen + uint64(vzt1TrailerLen)
	if totalU64 > uint64(math.MaxInt) {
		return dst, ErrVZT1Overflow
	}
	total := int(totalU64)
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]

	// Write header.
	hdr := dst[start : start+vzt1HeaderLen]
	hdr[0] = vzt1Magic0
	hdr[1] = vzt1Magic1
	hdr[2] = vzt1Magic2
	hdr[3] = vzt1Magic3
	hdr[4] = vzt1Version
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(spec.Cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], rowCount)
	binary.LittleEndian.PutUint32(hdr[12:16], keepRows)
	binary.LittleEndian.PutUint32(hdr[16:20], spec.ChunkSeq)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(metaLen))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(payloadLen))
	binary.LittleEndian.PutUint32(hdr[vzt1HeaderCRCOff:vzt1HeaderLen], crc32.Checksum(hdr[:vzt1HeaderCRCOff], vzt1CRC32CTable))

	pos := start + vzt1HeaderLen
	// Pushdown section.
	if flags&VZT1FlagHasSelMask != 0 {
		pos += copy(dst[pos:], spec.SelMask)
	}
	if flags&VZT1FlagHasBloom != 0 {
		dst[pos] = vzt1BloomMagic0
		dst[pos+1] = vzt1BloomMagic1
		dst[pos+2] = vzt1BloomMagic2
		dst[pos+3] = vzt1BloomMagic3
		dst[pos+4] = spec.BloomK
		dst[pos+5] = 0
		binary.LittleEndian.PutUint16(dst[pos+6:pos+8], spec.BloomBlocks)
		binary.LittleEndian.PutUint32(dst[pos+8:pos+12], uint32(len(spec.Bloom)))
		pos += vzt1BloomHdrLen
		pos += copy(dst[pos:], spec.Bloom)
	}
	if flags&VZT1FlagHasBWV1 != 0 {
		binary.LittleEndian.PutUint32(dst[pos:pos+4], uint32(len(spec.BWV1)))
		pos += vzt1BWV1HdrLen
		pos += copy(dst[pos:], spec.BWV1)
	}

	// Column descriptors.
	payCursor := uint32(0)
	for i := range spec.Cols {
		c := &spec.Cols[i]
		cf := c.Flags
		var nullOff, nullLen uint32
		if len(c.NullMask) > 0 || cf&VZT1ColFlagHasNullMask != 0 {
			cf |= VZT1ColFlagHasNullMask
			nullOff = payCursor
			nullLen = uint32(wantNullBytes)
			payCursor += nullLen
		}
		dataOff := payCursor
		dataLen := uint32(len(c.Data))
		if dataLen == 0 {
			dataOff = 0
		} else {
			payCursor += dataLen
		}
		d := dst[pos : pos+vzt1ColDescLen]
		d[0] = c.Encoding
		d[1] = c.SubKind
		d[2] = cf
		d[3] = 0
		binary.LittleEndian.PutUint32(d[4:8], nullOff)
		binary.LittleEndian.PutUint32(d[8:12], nullLen)
		binary.LittleEndian.PutUint32(d[12:16], dataOff)
		binary.LittleEndian.PutUint32(d[16:20], dataLen)
		pos += vzt1ColDescLen
	}

	// Raw column chunk payloads (single copy per column, zero transcoding).
	for i := range spec.Cols {
		c := &spec.Cols[i]
		if len(c.NullMask) > 0 {
			pos += copy(dst[pos:], c.NullMask)
		}
		if len(c.Data) > 0 {
			pos += copy(dst[pos:], c.Data)
		}
	}

	// Frame CRC32C trailer.
	trailerOff := start + total - vzt1TrailerLen
	binary.LittleEndian.PutUint32(dst[trailerOff:trailerOff+vzt1TrailerLen], crc32.Checksum(dst[start:trailerOff], vzt1CRC32CTable))
	return dst, nil
}

// DecodeVZT1ViewInto validates one VZT1 frame at the start of src and populates
// dst with zero-copy views borrowing directly from src. Returns the trailing
// bytes after the frame. On any error, dst is reset and a sentinel error is returned.
func DecodeVZT1ViewInto(src []byte, limits VZT1Limits, dst *VZT1FrameView) ([]byte, error) {
	if dst == nil {
		return nil, ErrVZT1BadDescriptor
	}
	dst.reset()
	if len(src) < vzt1HeaderLen {
		return nil, ErrVZT1Truncated
	}
	if !IsVZT1(src) {
		return nil, ErrVZT1BadMagic
	}
	ver := src[4]
	if ver != vzt1Version {
		return nil, ErrVZT1BadVersion
	}
	flags := src[5]
	if flags&^vzt1KnownFlags != 0 {
		return nil, ErrVZT1BadFlags
	}
	wantHdrCRC := binary.LittleEndian.Uint32(src[vzt1HeaderCRCOff:vzt1HeaderLen])
	if crc32.Checksum(src[:vzt1HeaderCRCOff], vzt1CRC32CTable) != wantHdrCRC {
		return nil, ErrVZT1BadCRC
	}

	colCount := binary.LittleEndian.Uint16(src[6:8])
	rowCount := binary.LittleEndian.Uint32(src[8:12])
	keepRows := binary.LittleEndian.Uint32(src[12:16])
	chunkSeq := binary.LittleEndian.Uint32(src[16:20])
	metaLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	payloadLen := uint64(binary.LittleEndian.Uint32(src[24:28]))

	if limits.MaxCols > 0 && colCount > limits.MaxCols {
		return nil, ErrVZT1LimitExceeded
	}
	if limits.MaxRows > 0 && rowCount > limits.MaxRows {
		return nil, ErrVZT1LimitExceeded
	}
	if limits.MaxMetaBytes > 0 && metaLen > uint64(limits.MaxMetaBytes) {
		return nil, ErrVZT1LimitExceeded
	}
	if limits.MaxPayloadBytes > 0 && payloadLen > uint64(limits.MaxPayloadBytes) {
		return nil, ErrVZT1LimitExceeded
	}

	totalU64 := uint64(vzt1HeaderLen) + metaLen + payloadLen + uint64(vzt1TrailerLen)
	if totalU64 > uint64(limits.maxFrameBytes()) {
		return nil, ErrVZT1LimitExceeded
	}
	if totalU64 > uint64(len(src)) {
		return nil, ErrVZT1Truncated
	}
	total := int(totalU64)
	bodyEnd := total - vzt1TrailerLen
	wantFrameCRC := binary.LittleEndian.Uint32(src[bodyEnd:total])
	if crc32.Checksum(src[:bodyEnd], vzt1CRC32CTable) != wantFrameCRC {
		return nil, ErrVZT1BadCRC
	}

	metaStart := vzt1HeaderLen
	metaEnd := metaStart + int(metaLen)
	payStart := metaEnd
	payEnd := payStart + int(payloadLen)
	meta := src[metaStart:metaEnd]
	payload := src[payStart:payEnd]

	mpos := uint64(0)
	var selMask []byte
	if flags&VZT1FlagHasSelMask != 0 {
		need := vzt1MaskBytes(rowCount)
		if need > uint64(len(meta))-mpos {
			return nil, ErrVZT1BadPushdown
		}
		selMask = meta[mpos : mpos+need]
		pop, ok := vzt1PopcountAndCheckMask(selMask, rowCount)
		if !ok || pop != keepRows {
			return nil, ErrVZT1BadPushdown
		}
		mpos += need
	} else if keepRows != rowCount {
		return nil, ErrVZT1BadPushdown
	}

	var bloom []byte
	var bloomK uint8
	var bloomBlocks uint16
	if flags&VZT1FlagHasBloom != 0 {
		if vzt1BloomHdrLen > uint64(len(meta))-mpos {
			return nil, ErrVZT1BadPushdown
		}
		bh := meta[mpos : mpos+vzt1BloomHdrLen]
		if bh[0] != vzt1BloomMagic0 || bh[1] != vzt1BloomMagic1 ||
			bh[2] != vzt1BloomMagic2 || bh[3] != vzt1BloomMagic3 || bh[5] != 0 {
			return nil, ErrVZT1BadPushdown
		}
		bloomK = bh[4]
		bloomBlocks = binary.LittleEndian.Uint16(bh[6:8])
		bloomLen := uint64(binary.LittleEndian.Uint32(bh[8:12]))
		mpos += vzt1BloomHdrLen
		if bloomLen == 0 || bloomLen > uint64(len(meta))-mpos {
			return nil, ErrVZT1BadPushdown
		}
		bloom = meta[mpos : mpos+bloomLen]
		mpos += bloomLen
	}

	var bwv1 []byte
	if flags&VZT1FlagHasBWV1 != 0 {
		if vzt1BWV1HdrLen > uint64(len(meta))-mpos {
			return nil, ErrVZT1BadPushdown
		}
		blen := uint64(binary.LittleEndian.Uint32(meta[mpos : mpos+4]))
		mpos += vzt1BWV1HdrLen
		if blen == 0 || blen > uint64(len(meta))-mpos {
			return nil, ErrVZT1BadPushdown
		}
		bwv1 = meta[mpos : mpos+blen]
		if _, err := storeio.OpenBWV1View(bwv1); err != nil {
			return nil, ErrVZT1BadPushdown
		}
		mpos += blen
	}

	needDesc := uint64(colCount) * vzt1ColDescLen
	if uint64(len(meta))-mpos != needDesc {
		return nil, ErrVZT1BadDescriptor
	}

	cols := dst.Cols[:0]
	if cap(cols) < int(colCount) {
		cols = make([]VZT1ColumnView, 0, colCount)
	}
	wantNullLen := vzt1MaskBytes(rowCount)
	payCursor := uint64(0)
	for c := 0; c < int(colCount); c++ {
		d := meta[mpos : mpos+vzt1ColDescLen]
		mpos += vzt1ColDescLen
		enc := d[0]
		subKind := d[1]
		cf := d[2]
		if d[3] != 0 || cf&^vzt1KnownColFlags != 0 {
			return nil, ErrVZT1BadDescriptor
		}
		nullOff := uint64(binary.LittleEndian.Uint32(d[4:8]))
		nullLen := uint64(binary.LittleEndian.Uint32(d[8:12]))
		dataOff := uint64(binary.LittleEndian.Uint32(d[12:16]))
		dataLen := uint64(binary.LittleEndian.Uint32(d[16:20]))

		var nullMask []byte
		if cf&VZT1ColFlagHasNullMask != 0 {
			if nullLen != wantNullLen || nullOff != payCursor || nullLen > payloadLen-payCursor {
				return nil, ErrVZT1BadDescriptor
			}
			nullMask = payload[nullOff : nullOff+nullLen]
			payCursor += nullLen
		} else if nullOff != 0 || nullLen != 0 {
			return nil, ErrVZT1BadDescriptor
		}

		if (cf&VZT1ColFlagAllNull != 0 || cf&VZT1ColFlagEmpty != 0) && dataLen != 0 {
			return nil, ErrVZT1BadDescriptor
		}
		var data []byte
		if dataLen > 0 {
			if dataOff != payCursor || dataLen > payloadLen-payCursor {
				return nil, ErrVZT1BadDescriptor
			}
			data = payload[dataOff : dataOff+dataLen]
			payCursor += dataLen
		} else if dataOff != 0 {
			return nil, ErrVZT1BadDescriptor
		}
		cols = append(cols, VZT1ColumnView{
			Encoding: enc,
			SubKind:  subKind,
			Flags:    cf,
			NullMask: nullMask,
			Data:     data,
		})
	}
	if payCursor != payloadLen {
		return nil, ErrVZT1BadDescriptor
	}

	dst.Version = ver
	dst.Flags = flags
	dst.ColCount = colCount
	dst.RowCount = rowCount
	dst.KeepRows = keepRows
	dst.ChunkSeq = chunkSeq
	dst.SelMask = selMask
	dst.Bloom = bloom
	dst.BloomK = bloomK
	dst.BloomBlocks = bloomBlocks
	dst.BWV1 = bwv1
	dst.Cols = cols
	dst.RawFrame = src[:total]
	dst.Consumed = total
	return src[total:], nil
}

// EncodeCWPTAsVZT1Into validates cwptFrame via colwire.ScanPassthroughStream and
// wraps it directly inside a VZT1 frame with VZT1FlagCWPTPayload and optional
// pushdown bitmasks. Zero heap allocations when dst has capacity.
func EncodeCWPTAsVZT1Into(
	dst []byte,
	cwptFrame []byte,
	cwptCols int,
	rowCount, chunkSeq uint32,
	selMask, bloom []byte,
	bloomK uint8,
	bloomBlocks uint16,
	bwv1 []byte,
	final bool,
) ([]byte, error) {
	if cwptCols <= 0 || cwptCols > math.MaxUint16 {
		return dst, ErrVZT1BadDescriptor
	}
	lim := colwire.DecodeLimits{
		Columns: cwptCols,
		Rows:    int(rowCount),
		Cells:   int(rowCount) * cwptCols,
		Bytes:   len(cwptFrame),
	}
	gotRows, rest, err := colwire.ScanPassthroughStream(cwptFrame, lim)
	if err != nil || len(rest) != 0 || uint32(gotRows) != rowCount {
		return dst, ErrVZT1BadDescriptor
	}
	var flags uint8 = VZT1FlagCWPTPayload
	if final {
		flags |= VZT1FlagFinalChunk
	}
	var colArr [1]VZT1ColumnInput
	colArr[0] = VZT1ColumnInput{
		Encoding: VZT1EncCWPTFrame,
		Data:     cwptFrame,
	}
	spec := VZT1ChunkSpec{
		Cols:        colArr[:],
		RowCount:    rowCount,
		ChunkSeq:    chunkSeq,
		Flags:       flags,
		SelMask:     selMask,
		Bloom:       bloom,
		BloomK:      bloomK,
		BloomBlocks: bloomBlocks,
		BWV1:        bwv1,
	}
	return EncodeVZT1Into(dst, &spec)
}

// VZT1StreamWriter encodes a sequence of VZT1 frames using a single reusable buffer.
type VZT1StreamWriter struct {
	buf       []byte
	nextSeq   uint32
	totalRows uint64
	totalKept uint64
	totalRaw  uint64
	finalSent bool
}

// Reset clears sequence counters while retaining the internal frame buffer.
func (w *VZT1StreamWriter) Reset() {
	w.buf = w.buf[:0]
	w.nextSeq = 0
	w.totalRows = 0
	w.totalKept = 0
	w.totalRaw = 0
	w.finalSent = false
}

// WriteChunkInto encodes spec as the next sequential chunk appended to dst.
func (w *VZT1StreamWriter) WriteChunkInto(dst []byte, spec *VZT1ChunkSpec) ([]byte, error) {
	if w.finalSent {
		return dst, ErrVZT1BadSequence
	}
	local := *spec
	local.ChunkSeq = w.nextSeq
	start := len(dst)
	out, err := EncodeVZT1Into(dst, &local)
	if err != nil {
		return dst, err
	}
	w.nextSeq++
	w.totalRows += uint64(local.RowCount)
	if local.SelMask != nil {
		pop, _ := vzt1PopcountAndCheckMask(local.SelMask, local.RowCount)
		w.totalKept += uint64(pop)
	} else {
		w.totalKept += uint64(local.RowCount)
	}
	w.totalRaw += uint64(len(out) - start)
	if local.Flags&VZT1FlagFinalChunk != 0 {
		w.finalSent = true
	}
	return out, nil
}

// WriteChunkTo encodes spec into the writer's reusable buffer and writes it to dst.
func (w *VZT1StreamWriter) WriteChunkTo(dst io.Writer, spec *VZT1ChunkSpec) (int, error) {
	if w.finalSent {
		return 0, ErrVZT1BadSequence
	}
	w.buf = w.buf[:0]
	frame, err := w.WriteChunkInto(w.buf, spec)
	if err != nil {
		return 0, err
	}
	w.buf = frame
	return dst.Write(frame)
}

// Stats returns (chunks, totalRows, totalKept, totalWireBytes).
func (w *VZT1StreamWriter) Stats() (chunks uint32, totalRows, totalKept, totalBytes uint64) {
	return w.nextSeq, w.totalRows, w.totalKept, w.totalRaw
}

// VZT1StreamReader scans consecutive VZT1 frames from a contiguous wire buffer
// with strict sequence enforcement and zero-copy views (0 B/op, 0 allocs/op warm).
type VZT1StreamReader struct {
	rem     []byte
	limits  VZT1Limits
	nextSeq uint32
	done    bool
}

// Reset binds the reader to a new contiguous VZT1 stream buffer.
func (r *VZT1StreamReader) Reset(src []byte, limits VZT1Limits) {
	r.rem = src
	r.limits = limits
	r.nextSeq = 0
	r.done = false
}

// Next decodes the next VZT1 frame into dst. Returns (false, nil) cleanly at end of stream.
func (r *VZT1StreamReader) Next(dst *VZT1FrameView) (bool, error) {
	if r.done || len(r.rem) == 0 {
		return false, nil
	}
	rest, err := DecodeVZT1ViewInto(r.rem, r.limits, dst)
	if err != nil {
		return false, err
	}
	if dst.ChunkSeq != r.nextSeq {
		dst.reset()
		return false, ErrVZT1BadSequence
	}
	r.nextSeq++
	r.rem = rest
	if dst.IsFinalChunk() {
		r.done = true
	}
	return true, nil
}

// Remaining returns unread trailing bytes after the last consumed frame.
func (r *VZT1StreamReader) Remaining() []byte { return r.rem }
