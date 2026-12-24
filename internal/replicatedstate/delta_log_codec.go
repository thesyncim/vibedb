package replicatedstate

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	vrl1Magic             uint32 = 0x314c5256 // "VRL1" little-endian
	vrl1Version           uint8  = 1
	vrl1HeaderBytes              = 16
	vrl1TrailerBytes             = 4
	vrl1EntryHeaderBytes         = 7
	vrl1XORHeaderBytes           = 8  // baseCRC32C (4) + baseLen (4)
	vrl1SpanHeaderBytes          = 4  // off (2) + len (2)
	vrl1ResizeHeaderBytes        = 12 // baseCRC32C (4) + prefix (4) + oldMidLen (4)
	vrl1SpanGapMergeBytes        = 4
	vrl1MaxSpanOffset            = 0xffff
	vrl1MaxKeyBytes              = 0xffff
	vrl1MaxEntries               = 0xffff
)

var (
	// ErrVRL1Corrupt reports a structurally malformed or truncated VRL1 frame.
	ErrVRL1Corrupt = errors.New("vibedb: vrl1 frame corrupt")
	// ErrVRL1BadMagic reports an unrecognized VRL1 frame magic.
	ErrVRL1BadMagic = errors.New("vibedb: vrl1 bad magic")
	// ErrVRL1UnsupportedVersion reports an unsupported VRL1 format version.
	ErrVRL1UnsupportedVersion = errors.New("vibedb: vrl1 unsupported version")
	// ErrVRL1ChecksumMismatch reports a Castagnoli CRC32C verification failure.
	ErrVRL1ChecksumMismatch = errors.New("vibedb: vrl1 checksum mismatch")
	// ErrVRL1BaseMismatch reports that a follower's base row does not match the delta header.
	ErrVRL1BaseMismatch = errors.New("vibedb: vrl1 base row mismatch")
	// ErrVRL1InvalidMutation reports an invalid input mutation passed to VRL1Encoder.
	ErrVRL1InvalidMutation = errors.New("vibedb: vrl1 invalid mutation")
	// ErrVRL1Overflow reports a 32-bit length or frame size overflow.
	ErrVRL1Overflow = errors.New("vibedb: vrl1 size overflow")
)

// VRL1Op identifies the operation encoded by a single VRL1 log entry.
type VRL1Op uint8

const (
	// VRL1OpInsert creates a row with full payload bytes.
	VRL1OpInsert VRL1Op = 1
	// VRL1OpDelete removes a row (payload must be empty).
	VRL1OpDelete VRL1Op = 2
	// VRL1OpRaw replaces a row with full payload bytes.
	VRL1OpRaw VRL1Op = 3
	// VRL1OpSpanXOR applies changed-span XOR deltas to an equal-length base row.
	VRL1OpSpanXOR VRL1Op = 4
	// VRL1OpResizeDiff applies a prefix/suffix replacement diff to a base row.
	VRL1OpResizeDiff VRL1Op = 5
)

// VRL1Mutation is one logical replicated mutation submitted to VRL1Encoder.
// For updates (Op == VRL1OpRaw) with HasOld == true, the encoder races SpanXOR
// (when len(Old) == len(New)) or ResizeDiff against Raw and emits the delta
// only when it is strictly smaller than New.
type VRL1Mutation struct {
	Op     VRL1Op
	HasOld bool
	Key    []byte
	Old    []byte
	New    []byte
}

// VRL1BatchStats reports wire size and per-op encoding breakdown for one batch.
type VRL1BatchStats struct {
	Entries         int
	RawBytes        uint64
	EncodedBytes    uint64
	SpanXORCount    int
	ResizeDiffCount int
	RawCount        int
	InsertCount     int
	DeleteCount     int
}

// VRL1FrameHeader holds validated metadata parsed from a VRL1 batch frame.
type VRL1FrameHeader struct {
	Version    uint8
	Flags      uint8
	EntryCount uint16
	BodyBytes  uint32
	RawBytes   uint32
}

// VRL1DecodedEntry borrows Key and Payload directly from the validated VRL1 frame.
type VRL1DecodedEntry struct {
	Op      VRL1Op
	Key     []byte
	Payload []byte
}

// VRL1Encoder deterministically encodes mutation batches into CRC32C-verified
// VRL1 frames while reusing internal scratch across calls.
type VRL1Encoder struct {
	scratch []byte
}

// AppendBatch encodes mutations as one VRL1 frame appended to dst.
func (e *VRL1Encoder) AppendBatch(dst []byte, mutations []VRL1Mutation) ([]byte, VRL1BatchStats, error) {
	var stats VRL1BatchStats
	if len(mutations) > vrl1MaxEntries {
		return dst, stats, ErrVRL1Overflow
	}
	start := len(dst)
	var hdrPad [vrl1HeaderBytes]byte
	dst = append(dst, hdrPad[:]...)
	var logicalRaw uint64

	for i := range mutations {
		m := &mutations[i]
		if len(m.Key) == 0 || len(m.Key) > vrl1MaxKeyBytes {
			return dst[:start], stats, ErrVRL1InvalidMutation
		}
		if uint64(len(m.New)) > uint64(^uint32(0)) || uint64(len(m.Old)) > uint64(^uint32(0)) {
			return dst[:start], stats, ErrVRL1Overflow
		}
		if logicalRaw > ^uint64(0)-uint64(len(m.Key))-uint64(len(m.New)) {
			return dst[:start], stats, ErrVRL1Overflow
		}
		logicalRaw += uint64(len(m.Key)) + uint64(len(m.New))

		op := m.Op
		payload := m.New
		switch op {
		case VRL1OpInsert:
			stats.InsertCount++
		case VRL1OpDelete:
			if len(m.New) != 0 {
				return dst[:start], stats, ErrVRL1InvalidMutation
			}
			payload = nil
			stats.DeleteCount++
		case VRL1OpRaw:
			if m.HasOld {
				baseCRC := crc32.Checksum(m.Old, crc32c.Table)
				if len(m.Old) == len(m.New) && len(m.Old) <= vrl1MaxSpanOffset {
					if enc, ok := e.encodeSpanXOR(m.Old, m.New, baseCRC); ok && len(enc) < len(m.New) {
						op = VRL1OpSpanXOR
						payload = enc
						stats.SpanXORCount++
					} else {
						stats.RawCount++
					}
				} else {
					if enc, ok := e.encodeResizeDiff(m.Old, m.New, baseCRC); ok && len(enc) < len(m.New) {
						op = VRL1OpResizeDiff
						payload = enc
						stats.ResizeDiffCount++
					} else {
						stats.RawCount++
					}
				}
			} else {
				stats.RawCount++
			}
		default:
			return dst[:start], stats, ErrVRL1InvalidMutation
		}

		if uint64(len(payload)) > uint64(^uint32(0)) {
			return dst[:start], stats, ErrVRL1Overflow
		}
		var entryHdr [vrl1EntryHeaderBytes]byte
		entryHdr[0] = byte(op)
		binary.LittleEndian.PutUint16(entryHdr[1:3], uint16(len(m.Key)))
		binary.LittleEndian.PutUint32(entryHdr[3:7], uint32(len(payload)))
		dst = append(dst, entryHdr[:]...)
		dst = append(dst, m.Key...)
		dst = append(dst, payload...)
	}

	bodyLen := uint64(len(dst) - start - vrl1HeaderBytes)
	if bodyLen > uint64(^uint32(0)) || logicalRaw > uint64(^uint32(0)) {
		return dst[:start], stats, ErrVRL1Overflow
	}
	hdr := dst[start : start+vrl1HeaderBytes]
	binary.LittleEndian.PutUint32(hdr[0:4], vrl1Magic)
	hdr[4] = vrl1Version
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(mutations)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(bodyLen))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(logicalRaw))

	sum := crc32.Checksum(dst[start:], crc32c.Table)
	var trailer [vrl1TrailerBytes]byte
	binary.LittleEndian.PutUint32(trailer[:], sum)
	dst = append(dst, trailer[:]...)

	stats.Entries = len(mutations)
	stats.RawBytes = logicalRaw
	stats.EncodedBytes = uint64(len(dst) - start)
	return dst, stats, nil
}

func (e *VRL1Encoder) encodeSpanXOR(oldRow, newRow []byte, baseCRC uint32) ([]byte, bool) {
	n := len(oldRow)
	limit := n
	if limit <= vrl1XORHeaderBytes {
		return nil, false
	}
	dst := e.scratch[:0]
	var baseHdr [vrl1XORHeaderBytes]byte
	binary.LittleEndian.PutUint32(baseHdr[0:4], baseCRC)
	binary.LittleEndian.PutUint32(baseHdr[4:8], uint32(n))
	dst = append(dst, baseHdr[:]...)

	i := 0
	for i < n {
		for i+8 <= n {
			ow := binary.LittleEndian.Uint64(oldRow[i:])
			nw := binary.LittleEndian.Uint64(newRow[i:])
			if ow != nw {
				i += bits.TrailingZeros64(ow^nw) >> 3
				break
			}
			i += 8
		}
		for i < n && oldRow[i] == newRow[i] {
			i++
		}
		if i >= n {
			break
		}
		start := i
		sameRun := 0
		end := i
		for i < n {
			if oldRow[i] != newRow[i] {
				end = i + 1
				sameRun = 0
				i++
				continue
			}
			sameRun++
			if sameRun > vrl1SpanGapMergeBytes {
				break
			}
			i++
		}
		spanLen := end - start
		if len(dst)+vrl1SpanHeaderBytes+spanLen >= limit {
			e.scratch = dst[:0]
			return nil, false
		}
		var hdr [vrl1SpanHeaderBytes]byte
		binary.LittleEndian.PutUint16(hdr[0:2], uint16(start))
		binary.LittleEndian.PutUint16(hdr[2:4], uint16(spanLen))
		dst = append(dst, hdr[:]...)
		for k := start; k < end; k++ {
			dst = append(dst, oldRow[k]^newRow[k])
		}
	}
	e.scratch = dst
	return dst, true
}

func (e *VRL1Encoder) encodeResizeDiff(oldRow, newRow []byte, baseCRC uint32) ([]byte, bool) {
	if len(newRow) <= vrl1ResizeHeaderBytes {
		return nil, false
	}
	prefix := 0
	minLen := min(len(oldRow), len(newRow))
	for prefix+8 <= minLen {
		ow := binary.LittleEndian.Uint64(oldRow[prefix:])
		nw := binary.LittleEndian.Uint64(newRow[prefix:])
		if ow != nw {
			prefix += bits.TrailingZeros64(ow^nw) >> 3
			break
		}
		prefix += 8
	}
	for prefix < minLen && oldRow[prefix] == newRow[prefix] {
		prefix++
	}
	maxSuffix := min(len(oldRow)-prefix, len(newRow)-prefix)
	suffix := 0
	for suffix+8 <= maxSuffix {
		ow := binary.LittleEndian.Uint64(oldRow[len(oldRow)-suffix-8:])
		nw := binary.LittleEndian.Uint64(newRow[len(newRow)-suffix-8:])
		if ow != nw {
			suffix += bits.LeadingZeros64(ow^nw) >> 3
			break
		}
		suffix += 8
	}
	for suffix < maxSuffix && oldRow[len(oldRow)-1-suffix] == newRow[len(newRow)-1-suffix] {
		suffix++
	}
	oldMidLen := len(oldRow) - prefix - suffix
	newMidLen := len(newRow) - prefix - suffix
	if uint64(prefix) > uint64(^uint32(0)) || uint64(oldMidLen) > uint64(^uint32(0)) {
		return nil, false
	}
	if vrl1ResizeHeaderBytes+newMidLen >= len(newRow) {
		return nil, false
	}
	dst := e.scratch[:0]
	var hdr [vrl1ResizeHeaderBytes]byte
	binary.LittleEndian.PutUint32(hdr[0:4], baseCRC)
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(prefix))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(oldMidLen))
	dst = append(dst, hdr[:]...)
	dst = append(dst, newRow[prefix:prefix+newMidLen]...)
	e.scratch = dst
	return dst, true
}

// VRL1Decoder validates and streams entries from a VRL1 batch frame with zero allocations.
type VRL1Decoder struct {
	body      []byte
	pos       int
	remaining uint16
}

// Open verifies magic, version, flags, CRC32C, and complete entry framing before
// exposing entries for sequential replay.
func (d *VRL1Decoder) Open(frame []byte) (VRL1FrameHeader, error) {
	var hdr VRL1FrameHeader
	if len(frame) < vrl1HeaderBytes+vrl1TrailerBytes {
		return hdr, ErrVRL1Corrupt
	}
	if binary.LittleEndian.Uint32(frame[0:4]) != vrl1Magic {
		return hdr, ErrVRL1BadMagic
	}
	version := frame[4]
	if version != vrl1Version {
		return hdr, ErrVRL1UnsupportedVersion
	}
	flags := frame[5]
	if flags != 0 {
		return hdr, ErrVRL1Corrupt
	}
	entryCount := binary.LittleEndian.Uint16(frame[6:8])
	bodyBytes := binary.LittleEndian.Uint32(frame[8:12])
	rawBytes := binary.LittleEndian.Uint32(frame[12:16])

	expectedLen := uint64(vrl1HeaderBytes) + uint64(bodyBytes) + uint64(vrl1TrailerBytes)
	if uint64(len(frame)) != expectedLen {
		return hdr, ErrVRL1Corrupt
	}
	crcOff := len(frame) - vrl1TrailerBytes
	wantCRC := binary.LittleEndian.Uint32(frame[crcOff:])
	if crc32.Checksum(frame[:crcOff], crc32c.Table) != wantCRC {
		return hdr, ErrVRL1ChecksumMismatch
	}

	body := frame[vrl1HeaderBytes:crcOff]
	if err := validateVRL1Body(body, entryCount); err != nil {
		return hdr, err
	}
	d.body = body
	d.pos = 0
	d.remaining = entryCount
	return VRL1FrameHeader{
		Version:    version,
		Flags:      flags,
		EntryCount: entryCount,
		BodyBytes:  bodyBytes,
		RawBytes:   rawBytes,
	}, nil
}

func validateVRL1Body(body []byte, entryCount uint16) error {
	pos := 0
	for range entryCount {
		if uint64(pos)+vrl1EntryHeaderBytes > uint64(len(body)) {
			return ErrVRL1Corrupt
		}
		op := VRL1Op(body[pos])
		keyLen := int(binary.LittleEndian.Uint16(body[pos+1 : pos+3]))
		payloadLen := uint64(binary.LittleEndian.Uint32(body[pos+3 : pos+7]))
		pos += vrl1EntryHeaderBytes
		if keyLen == 0 {
			return ErrVRL1Corrupt
		}
		next := uint64(pos) + uint64(keyLen) + payloadLen
		if next > uint64(len(body)) {
			return ErrVRL1Corrupt
		}
		switch op {
		case VRL1OpInsert, VRL1OpRaw:
		case VRL1OpDelete:
			if payloadLen != 0 {
				return ErrVRL1Corrupt
			}
		case VRL1OpSpanXOR:
			if payloadLen < vrl1XORHeaderBytes {
				return ErrVRL1Corrupt
			}
		case VRL1OpResizeDiff:
			if payloadLen < vrl1ResizeHeaderBytes {
				return ErrVRL1Corrupt
			}
		default:
			return ErrVRL1Corrupt
		}
		pos = int(next)
	}
	if pos != len(body) {
		return ErrVRL1Corrupt
	}
	return nil
}

// Next decodes the next entry from the opened frame without copying key or payload bytes.
func (d *VRL1Decoder) Next(entry *VRL1DecodedEntry) (bool, error) {
	if d.remaining == 0 {
		return false, nil
	}
	if uint64(d.pos)+vrl1EntryHeaderBytes > uint64(len(d.body)) {
		return false, ErrVRL1Corrupt
	}
	op := VRL1Op(d.body[d.pos])
	keyLen := int(binary.LittleEndian.Uint16(d.body[d.pos+1 : d.pos+3]))
	payloadLen := int(binary.LittleEndian.Uint32(d.body[d.pos+3 : d.pos+7]))
	keyStart := d.pos + vrl1EntryHeaderBytes
	payloadStart := keyStart + keyLen
	payloadEnd := payloadStart + payloadLen
	if payloadEnd > len(d.body) || payloadEnd < d.pos {
		return false, ErrVRL1Corrupt
	}
	entry.Op = op
	entry.Key = d.body[keyStart:payloadStart:payloadStart]
	entry.Payload = d.body[payloadStart:payloadEnd:payloadEnd]
	d.pos = payloadEnd
	d.remaining--
	return true, nil
}

// ApplyVRL1Entry deterministically applies entry against oldRow into dst.
// When dst already has sufficient capacity, no heap allocations occur.
func ApplyVRL1Entry(dst []byte, entry VRL1DecodedEntry, oldRow []byte, hasOld bool) ([]byte, bool, error) {
	switch entry.Op {
	case VRL1OpInsert, VRL1OpRaw:
		return append(dst[:0], entry.Payload...), true, nil
	case VRL1OpDelete:
		if len(entry.Payload) != 0 {
			return dst[:0], false, ErrVRL1Corrupt
		}
		return dst[:0], false, nil
	case VRL1OpSpanXOR:
		if !hasOld || len(entry.Payload) < vrl1XORHeaderBytes {
			return dst[:0], false, ErrVRL1BaseMismatch
		}
		wantCRC := binary.LittleEndian.Uint32(entry.Payload[0:4])
		wantLen := uint64(binary.LittleEndian.Uint32(entry.Payload[4:8]))
		if uint64(len(oldRow)) != wantLen || crc32.Checksum(oldRow, crc32c.Table) != wantCRC {
			return dst[:0], false, ErrVRL1BaseMismatch
		}
		if cap(dst) < len(oldRow) {
			dst = make([]byte, len(oldRow))
		} else {
			dst = dst[:len(oldRow)]
		}
		copy(dst, oldRow)
		pos := vrl1XORHeaderBytes
		prevEnd := 0
		for pos < len(entry.Payload) {
			if pos+vrl1SpanHeaderBytes > len(entry.Payload) {
				return dst[:0], false, ErrVRL1Corrupt
			}
			off := int(binary.LittleEndian.Uint16(entry.Payload[pos : pos+2]))
			spanLen := int(binary.LittleEndian.Uint16(entry.Payload[pos+2 : pos+4]))
			pos += vrl1SpanHeaderBytes
			if spanLen == 0 || off < prevEnd || pos+spanLen > len(entry.Payload) || off+spanLen > len(dst) {
				return dst[:0], false, ErrVRL1Corrupt
			}
			xorBytes := entry.Payload[pos : pos+spanLen]
			target := dst[off : off+spanLen]
			for k := range spanLen {
				target[k] ^= xorBytes[k]
			}
			prevEnd = off + spanLen
			pos += spanLen
		}
		return dst, true, nil
	case VRL1OpResizeDiff:
		if !hasOld || len(entry.Payload) < vrl1ResizeHeaderBytes {
			return dst[:0], false, ErrVRL1BaseMismatch
		}
		wantCRC := binary.LittleEndian.Uint32(entry.Payload[0:4])
		prefixU64 := uint64(binary.LittleEndian.Uint32(entry.Payload[4:8]))
		oldMidLenU64 := uint64(binary.LittleEndian.Uint32(entry.Payload[8:12]))
		newMid := entry.Payload[vrl1ResizeHeaderBytes:]
		oldLenU64 := uint64(len(oldRow))
		if prefixU64 > oldLenU64 || oldMidLenU64 > oldLenU64-prefixU64 {
			return dst[:0], false, ErrVRL1Corrupt
		}
		if crc32.Checksum(oldRow, crc32c.Table) != wantCRC {
			return dst[:0], false, ErrVRL1BaseMismatch
		}
		newLenU64 := oldLenU64 - oldMidLenU64 + uint64(len(newMid))
		if newLenU64 > uint64(^uint(0)>>1) {
			return dst[:0], false, ErrVRL1Overflow
		}
		prefix := int(prefixU64)
		oldMidLen := int(oldMidLenU64)
		newLen := int(newLenU64)
		if cap(dst) < newLen {
			dst = make([]byte, newLen)
		} else {
			dst = dst[:newLen]
		}
		copy(dst[:prefix], oldRow[:prefix])
		copy(dst[prefix:prefix+len(newMid)], newMid)
		copy(dst[prefix+len(newMid):], oldRow[prefix+oldMidLen:])
		return dst, true, nil
	default:
		return dst[:0], false, ErrVRL1Corrupt
	}
}
