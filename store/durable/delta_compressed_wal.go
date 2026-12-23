package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"
)

const (
	deltaWALMagic = "VDW1"

	deltaWALHeaderSize = 24
	deltaWALCRCSize    = 4

	deltaWALMaxRecords = 1 << 20
	deltaWALMaxPayload = 64 << 20

	deltaWALKindMask     byte = 0x03
	deltaWALFlagKeyID    byte = 1 << 2
	deltaWALFlagKeyBytes byte = 1 << 3
	deltaWALFlagXORVal   byte = 1 << 4
	deltaWALReservedMask byte = 0xe0
)

var deltaWALCRCTable = crc32.MakeTable(crc32.Castagnoli)

// Fail-closed errors returned by VDW1 encoding, decoding, and recovery.
var (
	ErrDeltaWALTruncated    = errors.New("vdw1: truncated frame")
	ErrDeltaWALTrailing     = errors.New("vdw1: trailing bytes")
	ErrDeltaWALBadMagic     = errors.New("vdw1: invalid magic")
	ErrDeltaWALBadHeaderCRC = errors.New("vdw1: header crc32c mismatch")
	ErrDeltaWALBadBodyCRC   = errors.New("vdw1: body crc32c mismatch")
	ErrDeltaWALBadRecord    = errors.New("vdw1: invalid record encoding")
	ErrDeltaWALXORLength    = errors.New("vdw1: xor base length mismatch")
)

// DeltaWALOpKind identifies the mutation kind stored in a WAL frame.
type DeltaWALOpKind uint8

const (
	DeltaWALPut    DeltaWALOpKind = 1
	DeltaWALUpdate DeltaWALOpKind = 2
	DeltaWALDelete DeltaWALOpKind = 3
)

// DeltaWALOp describes a single logical mutation supplied to EncodeBatchInto.
type DeltaWALOp struct {
	Kind    DeltaWALOpKind
	KeyID   uint64
	HasID   bool
	Key     []byte
	Val     []byte
	PrevVal []byte
	LSN     uint64
}

// DeltaWALRecord represents one decoded record from a VDW1 frame.
// When IsXOR is true, XORData contains sparse (skip, runLen, xorBytes) runs
// that reconstruct Val against the previous image via ReconstructValInto.
type DeltaWALRecord struct {
	Kind    DeltaWALOpKind
	HasID   bool
	KeyID   uint64
	Key     []byte
	Val     []byte
	XORData []byte
	ValLen  int
	IsXOR   bool
	LSN     uint64
}

// DeltaWALStats summarizes inline compression and deduplication for one batch.
type DeltaWALStats struct {
	InputOps    int
	EmittedOps  int
	DedupedOps  int
	XOREncoded  int
	RawBytes    int
	EncodedSize int
}

// DeltaWALEncoder performs synchronous, inline, zero-goroutine deduplication,
// ZigZag varint delta coding, string-prefix elision, and XOR update encoding.
// Not safe for concurrent use; callers own one encoder per commit path.
type DeltaWALEncoder struct {
	order      []int
	kinds      []DeltaWALOpKind
	table      []int
	tableGen   []uint32
	gen        uint32
	tableMask  uint64
	xorScratch []byte
}

// NewDeltaWALEncoder creates a reusable encoder pre-sized for batchHint ops.
func NewDeltaWALEncoder(batchHint int) *DeltaWALEncoder {
	if batchHint < 16 {
		batchHint = 16
	}
	tSize := 1 << bits.Len(uint(batchHint*2-1))
	return &DeltaWALEncoder{
		order:      make([]int, 0, batchHint),
		kinds:      make([]DeltaWALOpKind, 0, batchHint),
		table:      make([]int, tSize),
		tableGen:   make([]uint32, tSize),
		gen:        1,
		tableMask:  uint64(tSize - 1),
		xorScratch: make([]byte, 0, 512),
	}
}

func (e *DeltaWALEncoder) resetDedup(n int) {
	need := max(16, n*2)
	if len(e.table) < need {
		tSize := 1 << bits.Len(uint(need-1))
		e.table = make([]int, tSize)
		e.tableGen = make([]uint32, tSize)
		e.tableMask = uint64(tSize - 1)
		e.gen = 1
	} else {
		e.gen++
		if e.gen == 0 {
			clear(e.tableGen)
			e.gen = 1
		}
	}
	if cap(e.order) < n {
		e.order = make([]int, 0, n)
		e.kinds = make([]DeltaWALOpKind, 0, n)
	} else {
		e.order = e.order[:0]
		e.kinds = e.kinds[:0]
	}
}

func hashDeltaWALKey(hasID bool, id uint64, key []byte) uint64 {
	var h uint64 = 14695981039346656037
	if hasID {
		h ^= id ^ 0x9e3779b97f4a7c15
		h *= 1099511628211
	}
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func sameDeltaWALKey(a, b DeltaWALOp) bool {
	return a.HasID == b.HasID && a.KeyID == b.KeyID && bytes.Equal(a.Key, b.Key)
}

func (e *DeltaWALEncoder) dedup(ops []DeltaWALOp) int {
	e.resetDedup(len(ops))
	deduped := 0
	for i := range ops {
		op := ops[i]
		h := hashDeltaWALKey(op.HasID, op.KeyID, op.Key)
		pos := h & e.tableMask
		matched := false
		for range len(e.table) {
			if e.tableGen[pos] != e.gen {
				e.tableGen[pos] = e.gen
				e.table[pos] = len(e.order)
				e.order = append(e.order, i)
				e.kinds = append(e.kinds, op.Kind)
				matched = true
				break
			}
			slot := e.table[pos]
			prev := ops[e.order[slot]]
			if sameDeltaWALKey(prev, op) {
				// Keep newest image. If an earlier Put in this batch preceded an
				// Update, upgrade the emitted kind to Put so recovery is self-contained.
				newKind := op.Kind
				if e.kinds[slot] == DeltaWALPut && op.Kind == DeltaWALUpdate {
					newKind = DeltaWALPut
				}
				e.order[slot] = i
				e.kinds[slot] = newKind
				deduped++
				matched = true
				break
			}
			pos = (pos + 1) & e.tableMask
		}
		if !matched {
			e.order = append(e.order, i)
			e.kinds = append(e.kinds, op.Kind)
		}
	}
	return deduped
}

func (e *DeltaWALEncoder) buildXORRuns(prevVal, curVal []byte) ([]byte, bool) {
	if len(prevVal) == 0 || len(prevVal) != len(curVal) {
		return nil, false
	}
	e.xorScratch = e.xorScratch[:0]
	var tmp [binary.MaxVarintLen64]byte
	i := 0
	n := len(curVal)
	for i < n {
		// Skip matching prefix bytes.
		skipStart := i
		for i < n && prevVal[i] == curVal[i] {
			i++
		}
		if i == n {
			break
		}
		skip := i - skipStart
		runStart := i
		for i < n && prevVal[i] != curVal[i] {
			i++
		}
		runLen := i - runStart

		kn := binary.PutUvarint(tmp[:], uint64(skip))
		e.xorScratch = append(e.xorScratch, tmp[:kn]...)
		rn := binary.PutUvarint(tmp[:], uint64(runLen))
		e.xorScratch = append(e.xorScratch, tmp[:rn]...)
		for j := runStart; j < i; j++ {
			e.xorScratch = append(e.xorScratch, prevVal[j]^curVal[j])
		}
		// Abort early if XOR encoding is already not smaller than raw value.
		if len(e.xorScratch)+2 >= n {
			return nil, false
		}
	}
	// Terminator (skip=0, runLen=0).
	e.xorScratch = append(e.xorScratch, 0, 0)
	if len(e.xorScratch) >= n {
		return nil, false
	}
	return e.xorScratch, true
}

func zigzagEncode(v int64) uint64 {
	return (uint64(v) << 1) ^ uint64(v>>63)
}

func zigzagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func commonPrefixLen(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// EncodeBatchInto deduplicates, delta-encodes, prefix-elides, XOR-encodes, and
// appends a Castagnoli CRC32C-framed VDW1 batch to dst (0 allocs warm).
func (e *DeltaWALEncoder) EncodeBatchInto(dst []byte, batchLSN uint64, ops []DeltaWALOp) ([]byte, DeltaWALStats, error) {
	var st DeltaWALStats
	st.InputOps = len(ops)
	if len(ops) > deltaWALMaxRecords {
		return dst, st, ErrDeltaWALBadRecord
	}
	for i := range ops {
		if ops[i].Kind < DeltaWALPut || ops[i].Kind > DeltaWALDelete {
			return dst, st, ErrDeltaWALBadRecord
		}
		st.RawBytes += 17 + len(ops[i].Key) + len(ops[i].Val)
	}

	st.DedupedOps = e.dedup(ops)
	st.EmittedOps = len(e.order)

	start := len(dst)
	if cap(dst)-start < deltaWALHeaderSize {
		grown := make([]byte, start+deltaWALHeaderSize+len(ops)*32)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+deltaWALHeaderSize]

	var tmp [binary.MaxVarintLen64]byte
	var prevLSN uint64 = batchLSN
	var prevKeyID uint64
	var prevKey []byte
	haveKeyID := false

	for idx := range e.order {
		op := ops[e.order[idx]]
		kind := e.kinds[idx]
		flags := byte(kind) & deltaWALKindMask
		if op.HasID {
			flags |= deltaWALFlagKeyID
		}
		if len(op.Key) > 0 {
			flags |= deltaWALFlagKeyBytes
		}

		var xorData []byte
		useXOR := false
		if kind == DeltaWALUpdate {
			if runs, ok := e.buildXORRuns(op.PrevVal, op.Val); ok {
				xorData = runs
				useXOR = true
				flags |= deltaWALFlagXORVal
				st.XOREncoded++
			}
		}

		dst = append(dst, flags)
		// LSN delta (ZigZag varint).
		n := binary.PutUvarint(tmp[:], zigzagEncode(int64(op.LSN-prevLSN)))
		dst = append(dst, tmp[:n]...)
		prevLSN = op.LSN

		if op.HasID {
			var delta int64
			if haveKeyID {
				delta = int64(op.KeyID - prevKeyID)
			} else {
				delta = int64(op.KeyID)
				haveKeyID = true
			}
			n = binary.PutUvarint(tmp[:], zigzagEncode(delta))
			dst = append(dst, tmp[:n]...)
			prevKeyID = op.KeyID
		}

		if len(op.Key) > 0 {
			pref := commonPrefixLen(prevKey, op.Key)
			suf := op.Key[pref:]
			n = binary.PutUvarint(tmp[:], uint64(pref))
			dst = append(dst, tmp[:n]...)
			n = binary.PutUvarint(tmp[:], uint64(len(suf)))
			dst = append(dst, tmp[:n]...)
			dst = append(dst, suf...)
			prevKey = op.Key
		}

		if kind != DeltaWALDelete {
			n = binary.PutUvarint(tmp[:], uint64(len(op.Val)))
			dst = append(dst, tmp[:n]...)
			if useXOR {
				dst = append(dst, xorData...)
			} else {
				dst = append(dst, op.Val...)
			}
		}
	}

	payloadLen := len(dst) - start - deltaWALHeaderSize
	if payloadLen > deltaWALMaxPayload {
		return dst[:start], st, ErrDeltaWALBadRecord
	}

	hdr := dst[start : start+deltaWALHeaderSize]
	copy(hdr[0:4], deltaWALMagic)
	binary.LittleEndian.PutUint64(hdr[4:12], batchLSN)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(st.EmittedOps))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(payloadLen))
	hdrCRC := crc32.Checksum(hdr[0:20], deltaWALCRCTable)
	binary.LittleEndian.PutUint32(hdr[20:24], hdrCRC)

	bodyCRC := crc32.Checksum(dst[start:], deltaWALCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, bodyCRC)
	st.EncodedSize = len(dst) - start
	return dst, st, nil
}

// DeltaWALBatch holds one decoded VDW1 frame. Backing buffers are reused
// across DecodeBatchInto calls to maintain 0 allocs warm.
type DeltaWALBatch struct {
	BatchLSN uint64
	Records  []DeltaWALRecord
	keyArena []byte
	keyOffs  [][2]int
}

// Reset clears decoded records while retaining slice capacities.
func (b *DeltaWALBatch) Reset() {
	b.BatchLSN = 0
	b.Records = b.Records[:0]
	b.keyArena = b.keyArena[:0]
	b.keyOffs = b.keyOffs[:0]
}

// DecodeBatchInto validates and decodes a single VDW1 frame into dst.
// All checks are fail-closed. Value and XORData slices borrow from src.
func DecodeBatchInto(dst *DeltaWALBatch, src []byte) error {
	dst.Reset()
	batchLSN, recCount, payloadLen, err := parseDeltaWALHeader(src)
	if err != nil {
		return err
	}
	frameLen := deltaWALHeaderSize + payloadLen + deltaWALCRCSize
	if len(src) < frameLen {
		return ErrDeltaWALTruncated
	}
	if len(src) > frameLen {
		return ErrDeltaWALTrailing
	}
	wantBody := binary.LittleEndian.Uint32(src[frameLen-deltaWALCRCSize : frameLen])
	if crc32.Checksum(src[:frameLen-deltaWALCRCSize], deltaWALCRCTable) != wantBody {
		return ErrDeltaWALBadBodyCRC
	}
	return decodeDeltaWALBody(dst, batchLSN, recCount, src[deltaWALHeaderSize:deltaWALHeaderSize+payloadLen])
}

// RecoverStreamInto walks a concatenated stream of VDW1 frames, stopping cleanly
// if the trailing frame is truncated (crash-recovery tail truncation) while
// failing closed if an interior frame fails CRC or header validation.
func RecoverStreamInto(stream []byte, onBatch func(batch *DeltaWALBatch) error, scratch *DeltaWALBatch) (validBatches int, validEnd int, truncated bool, err error) {
	off := 0
	for off < len(stream) {
		rem := stream[off:]
		if len(rem) < deltaWALHeaderSize {
			return validBatches, off, true, nil
		}
		batchLSN, recCount, payloadLen, hErr := parseDeltaWALHeader(rem)
		if hErr != nil {
			// A corrupted header at the very end could be a partial write;
			// treat only header-length truncation as benign tail truncation.
			return validBatches, off, false, hErr
		}
		frameLen := deltaWALHeaderSize + payloadLen + deltaWALCRCSize
		if len(rem) < frameLen {
			return validBatches, off, true, nil
		}
		wantBody := binary.LittleEndian.Uint32(rem[frameLen-deltaWALCRCSize : frameLen])
		if crc32.Checksum(rem[:frameLen-deltaWALCRCSize], deltaWALCRCTable) != wantBody {
			// If bytes remain past this frame, fail closed (interior corruption).
			if off+frameLen < len(stream) {
				return validBatches, off, false, ErrDeltaWALBadBodyCRC
			}
			// Corrupt final frame: fail closed rather than silently swallowing bit-flips.
			return validBatches, off, false, ErrDeltaWALBadBodyCRC
		}
		scratch.Reset()
		if err := decodeDeltaWALBody(scratch, batchLSN, recCount, rem[deltaWALHeaderSize:deltaWALHeaderSize+payloadLen]); err != nil {
			return validBatches, off, false, err
		}
		if onBatch != nil {
			if err := onBatch(scratch); err != nil {
				return validBatches, off, false, err
			}
		}
		validBatches++
		off += frameLen
	}
	return validBatches, off, false, nil
}

// ReconstructValInto rebuilds a full value image from prevVal and an XOR-encoded
// DeltaWALRecord without allocating when dst has sufficient capacity.
func ReconstructValInto(dst, prevVal []byte, rec DeltaWALRecord) ([]byte, error) {
	if !rec.IsXOR {
		dst = append(dst[:0], rec.Val...)
		return dst, nil
	}
	if len(prevVal) != rec.ValLen {
		return dst[:0], ErrDeltaWALXORLength
	}
	if cap(dst) < len(prevVal) {
		dst = make([]byte, len(prevVal))
	} else {
		dst = dst[:len(prevVal)]
	}
	copy(dst, prevVal)

	off := 0
	pos := 0
	runs := rec.XORData
	for off < len(runs) {
		skip, n := binary.Uvarint(runs[off:])
		if n <= 0 {
			return dst[:0], ErrDeltaWALBadRecord
		}
		off += n
		runLen, n := binary.Uvarint(runs[off:])
		if n <= 0 {
			return dst[:0], ErrDeltaWALBadRecord
		}
		off += n
		if skip == 0 && runLen == 0 {
			if off != len(runs) {
				return dst[:0], ErrDeltaWALBadRecord
			}
			return dst, nil
		}
		if skip > uint64(len(dst)-pos) {
			return dst[:0], ErrDeltaWALBadRecord
		}
		pos += int(skip)
		if runLen > uint64(len(dst)-pos) || runLen > uint64(len(runs)-off) {
			return dst[:0], ErrDeltaWALBadRecord
		}
		for i := range int(runLen) {
			dst[pos+i] ^= runs[off+i]
		}
		pos += int(runLen)
		off += int(runLen)
	}
	return dst[:0], ErrDeltaWALBadRecord
}

func parseDeltaWALHeader(src []byte) (batchLSN uint64, recCount uint32, payloadLen int, err error) {
	if len(src) < deltaWALHeaderSize {
		return 0, 0, 0, ErrDeltaWALTruncated
	}
	if string(src[0:4]) != deltaWALMagic {
		return 0, 0, 0, ErrDeltaWALBadMagic
	}
	wantHdr := binary.LittleEndian.Uint32(src[20:24])
	if crc32.Checksum(src[0:20], deltaWALCRCTable) != wantHdr {
		return 0, 0, 0, ErrDeltaWALBadHeaderCRC
	}
	batchLSN = binary.LittleEndian.Uint64(src[4:12])
	recCount = binary.LittleEndian.Uint32(src[12:16])
	pLen := binary.LittleEndian.Uint32(src[16:20])
	if recCount > deltaWALMaxRecords || pLen > deltaWALMaxPayload {
		return 0, 0, 0, ErrDeltaWALBadRecord
	}
	return batchLSN, recCount, int(pLen), nil
}

func decodeDeltaWALBody(dst *DeltaWALBatch, batchLSN uint64, recCount uint32, body []byte) error {
	dst.BatchLSN = batchLSN
	if cap(dst.Records) < int(recCount) {
		dst.Records = make([]DeltaWALRecord, 0, recCount)
		dst.keyOffs = make([][2]int, 0, recCount)
	}

	off := 0
	prevLSN := batchLSN
	var prevKeyID uint64
	haveKeyID := false
	prevKeyStart, prevKeyEnd := 0, 0

	for range int(recCount) {
		if off >= len(body) {
			dst.Reset()
			return ErrDeltaWALBadRecord
		}
		flags := body[off]
		off++
		if flags&deltaWALReservedMask != 0 {
			dst.Reset()
			return ErrDeltaWALBadRecord
		}
		kind := DeltaWALOpKind(flags & deltaWALKindMask)
		if kind < DeltaWALPut || kind > DeltaWALDelete {
			dst.Reset()
			return ErrDeltaWALBadRecord
		}

		lsnU, n := binary.Uvarint(body[off:])
		if n <= 0 {
			dst.Reset()
			return ErrDeltaWALBadRecord
		}
		off += n
		lsn := prevLSN + uint64(zigzagDecode(lsnU))
		prevLSN = lsn

		rec := DeltaWALRecord{Kind: kind, LSN: lsn}
		if flags&deltaWALFlagKeyID != 0 {
			kdU, n := binary.Uvarint(body[off:])
			if n <= 0 {
				dst.Reset()
				return ErrDeltaWALBadRecord
			}
			off += n
			delta := zigzagDecode(kdU)
			if haveKeyID {
				rec.KeyID = prevKeyID + uint64(delta)
			} else {
				rec.KeyID = uint64(delta)
				haveKeyID = true
			}
			rec.HasID = true
			prevKeyID = rec.KeyID
		}

		if flags&deltaWALFlagKeyBytes != 0 {
			pref, n := binary.Uvarint(body[off:])
			if n <= 0 {
				dst.Reset()
				return ErrDeltaWALBadRecord
			}
			off += n
			sufLen, n := binary.Uvarint(body[off:])
			if n <= 0 {
				dst.Reset()
				return ErrDeltaWALBadRecord
			}
			off += n
			if pref > uint64(prevKeyEnd-prevKeyStart) || sufLen > uint64(len(body)-off) {
				dst.Reset()
				return ErrDeltaWALBadRecord
			}
			kStart := len(dst.keyArena)
			dst.keyArena = append(dst.keyArena, dst.keyArena[prevKeyStart:prevKeyStart+int(pref)]...)
			dst.keyArena = append(dst.keyArena, body[off:off+int(sufLen)]...)
			kEnd := len(dst.keyArena)
			off += int(sufLen)
			prevKeyStart, prevKeyEnd = kStart, kEnd
			dst.keyOffs = append(dst.keyOffs, [2]int{kStart, kEnd})
		} else {
			dst.keyOffs = append(dst.keyOffs, [2]int{0, 0})
		}

		if kind != DeltaWALDelete {
			vLen, n := binary.Uvarint(body[off:])
			if n <= 0 {
				dst.Reset()
				return ErrDeltaWALBadRecord
			}
			off += n
			if flags&deltaWALFlagXORVal != 0 {
				rec.IsXOR = true
				rec.ValLen = int(vLen)
				xorStart := off
				for {
					skip, sn := binary.Uvarint(body[off:])
					if sn <= 0 {
						dst.Reset()
						return ErrDeltaWALBadRecord
					}
					off += sn
					runLen, rn := binary.Uvarint(body[off:])
					if rn <= 0 {
						dst.Reset()
						return ErrDeltaWALBadRecord
					}
					off += rn
					if skip == 0 && runLen == 0 {
						break
					}
					if runLen > uint64(len(body)-off) {
						dst.Reset()
						return ErrDeltaWALBadRecord
					}
					off += int(runLen)
				}
				rec.XORData = body[xorStart:off]
			} else {
				if vLen > uint64(len(body)-off) {
					dst.Reset()
					return ErrDeltaWALBadRecord
				}
				rec.Val = body[off : off+int(vLen)]
				rec.ValLen = int(vLen)
				off += int(vLen)
			}
		} else if flags&deltaWALFlagXORVal != 0 {
			dst.Reset()
			return ErrDeltaWALBadRecord
		}
		dst.Records = append(dst.Records, rec)
	}
	if off != len(body) {
		dst.Reset()
		return ErrDeltaWALBadRecord
	}
	// Materialize Key slices after keyArena stops growing in this batch.
	for i := range dst.Records {
		ko := dst.keyOffs[i]
		if ko[1] > ko[0] {
			dst.Records[i].Key = dst.keyArena[ko[0]:ko[1]]
		}
	}
	return nil
}
