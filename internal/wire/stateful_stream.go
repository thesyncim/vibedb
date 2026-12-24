package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// StreamMagic identifies a VWS1 stateful synchronized columnar wire frame.
	StreamMagic = "VWS1"
	// StreamVersion is the canonical VWS1 wire format version.
	StreamVersion uint8 = 1

	// StatefulStreamMaxDictBytes caps the per-stream dictionary arena at 256 KiB.
	StatefulStreamMaxDictBytes = 256 << 10
	statefulMaxDictEntries     = 8192
	statefulHashSlots          = 16384 // power of 2, >= 2 * statefulMaxDictEntries

	vwsHdrLen = 28
	vwsCRCLen = 4

	vwsFlagHasSchema  uint8 = 1 << 0
	vwsFlagResetEpoch uint8 = 1 << 1
	vwsFlagHasNulls   uint8 = 1 << 2

	vwsColModeDeltaRANS uint8 = 0
	vwsColModeConst     uint8 = 1
	vwsColModeRaw       uint8 = 2
	vwsColModeDict      uint8 = 3
)

var (
	vwsCRCTable = crc32c.Table

	// ErrStreamCorrupt reports any magic, version, CRC32C, bounds, or codec failure.
	ErrStreamCorrupt = errors.New("wire: corrupt VWS1 stream frame")
	// ErrStreamDesync reports a sender/receiver epoch or schema-hash mismatch.
	ErrStreamDesync = errors.New("wire: VWS1 epoch or schema desync")
	// ErrStreamMemLimit reports a frame whose decoded footprint exceeds MemLimitBytes.
	ErrStreamMemLimit = errors.New("wire: VWS1 frame exceeds memory limit")
	// ErrStreamInvalid reports malformed encoder input.
	ErrStreamInvalid = errors.New("wire: invalid VWS1 input")
)

// StatefulStreamOptions configures VWS1 encoding/decoding bounds.
type StatefulStreamOptions struct {
	// MemLimitBytes bounds estimated decoded bytes per frame (0 = unlimited).
	MemLimitBytes uint64
}

// StatefulDict is a bounded (<= 256 KiB arena), pointer-free synchronized
// dictionary shared logically across consecutive batches on one connection.
type StatefulDict struct {
	arena  []byte
	offs   []uint32
	lens   []uint32
	hashes []uint32
	slots  []uint32 // 1-based entry index; 0 = empty
}

func newStatefulDict() StatefulDict {
	return StatefulDict{
		arena:  make([]byte, 0, StatefulStreamMaxDictBytes),
		offs:   make([]uint32, 0, 256),
		lens:   make([]uint32, 0, 256),
		hashes: make([]uint32, 0, 256),
		slots:  make([]uint32, statefulHashSlots),
	}
}

func (d *StatefulDict) reset() {
	d.arena = d.arena[:0]
	d.offs = d.offs[:0]
	d.lens = d.lens[:0]
	d.hashes = d.hashes[:0]
	clear(d.slots)
}

func (d *StatefulDict) count() int { return len(d.offs) }

func (d *StatefulDict) entry(id uint32) []byte {
	o := d.offs[id]
	return d.arena[o : o+d.lens[id]]
}

func schemaHash32(kinds []ColKind) uint32 {
	var h uint32 = 2166136261
	h ^= uint32(len(kinds))
	h *= 16777619
	for _, k := range kinds {
		h ^= uint32(k)
		h *= 16777619
	}
	return h
}

func (d *StatefulDict) lookupOrInsert(val []byte) (uint32, bool, bool) {
	if len(d.slots) == 0 {
		*d = newStatefulDict()
	}
	h := fnv1a32(val)
	mask := uint32(len(d.slots) - 1)
	idx := h & mask
	for {
		s := d.slots[idx]
		if s == 0 {
			break
		}
		id := s - 1
		if d.hashes[id] == h && bytes.Equal(d.entry(id), val) {
			return id, false, true
		}
		idx = (idx + 1) & mask
	}
	if len(d.offs) >= statefulMaxDictEntries || len(d.arena)+len(val) > StatefulStreamMaxDictBytes {
		return 0, false, false
	}
	id := uint32(len(d.offs))
	d.offs = append(d.offs, uint32(len(d.arena)))
	d.lens = append(d.lens, uint32(len(val)))
	d.hashes = append(d.hashes, h)
	d.arena = append(d.arena, val...)
	d.slots[idx] = id + 1
	return id, true, true
}

func (d *StatefulDict) appendRemote(val []byte) (uint32, error) {
	if len(d.offs) >= statefulMaxDictEntries || len(d.arena)+len(val) > StatefulStreamMaxDictBytes {
		return 0, ErrStreamCorrupt
	}
	id := uint32(len(d.offs))
	d.offs = append(d.offs, uint32(len(d.arena)))
	d.lens = append(d.lens, uint32(len(val)))
	d.arena = append(d.arena, val...)
	return id, nil
}

// StatefulEncoder encodes consecutive columnar batches on one connection,
// synchronizing schema once and sending only incremental dictionary deltas
// (0 bytes once warm) plus VRA1-compressed numeric deltas.
// Single-consumer; zero background goroutines and zero unsafe.
type StatefulEncoder struct {
	epochID      uint32
	schemaSent   bool
	pendingReset bool
	schemaHash   uint32
	kinds        []ColKind
	dict         StatefulDict
	rans         storeio.RANSScratch
	rawBuf       []byte
	ransBuf      []byte
	nullBuf      []byte
	bodyBuf      []byte
	deltaBuf     []byte
	codeBuf      []uint32
	packBuf      []byte
	opts         StatefulStreamOptions
	lastDeltaB   int
}

// NewStatefulEncoder creates a connection-scoped VWS1 encoder.
func NewStatefulEncoder(opts StatefulStreamOptions) *StatefulEncoder {
	return &StatefulEncoder{
		epochID: 1,
		dict:    newStatefulDict(),
		opts:    opts,
	}
}

// ResetEpoch clears the bounded dictionary cache and advances epochID so the
// next EncodeInto emits a fresh schema header with vwsFlagResetEpoch set.
func (e *StatefulEncoder) ResetEpoch() {
	e.epochID++
	e.schemaSent = false
	e.pendingReset = true
	e.schemaHash = 0
	e.kinds = e.kinds[:0]
	e.dict.reset()
}

// EpochID returns the current synchronization epoch.
func (e *StatefulEncoder) EpochID() uint32 { return e.epochID }

// DictBytes returns current byte occupancy in the bounded 256 KiB dictionary ring.
func (e *StatefulEncoder) DictBytes() int { return len(e.dict.arena) }

// LastDictDeltaBytes returns the new dictionary bytes emitted by the last EncodeInto.
func (e *StatefulEncoder) LastDictDeltaBytes() int { return e.lastDeltaB }

// EncodeInto encodes f into a dual-CRC32C-protected VWS1 frame appended to dst[:0].
// Warm calls (once buffers and dictionary settle) allocate 0 B/op.
func (e *StatefulEncoder) EncodeInto(dst []byte, f *Frame) ([]byte, error) {
	if f == nil || len(f.Cols) == 0 || len(f.Cols) > frameMaxCols || f.Rows < 0 || f.Rows > frameMaxRows {
		return dst[:0], ErrStreamInvalid
	}
	nCols, rows := len(f.Cols), f.Rows
	var flags uint8
	e.lastDeltaB = 0

	// Check schema match; auto-reset epoch cleanly on schema change.
	if cap(e.kinds) < nCols {
		e.kinds = make([]ColKind, nCols)
	}
	var curHash uint32 = 2166136261
	curHash ^= uint32(nCols)
	curHash *= 16777619
	for i := range nCols {
		curHash ^= uint32(f.Cols[i].Kind)
		curHash *= 16777619
	}
	schemaChanged := !e.schemaSent || curHash != e.schemaHash || len(e.kinds) != nCols
	if !schemaChanged {
		for i := range nCols {
			if e.kinds[i] != f.Cols[i].Kind {
				schemaChanged = true
				break
			}
		}
	}
	if schemaChanged {
		if e.schemaSent {
			e.ResetEpoch()
			flags |= vwsFlagResetEpoch
		} else if e.pendingReset {
			flags |= vwsFlagResetEpoch
		}
		e.pendingReset = false
		e.kinds = e.kinds[:nCols]
		for i := range nCols {
			e.kinds[i] = f.Cols[i].Kind
		}
		e.schemaHash = curHash
		e.schemaSent = true
		flags |= vwsFlagHasSchema
	}

	// Pre-check MemLimitBytes and validate column lengths.
	var estBytes uint64
	hasAnyNull := false
	for i := range nCols {
		c := &f.Cols[i]
		if len(c.Valid) > 0 && len(c.Valid) != rows {
			return dst[:0], ErrStreamInvalid
		}
		if len(c.Valid) > 0 {
			for r := range rows {
				if !c.Valid[r] {
					hasAnyNull = true
					break
				}
			}
		}
		switch c.Kind {
		case ColInt64:
			if len(c.Ints) != rows {
				return dst[:0], ErrStreamInvalid
			}
			estBytes += uint64(rows) * 8
		case ColFloat64:
			if len(c.Floats) != rows {
				return dst[:0], ErrStreamInvalid
			}
			estBytes += uint64(rows) * 8
		case ColBool:
			if len(c.Bools) != rows {
				return dst[:0], ErrStreamInvalid
			}
			estBytes += uint64(rows)
		case ColBytes:
			if len(c.Bytes) != rows {
				return dst[:0], ErrStreamInvalid
			}
			for r := range rows {
				estBytes += uint64(len(c.Bytes[r]))
			}
		default:
			return dst[:0], ErrStreamInvalid
		}
	}
	if e.opts.MemLimitBytes > 0 && estBytes > e.opts.MemLimitBytes {
		return dst[:0], ErrStreamMemLimit
	}
	if hasAnyNull {
		flags |= vwsFlagHasNulls
	}

	body := e.bodyBuf[:0]
	if flags&vwsFlagHasSchema != 0 {
		for _, k := range e.kinds {
			body = append(body, byte(k))
		}
	}

	for i := range nCols {
		c := &f.Cols[i]
		if flags&vwsFlagHasNulls != 0 {
			colHasNull := false
			if len(c.Valid) > 0 {
				for r := range rows {
					if !c.Valid[r] {
						colHasNull = true
						break
					}
				}
			}
			if !colHasNull {
				body = append(body, 0) // 0 = no nulls for this column
			} else {
				nBytes := (rows + 7) >> 3
				e.nullBuf = growZero(e.nullBuf[:0], nBytes)
				for r := range rows {
					if c.Valid[r] {
						e.nullBuf[r>>3] |= 1 << uint(r&7)
					}
				}
				body = append(body, 1)
				body = append(body, e.nullBuf[:nBytes]...)
			}
		}

		switch c.Kind {
		case ColInt64:
			body = e.encodeInt64Col(body, c.Ints, c.Valid, rows)
		case ColFloat64:
			body = e.encodeFloat64Col(body, c.Floats, c.Valid, rows)
		case ColBool:
			nBytes := (rows + 7) >> 3
			e.nullBuf = growZero(e.nullBuf[:0], nBytes)
			for r := range rows {
				if c.Bools[r] {
					e.nullBuf[r>>3] |= 1 << uint(r&7)
				}
			}
			body = append(body, e.nullBuf[:nBytes]...)
		case ColBytes:
			body = e.encodeBytesCol(body, c.Bytes, c.Valid, rows)
		}
	}
	e.bodyBuf = body

	total := vwsHdrLen + len(body) + vwsCRCLen
	out := growZero(dst[:0], total)
	out[0], out[1], out[2], out[3] = 'V', 'W', 'S', '1'
	out[4] = StreamVersion
	out[5] = flags
	binary.LittleEndian.PutUint16(out[6:8], uint16(nCols))
	binary.LittleEndian.PutUint32(out[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(out[12:16], e.epochID)
	binary.LittleEndian.PutUint32(out[16:20], e.schemaHash)
	binary.LittleEndian.PutUint32(out[20:24], uint32(len(body)))
	binary.LittleEndian.PutUint32(out[24:28], crc32.Checksum(out[:24], vwsCRCTable))
	copy(out[vwsHdrLen:], body)
	binary.LittleEndian.PutUint32(out[total-vwsCRCLen:], crc32.Checksum(out[:total-vwsCRCLen], vwsCRCTable))
	return out, nil
}

func (e *StatefulEncoder) encodeInt64Col(body []byte, vals []int64, valid []bool, rows int) []byte {
	if rows == 0 {
		return append(body, vwsColModeRaw, 0, 0, 0, 0)
	}
	allConst := true
	firstSet := false
	var first int64
	raw := e.rawBuf[:0]
	var prev int64
	for r := range rows {
		var v int64
		if len(valid) == 0 || valid[r] {
			v = vals[r]
			if !firstSet {
				first = v
				firstSet = true
			} else if v != first {
				allConst = false
			}
		}
		zz := uint64(((v - prev) << 1) ^ ((v - prev) >> 63))
		prev = v
		raw = binary.LittleEndian.AppendUint64(raw, zz)
	}
	e.rawBuf = raw
	if allConst {
		body = append(body, vwsColModeConst)
		return binary.LittleEndian.AppendUint64(body, uint64(first))
	}
	comp, _, err := storeio.EncodeRANSInto(e.ransBuf[:0], raw, &e.rans)
	e.ransBuf = comp
	if err == nil && len(comp) < len(raw) {
		body = append(body, vwsColModeDeltaRANS)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(comp)))
		return append(body, comp...)
	}
	body = append(body, vwsColModeRaw)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(raw)))
	return append(body, raw...)
}

func (e *StatefulEncoder) encodeFloat64Col(body []byte, vals []float64, valid []bool, rows int) []byte {
	if rows == 0 {
		return append(body, vwsColModeRaw, 0, 0, 0, 0)
	}
	allConst := true
	firstSet := false
	var first uint64
	raw := e.rawBuf[:0]
	var prev uint64
	for r := range rows {
		var b uint64
		if len(valid) == 0 || valid[r] {
			b = math.Float64bits(vals[r])
			if !firstSet {
				first = b
				firstSet = true
			} else if b != first {
				allConst = false
			}
		}
		x := b ^ prev
		prev = b
		raw = binary.LittleEndian.AppendUint64(raw, x)
	}
	e.rawBuf = raw
	if allConst {
		body = append(body, vwsColModeConst)
		return binary.LittleEndian.AppendUint64(body, first)
	}
	comp, _, err := storeio.EncodeRANSInto(e.ransBuf[:0], raw, &e.rans)
	e.ransBuf = comp
	if err == nil && len(comp) < len(raw) {
		body = append(body, vwsColModeDeltaRANS)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(comp)))
		return append(body, comp...)
	}
	body = append(body, vwsColModeRaw)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(raw)))
	return append(body, raw...)
}

func (e *StatefulEncoder) encodeBytesCol(body []byte, vals [][]byte, valid []bool, rows int) []byte {
	if cap(e.codeBuf) < rows {
		e.codeBuf = make([]uint32, rows)
	}
	codes := e.codeBuf[:rows]
	delta := e.deltaBuf[:0]
	newCnt := uint32(0)
	dictOK := true
	for r := range rows {
		if len(valid) > 0 && !valid[r] {
			codes[r] = 0
			continue
		}
		id, isNew, ok := e.dict.lookupOrInsert(vals[r])
		if !ok {
			dictOK = false
			break
		}
		if isNew {
			newCnt++
			delta = binary.LittleEndian.AppendUint32(delta, uint32(len(vals[r])))
			delta = append(delta, vals[r]...)
		}
		codes[r] = id
	}
	e.deltaBuf = delta
	if dictOK {
		e.lastDeltaB += len(delta)
		bw := codeBitWidth(e.dict.count())
		packLen := (rows*bw + 7) >> 3
		pack := growZero(e.packBuf[:0], packLen)
		packCodesInto(pack, codes, bw)
		e.packBuf = pack
		body = append(body, vwsColModeDict)
		body = binary.LittleEndian.AppendUint32(body, newCnt)
		body = append(body, delta...)
		body = append(body, byte(bw))
		body = binary.LittleEndian.AppendUint32(body, uint32(len(pack)))
		return append(body, pack...)
	}
	// Ring full: emit raw length-prefixed strings compressed with VRA1.
	raw := e.rawBuf[:0]
	for r := range rows {
		var s []byte
		if len(valid) == 0 || valid[r] {
			s = vals[r]
		}
		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(s)))
		raw = append(raw, s...)
	}
	e.rawBuf = raw
	comp, _, err := storeio.EncodeRANSInto(e.ransBuf[:0], raw, &e.rans)
	e.ransBuf = comp
	if err == nil && len(comp) < len(raw) {
		body = append(body, vwsColModeDeltaRANS)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(comp)))
		return append(body, comp...)
	}
	body = append(body, vwsColModeRaw)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(raw)))
	return append(body, raw...)
}

// StatefulDecoder decodes consecutive VWS1 frames synchronized with a
// StatefulEncoder. Warm DecodeInto calls allocate 0 B/op.
type StatefulDecoder struct {
	epochID    uint32
	schemaRecv bool
	schemaHash uint32
	kinds      []ColKind
	dict       StatefulDict
	rans       storeio.RANSScratch
	rawBuf     []byte
	opts       StatefulStreamOptions
}

// NewStatefulDecoder creates a connection-scoped VWS1 decoder.
func NewStatefulDecoder(opts StatefulStreamOptions) *StatefulDecoder {
	return &StatefulDecoder{
		dict: newStatefulDict(),
		opts: opts,
	}
}

// EpochID returns the decoder's current synchronized epoch.
func (d *StatefulDecoder) EpochID() uint32 { return d.epochID }

// DecodeInto validates dual CRC32C checksums, checks epoch/schema sync and
// MemLimitBytes fail-closed, applies incremental dict deltas, and populates dst.
func (d *StatefulDecoder) DecodeInto(dst *Frame, src []byte) error {
	if dst == nil || len(src) < vwsHdrLen+vwsCRCLen {
		return ErrStreamCorrupt
	}
	if src[0] != 'V' || src[1] != 'W' || src[2] != 'S' || src[3] != '1' || src[4] != StreamVersion {
		return ErrStreamCorrupt
	}
	flags := src[5]
	if flags & ^(vwsFlagHasSchema|vwsFlagResetEpoch|vwsFlagHasNulls) != 0 {
		return ErrStreamCorrupt
	}
	if crc32.Checksum(src[:24], vwsCRCTable) != binary.LittleEndian.Uint32(src[24:28]) {
		return ErrStreamCorrupt
	}
	if crc32.Checksum(src[:len(src)-vwsCRCLen], vwsCRCTable) != binary.LittleEndian.Uint32(src[len(src)-vwsCRCLen:]) {
		return ErrStreamCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(src[6:8]))
	rows := int(binary.LittleEndian.Uint32(src[8:12]))
	epochID := binary.LittleEndian.Uint32(src[12:16])
	sHash := binary.LittleEndian.Uint32(src[16:20])
	bodyLen := int(binary.LittleEndian.Uint32(src[20:24]))
	if nCols == 0 || nCols > frameMaxCols || rows > frameMaxRows || vwsHdrLen+bodyLen+vwsCRCLen != len(src) {
		return ErrStreamCorrupt
	}
	body := src[vwsHdrLen : vwsHdrLen+bodyLen]
	pos := 0

	if flags&vwsFlagHasSchema != 0 {
		if flags&vwsFlagResetEpoch != 0 || !d.schemaRecv {
			if flags&vwsFlagResetEpoch != 0 {
				d.dict.reset()
			}
			if pos+nCols > len(body) {
				return ErrStreamCorrupt
			}
			if cap(d.kinds) < nCols {
				d.kinds = make([]ColKind, nCols)
			}
			d.kinds = d.kinds[:nCols]
			for i := range nCols {
				k := ColKind(body[pos+i])
				if k < ColInt64 || k > ColBytes {
					return ErrStreamCorrupt
				}
				d.kinds[i] = k
			}
			pos += nCols
			if schemaHash32(d.kinds) != sHash {
				return ErrStreamCorrupt
			}
			d.epochID = epochID
			d.schemaHash = sHash
			d.schemaRecv = true
		} else {
			return ErrStreamDesync
		}
	} else {
		if !d.schemaRecv || epochID != d.epochID || sHash != d.schemaHash {
			return ErrStreamDesync
		}
	}

	if d.opts.MemLimitBytes > 0 && uint64(rows)*uint64(nCols)*8 > d.opts.MemLimitBytes {
		return ErrStreamMemLimit
	}
	dst.Reset(nCols)
	dst.Rows = rows

	for i := range nCols {
		col := &dst.Cols[i]
		col.Kind = d.kinds[i]
		if flags&vwsFlagHasNulls != 0 {
			if pos >= len(body) {
				return ErrStreamCorrupt
			}
			hasN := body[pos]
			pos++
			if hasN > 1 {
				return ErrStreamCorrupt
			}
			if hasN == 1 {
				nb := (rows + 7) >> 3
				if pos+nb > len(body) {
					return ErrStreamCorrupt
				}
				if cap(col.Valid) < rows {
					col.Valid = make([]bool, rows)
				}
				col.Valid = col.Valid[:rows]
				for r := range rows {
					col.Valid[r] = (body[pos+(r>>3)] & (1 << uint(r&7))) != 0
				}
				pos += nb
			}
		}
		var err error
		switch col.Kind {
		case ColInt64:
			pos, err = d.decodeInt64Col(col, body, pos, rows)
		case ColFloat64:
			pos, err = d.decodeFloat64Col(col, body, pos, rows)
		case ColBool:
			nb := (rows + 7) >> 3
			if pos+nb > len(body) {
				return ErrStreamCorrupt
			}
			if cap(col.Bools) < rows {
				col.Bools = make([]bool, rows)
			}
			col.Bools = col.Bools[:rows]
			for r := range rows {
				col.Bools[r] = (body[pos+(r>>3)] & (1 << uint(r&7))) != 0
			}
			pos += nb
		case ColBytes:
			pos, err = d.decodeBytesCol(col, body, pos, rows)
		}
		if err != nil {
			return err
		}
	}
	if pos != len(body) {
		return ErrStreamCorrupt
	}
	return nil
}

func (d *StatefulDecoder) decodeInt64Col(col *Column, body []byte, pos, rows int) (int, error) {
	if pos >= len(body) {
		return 0, ErrStreamCorrupt
	}
	mode := body[pos]
	pos++
	if cap(col.Ints) < rows {
		col.Ints = make([]int64, rows)
	}
	col.Ints = col.Ints[:rows]
	if mode == vwsColModeConst {
		if pos+8 > len(body) {
			return 0, ErrStreamCorrupt
		}
		cv := int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
		for r := range rows {
			if len(col.Valid) == 0 || col.Valid[r] {
				col.Ints[r] = cv
			}
		}
		return pos + 8, nil
	}
	if pos+4 > len(body) {
		return 0, ErrStreamCorrupt
	}
	pLen := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
	pos += 4
	if pos+pLen > len(body) {
		return 0, ErrStreamCorrupt
	}
	var raw []byte
	if mode == vwsColModeDeltaRANS {
		maxBytes := rows * 8
		var err error
		raw, _, err = storeio.DecodeRANSInto(d.rawBuf[:0], body[pos:pos+pLen], maxBytes, &d.rans)
		if err != nil {
			return 0, ErrStreamCorrupt
		}
		d.rawBuf = raw
	} else if mode == vwsColModeRaw {
		raw = body[pos : pos+pLen]
	} else {
		return 0, ErrStreamCorrupt
	}
	if len(raw) != rows*8 {
		return 0, ErrStreamCorrupt
	}
	var prev int64
	for r := range rows {
		zz := binary.LittleEndian.Uint64(raw[r*8 : r*8+8])
		delta := int64((zz >> 1) ^ -(zz & 1))
		v := prev + delta
		prev = v
		col.Ints[r] = v
	}
	return pos + pLen, nil
}

func (d *StatefulDecoder) decodeFloat64Col(col *Column, body []byte, pos, rows int) (int, error) {
	if pos >= len(body) {
		return 0, ErrStreamCorrupt
	}
	mode := body[pos]
	pos++
	if cap(col.Floats) < rows {
		col.Floats = make([]float64, rows)
	}
	col.Floats = col.Floats[:rows]
	if mode == vwsColModeConst {
		if pos+8 > len(body) {
			return 0, ErrStreamCorrupt
		}
		cv := math.Float64frombits(binary.LittleEndian.Uint64(body[pos : pos+8]))
		for r := range rows {
			if len(col.Valid) == 0 || col.Valid[r] {
				col.Floats[r] = cv
			}
		}
		return pos + 8, nil
	}
	if pos+4 > len(body) {
		return 0, ErrStreamCorrupt
	}
	pLen := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
	pos += 4
	if pos+pLen > len(body) {
		return 0, ErrStreamCorrupt
	}
	var raw []byte
	if mode == vwsColModeDeltaRANS {
		maxBytes := rows * 8
		var err error
		raw, _, err = storeio.DecodeRANSInto(d.rawBuf[:0], body[pos:pos+pLen], maxBytes, &d.rans)
		if err != nil {
			return 0, ErrStreamCorrupt
		}
		d.rawBuf = raw
	} else if mode == vwsColModeRaw {
		raw = body[pos : pos+pLen]
	} else {
		return 0, ErrStreamCorrupt
	}
	if len(raw) != rows*8 {
		return 0, ErrStreamCorrupt
	}
	var prev uint64
	for r := range rows {
		b := prev ^ binary.LittleEndian.Uint64(raw[r*8:r*8+8])
		prev = b
		col.Floats[r] = math.Float64frombits(b)
	}
	return pos + pLen, nil
}

func (d *StatefulDecoder) decodeBytesCol(col *Column, body []byte, pos, rows int) (int, error) {
	if pos >= len(body) {
		return 0, ErrStreamCorrupt
	}
	mode := body[pos]
	pos++
	if cap(col.Bytes) < rows {
		col.Bytes = make([][]byte, rows)
	}
	col.Bytes = col.Bytes[:rows]
	if mode == vwsColModeDict {
		if pos+4 > len(body) {
			return 0, ErrStreamCorrupt
		}
		newCnt := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
		pos += 4
		for range newCnt {
			if pos+4 > len(body) {
				return 0, ErrStreamCorrupt
			}
			sl := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
			pos += 4
			if pos+sl > len(body) {
				return 0, ErrStreamCorrupt
			}
			if _, err := d.dict.appendRemote(body[pos : pos+sl]); err != nil {
				return 0, err
			}
			pos += sl
		}
		if pos+5 > len(body) {
			return 0, ErrStreamCorrupt
		}
		bw := int(body[pos])
		packLen := int(binary.LittleEndian.Uint32(body[pos+1 : pos+5]))
		pos += 5
		if bw > 32 || packLen != (rows*bw+7)>>3 || pos+packLen > len(body) {
			return 0, ErrStreamCorrupt
		}
		pack := body[pos : pos+packLen]
		pos += packLen
		dc := uint32(d.dict.count())
		var bitPos uint64
		mask := uint64((1 << uint(bw)) - 1)
		for r := range rows {
			var code uint32
			if bw > 0 {
				bIdx, shift := bitPos>>3, uint(bitPos&7)
				var w uint64
				for k := uint64(0); k < 8 && bIdx+k < uint64(len(pack)); k++ {
					w |= uint64(pack[bIdx+k]) << (8 * k)
				}
				code = uint32((w >> shift) & mask)
				bitPos += uint64(bw)
			}
			if len(col.Valid) > 0 && !col.Valid[r] {
				col.Bytes[r] = nil
				continue
			}
			if code >= dc {
				return 0, ErrStreamCorrupt
			}
			col.Bytes[r] = d.dict.entry(code)
		}
		return pos, nil
	}
	if pos+4 > len(body) {
		return 0, ErrStreamCorrupt
	}
	pLen := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
	pos += 4
	if pos+pLen > len(body) {
		return 0, ErrStreamCorrupt
	}
	var raw []byte
	if mode == vwsColModeDeltaRANS {
		maxBytes := 16 << 20
		if d.opts.MemLimitBytes > 0 && d.opts.MemLimitBytes < uint64(maxBytes) {
			maxBytes = int(d.opts.MemLimitBytes)
		}
		var err error
		raw, _, err = storeio.DecodeRANSInto(d.rawBuf[:0], body[pos:pos+pLen], maxBytes, &d.rans)
		if err != nil {
			return 0, ErrStreamCorrupt
		}
		d.rawBuf = raw
	} else if mode == vwsColModeRaw {
		raw = body[pos : pos+pLen]
	} else {
		return 0, ErrStreamCorrupt
	}
	col.byteArena = append(col.byteArena[:0], raw...)
	rp := 0
	for r := range rows {
		if rp+4 > len(col.byteArena) {
			return 0, ErrStreamCorrupt
		}
		sl := int(binary.LittleEndian.Uint32(col.byteArena[rp : rp+4]))
		rp += 4
		if rp+sl > len(col.byteArena) {
			return 0, ErrStreamCorrupt
		}
		if len(col.Valid) > 0 && !col.Valid[r] {
			col.Bytes[r] = nil
		} else {
			col.Bytes[r] = col.byteArena[rp : rp+sl]
		}
		rp += sl
	}
	if rp != len(col.byteArena) {
		return 0, ErrStreamCorrupt
	}
	return pos + pLen, nil
}

func codeBitWidth(card int) int {
	if card <= 1 {
		return 0
	}
	bw := 0
	c := card - 1
	for c > 0 {
		bw++
		c >>= 1
	}
	return bw
}

func packCodesInto(dst []byte, codes []uint32, bw int) {
	if bw == 0 {
		return
	}
	var acc uint64
	accBits, pos := 0, 0
	for _, c := range codes {
		acc |= uint64(c) << uint(accBits)
		accBits += bw
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
}

func growZero(dst []byte, n int) []byte {
	if cap(dst) < n {
		return make([]byte, n)
	}
	out := dst[:n]
	clear(out)
	return out
}
