// Package wire implements the unified VWF1 columnar wire frame and zero-alloc
// PostgreSQL v3 DataRow edge transcoder.
//
// Zero unsafe, zero background goroutines, and zero CGO are used. Hot paths
// accept caller-owned scratch buffers and run at 0 B/op, 0 allocs/op warm.
package wire

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// FrameMagic identifies a VWF1 unified columnar wire frame.
	FrameMagic = "VWF1"
	// FrameVersion is the canonical VWF1 format version.
	FrameVersion uint8 = 1

	frameHeaderLen = 32
	frameDirLen    = 16
	frameCRCLen    = 4
	frameMaxCols   = 256
	frameMaxRows   = 1 << 24
)

var (
	// ErrFrameCorrupt reports any magic, version, CRC32C, offset, or codec failure.
	ErrFrameCorrupt = errors.New("wire: corrupt VWF1 frame")
	// ErrFrameMemLimit reports a frame whose decoded memory exceeds MemLimitBytes.
	ErrFrameMemLimit = errors.New("wire: VWF1 frame exceeds memory limit")
	// ErrFrameInvalid reports malformed encoder input.
	ErrFrameInvalid = errors.New("wire: invalid VWF1 input")
)

// ColKind identifies the logical column type inside a VWF1 Frame.
type ColKind uint8

const (
	ColInt64 ColKind = iota + 1
	ColFloat64
	ColBool
	ColBytes
)

// ColEncoding identifies the physical lossless encoding of one column stripe.
type ColEncoding uint8

const (
	EncRaw ColEncoding = iota
	EncConst
	EncRLE
	EncFOR
	EncDict
	EncRANS  // internal/storeio VRA1 rANS frame
	EncShred // internal/codec GSH1 grammar-shredded frame
)

// Column holds typed columnar values for one column of a Frame.
// When Valid is nil, all rows are non-null.
type Column struct {
	Kind   ColKind
	Valid  []bool
	Ints   []int64
	Floats []float64
	Bools  []bool
	Bytes  [][]byte
	// byteArena backs Bytes slices inside decoded frames for 0 allocs warm.
	byteArena []byte
}

// Frame holds a columnar batch of equal-length columns ready for VWF1 encoding
// or PostgreSQL v3 DataRow transcoding.
type Frame struct {
	Rows int
	Cols []Column
	// Encodings records the chosen encoding per column after Encode/Decode.
	Encodings []ColEncoding
}

// Reset clears column slices while retaining backing capacities for reuse.
func (f *Frame) Reset(colCount int) {
	f.Rows = 0
	if cap(f.Cols) < colCount {
		f.Cols = make([]Column, colCount)
	} else {
		f.Cols = f.Cols[:colCount]
	}
	if cap(f.Encodings) < colCount {
		f.Encodings = make([]ColEncoding, colCount)
	} else {
		f.Encodings = f.Encodings[:colCount]
	}
	for i := range colCount {
		c := &f.Cols[i]
		c.Valid = c.Valid[:0]
		c.Ints = c.Ints[:0]
		c.Floats = c.Floats[:0]
		c.Bools = c.Bools[:0]
		c.Bytes = c.Bytes[:0]
		c.byteArena = c.byteArena[:0]
	}
}

// FrameScratch owns caller-reusable working memory for 0 B/op, 0 allocs/op warm
// VWF1 encoding and decoding. One FrameScratch serves one goroutine at a time.
type FrameScratch struct {
	rans      storeio.RANSScratch
	rawBuf    []byte
	trialBuf  []byte
	bestBuf   []byte
	nullBuf   []byte
	shredBuf  []byte
	bodyBuf   []byte
	dictHash  []uint32
	dictOffs  []uint32
	dictArena []byte
	codeBuf   []uint32
}

// EncodeOptions configures VWF1 frame encoding.
type EncodeOptions struct {
	// DisableShred skips GSH1 grammar shredding trial on ColBytes columns.
	DisableShred bool
}

// EncodeFrameInto encodes f into a Castagnoli CRC32C-authenticated VWF1 frame
// appended to dst[:0], selecting the strictly smallest lossless codec per column
// and enforcing zero heap allocations once dst and sc are warmed.
func EncodeFrameInto(dst []byte, f *Frame, opts EncodeOptions, sc *FrameScratch) ([]byte, error) {
	if f == nil || len(f.Cols) == 0 || len(f.Cols) > frameMaxCols || f.Rows < 0 || f.Rows > frameMaxRows {
		return dst[:0], ErrFrameInvalid
	}
	if sc == nil {
		sc = &FrameScratch{}
	}
	nCols := len(f.Cols)
	rows := f.Rows
	var estDecoded uint64
	for i := range nCols {
		c := &f.Cols[i]
		if err := validateColumnLen(c, rows); err != nil {
			return dst[:0], err
		}
		estDecoded += uint64(rows) // validity bool budget
		switch c.Kind {
		case ColInt64, ColFloat64:
			estDecoded += uint64(rows) * 8
		case ColBool:
			estDecoded += uint64(rows)
		case ColBytes:
			for _, b := range c.Bytes {
				estDecoded += uint64(len(b))
			}
		}
	}

	dirBytes := nCols * frameDirLen
	if cap(sc.bodyBuf) < dirBytes {
		sc.bodyBuf = make([]byte, dirBytes)
	}
	sc.bodyBuf = sc.bodyBuf[:dirBytes]
	clear(sc.bodyBuf)
	if cap(f.Encodings) < nCols {
		f.Encodings = make([]ColEncoding, nCols)
	} else {
		f.Encodings = f.Encodings[:nCols]
	}

	for ci := range nCols {
		c := &f.Cols[ci]
		// Encode optional null mask (omitted when all rows are valid).
		nullLen := uint32(0)
		if hasAnyNull(c.Valid, rows) {
			nBytes := (rows + 7) >> 3
			sc.nullBuf = slices.Grow(sc.nullBuf[:0], nBytes)[:nBytes]
			clear(sc.nullBuf)
			for r := range rows {
				if c.Valid[r] {
					sc.nullBuf[r>>3] |= 1 << uint(r&7)
				}
			}
			nullLen = uint32(nBytes)
		}

		var enc ColEncoding
		var payload []byte
		var err error
		switch c.Kind {
		case ColInt64:
			enc, payload, err = encodeInt64Col(c.Ints, rows, sc)
		case ColFloat64:
			enc, payload, err = encodeFloat64Col(c.Floats, rows, sc)
		case ColBool:
			enc, payload, err = encodeBoolCol(c.Bools, rows, sc)
		case ColBytes:
			enc, payload, err = encodeBytesCol(c.Bytes, rows, opts.DisableShred, sc)
		}
		if err != nil {
			return dst[:0], err
		}

		dataOff := uint32(len(sc.bodyBuf))
		if nullLen > 0 {
			sc.bodyBuf = append(sc.bodyBuf, sc.nullBuf[:nullLen]...)
		}
		sc.bodyBuf = append(sc.bodyBuf, payload...)
		f.Encodings[ci] = enc

		de := sc.bodyBuf[ci*frameDirLen : (ci+1)*frameDirLen]
		de[0] = byte(c.Kind)
		de[1] = byte(enc)
		binary.LittleEndian.PutUint32(de[4:8], nullLen)
		binary.LittleEndian.PutUint32(de[8:12], dataOff)
		binary.LittleEndian.PutUint32(de[12:16], uint32(len(payload)))
	}

	bodyLen := len(sc.bodyBuf)
	total := frameHeaderLen + bodyLen + frameCRCLen
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	copy(dst[0:4], FrameMagic)
	dst[4] = FrameVersion
	dst[5] = 0
	binary.LittleEndian.PutUint16(dst[6:8], uint16(nCols))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint64(dst[16:24], estDecoded)
	binary.LittleEndian.PutUint32(dst[24:28], 0)
	binary.LittleEndian.PutUint32(dst[28:32], storeio.PageChecksum(dst[0:28]))
	copy(dst[frameHeaderLen:frameHeaderLen+bodyLen], sc.bodyBuf)
	bodyCRC := storeio.PageChecksum(dst[frameHeaderLen : frameHeaderLen+bodyLen])
	binary.LittleEndian.PutUint32(dst[frameHeaderLen+bodyLen:total], bodyCRC)
	return dst, nil
}

// DecodeFrameInto validates header CRC32C, strict MemLimitBytes budget (BEFORE
// decoding any column payload), body CRC32C, and directory bounds, decoding all
// columns into dst with 0 B/op, 0 allocs/op on warm calls.
func DecodeFrameInto(dst *Frame, raw []byte, memLimitBytes uint64, sc *FrameScratch) error {
	if dst == nil || len(raw) < frameHeaderLen+frameCRCLen {
		return ErrFrameCorrupt
	}
	if string(raw[0:4]) != FrameMagic || raw[4] != FrameVersion || raw[5] != 0 {
		return ErrFrameCorrupt
	}
	if storeio.PageChecksum(raw[0:28]) != binary.LittleEndian.Uint32(raw[28:32]) {
		return ErrFrameCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(raw[6:8]))
	rowsU := binary.LittleEndian.Uint32(raw[8:12])
	bodyLen := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	estDecoded := binary.LittleEndian.Uint64(raw[16:24])
	if binary.LittleEndian.Uint32(raw[24:28]) != 0 || nCols <= 0 || nCols > frameMaxCols || rowsU > frameMaxRows {
		return ErrFrameCorrupt
	}
	// Fail-closed memory limit guard BEFORE touching body or allocating column buffers.
	if memLimitBytes > 0 && estDecoded > memLimitBytes {
		return ErrFrameMemLimit
	}
	if uint64(frameHeaderLen)+bodyLen+uint64(frameCRCLen) != uint64(len(raw)) {
		return ErrFrameCorrupt
	}
	body := raw[frameHeaderLen : frameHeaderLen+int(bodyLen)]
	if storeio.PageChecksum(body) != binary.LittleEndian.Uint32(raw[frameHeaderLen+int(bodyLen):]) {
		return ErrFrameCorrupt
	}
	dirBytes := uint64(nCols) * frameDirLen
	if bodyLen < dirBytes {
		return ErrFrameCorrupt
	}
	if sc == nil {
		sc = &FrameScratch{}
	}
	rows := int(rowsU)
	dst.Reset(nCols)
	dst.Rows = rows

	for ci := range nCols {
		de := body[ci*frameDirLen : (ci+1)*frameDirLen]
		kind := ColKind(de[0])
		enc := ColEncoding(de[1])
		if de[2] != 0 || de[3] != 0 {
			return ErrFrameCorrupt
		}
		nullLen := uint64(binary.LittleEndian.Uint32(de[4:8]))
		dataOff := uint64(binary.LittleEndian.Uint32(de[8:12]))
		dataLen := uint64(binary.LittleEndian.Uint32(de[12:16]))
		if dataOff < dirBytes || dataOff+nullLen+dataLen > bodyLen {
			return ErrFrameCorrupt
		}
		col := &dst.Cols[ci]
		col.Kind = kind
		dst.Encodings[ci] = enc

		if nullLen > 0 {
			wantNull := uint64((rows + 7) >> 3)
			if nullLen != wantNull {
				return ErrFrameCorrupt
			}
			nb := body[dataOff : dataOff+nullLen]
			col.Valid = slices.Grow(col.Valid[:0], rows)[:rows]
			for r := range rows {
				col.Valid[r] = (nb[r>>3]>>uint(r&7))&1 != 0
			}
		} else {
			col.Valid = col.Valid[:0]
		}
		payload := body[dataOff+nullLen : dataOff+nullLen+dataLen]
		maxBytes := int(min(memLimitBytes, uint64(math.MaxInt32)))
		if memLimitBytes == 0 {
			maxBytes = 0
		}
		var err error
		switch kind {
		case ColInt64:
			err = decodeInt64Col(col, enc, payload, rows, maxBytes, sc)
		case ColFloat64:
			err = decodeFloat64Col(col, enc, payload, rows, maxBytes, sc)
		case ColBool:
			err = decodeBoolCol(col, enc, payload, rows, maxBytes, sc)
		case ColBytes:
			err = decodeBytesCol(col, enc, payload, rows, maxBytes, sc)
		default:
			err = ErrFrameCorrupt
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func validateColumnLen(c *Column, rows int) error {
	if len(c.Valid) != 0 && len(c.Valid) != rows {
		return ErrFrameInvalid
	}
	switch c.Kind {
	case ColInt64:
		if len(c.Ints) != rows {
			return ErrFrameInvalid
		}
	case ColFloat64:
		if len(c.Floats) != rows {
			return ErrFrameInvalid
		}
	case ColBool:
		if len(c.Bools) != rows {
			return ErrFrameInvalid
		}
	case ColBytes:
		if len(c.Bytes) != rows {
			return ErrFrameInvalid
		}
	default:
		return ErrFrameInvalid
	}
	return nil
}

func hasAnyNull(valid []bool, rows int) bool {
	if len(valid) == 0 {
		return false
	}
	for i := range rows {
		if !valid[i] {
			return true
		}
	}
	return false
}

func encodeInt64Col(vals []int64, rows int, sc *FrameScratch) (ColEncoding, []byte, error) {
	if rows == 0 {
		return EncRaw, nil, nil
	}
	// Check Const and compute min/max for FOR.
	mn, mx := vals[0], vals[0]
	for i := 1; i < rows; i++ {
		v := vals[i]
		if v < mn {
			mn = v
		} else if v > mx {
			mx = v
		}
	}
	if mn == mx {
		sc.bestBuf = binary.LittleEndian.AppendUint64(sc.bestBuf[:0], uint64(mn))
		return EncConst, sc.bestBuf, nil
	}

	// 1) Raw baseline.
	rawLen := rows * 8
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], rawLen)[:rawLen]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(sc.rawBuf[i*8:], uint64(v))
	}
	bestEnc := EncRaw
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2) FOR bitpacking (fast word accumulator).
	bw := uint8(bits.Len64(uint64(mx) - uint64(mn)))
	pLen := int((uint64(rows)*uint64(bw) + 7) >> 3)
	if 9+pLen < len(sc.bestBuf) {
		sc.trialBuf = slices.Grow(sc.trialBuf[:0], 9+pLen)[:9+pLen]
		binary.LittleEndian.PutUint64(sc.trialBuf[0:8], uint64(mn))
		sc.trialBuf[8] = bw
		packI64FOR(sc.trialBuf[9:], vals, mn, bw)
		bestEnc = EncFOR
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// 3) VRA1 rANS trial (internal/storeio).
	var err error
	sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans)
	if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
		bestEnc = EncRANS
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// 4) RLE trial (only worth emitting when runs are long).
	if tryEncodeRLE64(vals, rows, len(sc.bestBuf), sc) {
		bestEnc = EncRLE
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}
	return bestEnc, sc.bestBuf, nil
}

func tryEncodeRLE64(vals []int64, rows, limit int, sc *FrameScratch) bool {
	sc.trialBuf = sc.trialBuf[:0]
	var tmp [binary.MaxVarintLen64]byte
	i := 0
	for i < rows {
		v := vals[i]
		j := i + 1
		for j < rows && vals[j] == v {
			j++
		}
		sc.trialBuf = binary.LittleEndian.AppendUint64(sc.trialBuf, uint64(v))
		n := binary.PutUvarint(tmp[:], uint64(j-i))
		sc.trialBuf = append(sc.trialBuf, tmp[:n]...)
		if len(sc.trialBuf) >= limit {
			return false
		}
		i = j
	}
	return len(sc.trialBuf) < limit
}

func encodeFloat64Col(vals []float64, rows int, sc *FrameScratch) (ColEncoding, []byte, error) {
	if rows == 0 {
		return EncRaw, nil, nil
	}
	b0 := math.Float64bits(vals[0])
	allEq := true
	rawLen := rows * 8
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], rawLen)[:rawLen]
	for i, v := range vals {
		u := math.Float64bits(v)
		if u != b0 {
			allEq = false
		}
		binary.LittleEndian.PutUint64(sc.rawBuf[i*8:], u)
	}
	if allEq {
		sc.bestBuf = binary.LittleEndian.AppendUint64(sc.bestBuf[:0], b0)
		return EncConst, sc.bestBuf, nil
	}
	bestEnc := EncRaw
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	var err error
	sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans)
	if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
		bestEnc = EncRANS
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}
	return bestEnc, sc.bestBuf, nil
}

func encodeBoolCol(vals []bool, rows int, sc *FrameScratch) (ColEncoding, []byte, error) {
	if rows == 0 {
		return EncRaw, nil, nil
	}
	first := vals[0]
	allEq := true
	for i := 1; i < rows; i++ {
		if vals[i] != first {
			allEq = false
			break
		}
	}
	if allEq {
		sc.bestBuf = sc.bestBuf[:0]
		if first {
			sc.bestBuf = append(sc.bestBuf, 1)
		} else {
			sc.bestBuf = append(sc.bestBuf, 0)
		}
		return EncConst, sc.bestBuf, nil
	}
	nBytes := (rows + 7) >> 3
	sc.bestBuf = slices.Grow(sc.bestBuf[:0], nBytes)[:nBytes]
	clear(sc.bestBuf)
	for i, v := range vals {
		if v {
			sc.bestBuf[i>>3] |= 1 << uint(i&7)
		}
	}
	return EncRaw, sc.bestBuf, nil
}

func encodeBytesCol(vals [][]byte, rows int, disableShred bool, sc *FrameScratch) (ColEncoding, []byte, error) {
	if rows == 0 {
		return EncRaw, nil, nil
	}
	// 1) Raw layout: (rows+1)*4 offsets + concatenated bytes.
	offBytes := (rows + 1) * 4
	dataLen := 0
	for _, b := range vals {
		dataLen += len(b)
	}
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], offBytes+dataLen)[:offBytes+dataLen]
	cur := uint32(0)
	pos := offBytes
	for i, b := range vals {
		binary.LittleEndian.PutUint32(sc.rawBuf[i*4:], cur)
		copy(sc.rawBuf[pos:], b)
		cur += uint32(len(b))
		pos += len(b)
	}
	binary.LittleEndian.PutUint32(sc.rawBuf[rows*4:], cur)
	bestEnc := EncRaw
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// 2) Zero-alloc open-addressed Dict trial.
	if tryEncodeBytesDict(vals, rows, len(sc.bestBuf), sc) {
		bestEnc = EncDict
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// 3) VRA1 rANS trial on raw column buffer.
	var err error
	sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans)
	if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
		bestEnc = EncRANS
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// 4) GSH1 grammar shredding trial (internal/codec) for templated strings.
	if !disableShred && rows >= 8 {
		sc.shredBuf = codec.MarshalShredInto(sc.shredBuf[:0], vals)
		if len(sc.shredBuf) < len(sc.bestBuf) {
			bestEnc = EncShred
			sc.bestBuf = append(sc.bestBuf[:0], sc.shredBuf...)
		}
	}
	return bestEnc, sc.bestBuf, nil
}
