package shardservice

import (
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

const colByteSlabNull = ^uint32(0)

// colByteSlab stores variable-length column byte values in flat, pointer-free
// slices (0 GC pointers). Null entries are encoded with ln == colByteSlabNull.
type colByteSlab struct {
	data []byte
	off  []uint32
	ln   []uint32
}

func (s *colByteSlab) reset() {
	s.data = s.data[:0]
	s.off = s.off[:0]
	s.ln = s.ln[:0]
}

func (s *colByteSlab) appendSpan(off, ln uint32) {
	s.off = append(s.off, off)
	s.ln = append(s.ln, ln)
}

func (s *colByteSlab) appendNull() {
	s.off = append(s.off, 0)
	s.ln = append(s.ln, colByteSlabNull)
}

func (s *colByteSlab) materializeInto(dst [][]byte, start, count int, nullVal []byte) [][]byte {
	dst = dst[:count]
	data := s.data
	offs := s.off[start : start+count]
	lns := s.ln[start : start+count]
	for i := range count {
		ln := lns[i]
		if ln == colByteSlabNull {
			dst[i] = nullVal
			continue
		}
		off := offs[i]
		dst[i] = data[off : off+ln : off+ln]
	}
	return dst
}

type csbaEncodeScratch struct {
	enc         *colwire.StreamBatchEncoder
	spec        []colwire.StreamColSpec
	colTypes    []byte
	cols        []colwire.StreamColData
	views       []storeio.RawStreamView
	intsTmp     []int64
	selInts     []int64
	intColOff   []int
	dictEntries [][]byte
	dictCodes   []int64
	dictOff     []uint32
	dictLn      []uint32
	slab        colByteSlab
	strColStart []int
	strColDec   []bool
	strRows     [][]byte
	keepLeafRow []int
	nullColMask []byte
	nullRows    []byte
	nullColOff  []int
	anyNull     bool
}

func (c *csbaEncodeScratch) resetForPool() bool {
	// Column arrays grow together. Dropping the whole set preserves that
	// invariant and bounds the encoder's per-column dictionary workspace.
	if cap(c.colTypes) > maxPooledResultColumns || cap(c.spec) > maxPooledResultColumns ||
		cap(c.selInts) > maxPooledResultCells || cap(c.intsTmp) > maxPooledResultCells ||
		cap(c.dictCodes) > maxPooledResultCells || cap(c.dictEntries) > maxPooledResultCells ||
		cap(c.dictOff) > maxPooledResultCells || cap(c.keepLeafRow) > maxPooledResultCells ||
		cap(c.slab.data) > maxPooledResultBytes || cap(c.slab.off) > maxPooledResultCells ||
		cap(c.nullRows) > maxPooledResultBytes || cap(c.strRows) > maxPooledResultCells {
		return false
	}
	c.views = memlife.ResetSlice(c.views[:cap(c.views)], maxPooledResultColumns)
	c.cols = memlife.ResetSlice(c.cols[:cap(c.cols)], maxPooledResultColumns)
	c.dictEntries = memlife.ResetSlice(c.dictEntries[:cap(c.dictEntries)], maxPooledResultCells)
	c.strRows = memlife.ResetSlice(c.strRows[:cap(c.strRows)], maxPooledResultCells)
	return true
}

func (c *csbaEncodeScratch) ensureEncoder(ncols int, colTypes []byte) *colwire.StreamBatchEncoder {
	same := c.enc != nil && len(c.spec) == ncols
	if same {
		for i := range ncols {
			if c.spec[i].Type != colwire.StreamColType(colTypes[i]) {
				same = false
				break
			}
		}
	}
	if same {
		c.enc.Reset()
		return c.enc
	}
	if cap(c.spec) < ncols {
		c.spec = make([]colwire.StreamColSpec, ncols)
	} else {
		c.spec = c.spec[:ncols]
	}
	for i := range ncols {
		c.spec[i] = colwire.StreamColSpec{
			Type:           colwire.StreamColType(colTypes[i]),
			MaxDictEntries: 65536,
		}
	}
	c.enc = colwire.NewStreamBatchEncoder(c.spec)
	return c.enc
}

func (c *csbaEncodeScratch) prepareCols(ncols, keepRows int) {
	if cap(c.colTypes) < ncols {
		c.colTypes = make([]byte, ncols)
		c.cols = make([]colwire.StreamColData, ncols)
		c.views = make([]storeio.RawStreamView, ncols)
		c.intColOff = make([]int, ncols)
		c.strColStart = make([]int, ncols)
		c.strColDec = make([]bool, ncols)
		c.nullColOff = make([]int, ncols)
	} else {
		c.colTypes = c.colTypes[:ncols]
		c.cols = c.cols[:ncols]
		c.views = c.views[:ncols]
		c.intColOff = c.intColOff[:ncols]
		c.strColStart = c.strColStart[:ncols]
		c.strColDec = c.strColDec[:ncols]
		c.nullColOff = c.nullColOff[:ncols]
	}
	for i := range ncols {
		c.strColStart[i] = -1
		c.strColDec[i] = false
		c.nullColOff[i] = -1
	}
	c.selInts = c.selInts[:0]
	c.slab.reset()
	c.nullRows = c.nullRows[:0]

	colMaskBytes := (ncols + 7) / 8
	if cap(c.nullColMask) < colMaskBytes {
		c.nullColMask = make([]byte, colMaskBytes)
	} else {
		c.nullColMask = c.nullColMask[:colMaskBytes]
	}
	clear(c.nullColMask)
	c.anyNull = false

	if cap(c.keepLeafRow) < keepRows {
		c.keepLeafRow = make([]int, keepRows)
	} else {
		c.keepLeafRow = c.keepLeafRow[:keepRows]
	}
}

func unescapeSimpleJSONString(raw []byte) ([]byte, bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, false
	}
	inner := raw[1 : len(raw)-1]
	for _, ch := range inner {
		if ch < 0x20 || ch == '"' || ch == '\\' {
			return nil, false
		}
	}
	return inner, true
}

func rawCWPTLeafSize(frame *durable.RawStreamFrame, maskLen int) int {
	total := 20 + 4 + maskLen
	switch frame.Kind {
	case durable.RawFrameSingle:
		for i := range frame.Streams {
			total += 6 + len(frame.Streams[i].Raw)
		}
	case durable.RawFrameMasked:
		for i := range frame.Masked {
			total += 8 + len(frame.Masked[i].Present) + len(frame.Masked[i].Stream.Raw)
		}
	default:
		return 0
	}
	return total
}

func (s *sqlReadSink) tryAppendCSBA(dst []byte, frame *durable.RawStreamFrame, mask []byte, keepRows int) ([]byte, bool) {
	if frame.Kind != durable.RawFrameSingle && frame.Kind != durable.RawFrameMasked {
		return dst, false
	}
	var ncols int
	if frame.Kind == durable.RawFrameSingle {
		ncols = len(frame.Streams)
	} else {
		ncols = len(frame.Masked)
	}
	if ncols <= 0 || keepRows <= 0 {
		return dst, false
	}
	cwptBytes := rawCWPTLeafSize(frame, len(mask))
	c := &s.csba
	c.prepareCols(ncols, keepRows)

	k := 0
	for i, b := range mask {
		for b != 0 && k < keepRows {
			bit := bits.TrailingZeros8(b)
			c.keepLeafRow[k] = i*8 + bit
			k++
			b &= b - 1
		}
	}
	if k != keepRows {
		return dst, false
	}

	rowMaskBytes := (keepRows + 7) / 8
	strTotal := 0
	for col := range ncols {
		var mode storeio.RawColMaskMode
		var colMask []byte
		var stream *storeio.RawStreamView
		if frame.Kind == durable.RawFrameSingle {
			mode = storeio.RawColAllPresent
			rs := &frame.Streams[col]
			if err := storeio.OpenRawColumnStreamInto(&c.views[col], rs.Kind, rs.SubKind, rs.Rows, rs.Raw); err != nil {
				return dst, false
			}
			stream = &c.views[col]
		} else {
			m := &frame.Masked[col]
			mode = m.MaskMode
			colMask = m.Present
			if mode != storeio.RawColAbsent {
				if err := storeio.OpenRawColumnStreamInto(&c.views[col], m.Stream.Kind, m.Stream.SubKind, m.Stream.Rows, m.Stream.Raw); err != nil {
					return dst, false
				}
				stream = &c.views[col]
			}
		}

		markNull := func(r int) {
			if c.nullColOff[col] < 0 {
				off := len(c.nullRows)
				c.nullRows = slices.Grow(c.nullRows, rowMaskBytes)[:off+rowMaskBytes]
				clear(c.nullRows[off : off+rowMaskBytes])
				c.nullColOff[col] = off
				c.nullColMask[col>>3] |= 1 << uint(col&7)
				c.anyNull = true
			}
			c.nullRows[c.nullColOff[col]+(r>>3)] |= 1 << uint(r&7)
		}

		if mode == storeio.RawColAbsent {
			c.colTypes[col] = byte(colwire.StreamColDict)
			c.strColStart[col] = len(c.slab.off)
			for r := range keepRows {
				c.slab.appendNull()
				markNull(r)
			}
			strTotal += keepRows
			continue
		}

		switch stream.Kind() {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			vals, err := stream.DecodeInts(c.intsTmp)
			if err != nil {
				return dst, false
			}
			c.intsTmp = vals
			intOff := len(c.selInts)
			c.selInts = slices.Grow(c.selInts, keepRows)[:intOff+keepRows]
			sel := c.selInts[intOff : intOff+keepRows]
			if mode == storeio.RawColAllPresent {
				for r, lr := range c.keepLeafRow {
					sel[r] = vals[lr]
				}
			} else {
				dense := 0
				prev := 0
				for r, lr := range c.keepLeafRow {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						sel[r] = 0
						markNull(r)
						continue
					}
					sel[r] = vals[dense]
					dense++
				}
			}
			c.intColOff[col] = intOff
			c.colTypes[col] = byte(colwire.StreamColInt64)

		case storeio.RawStreamDictionary:
			entries, err := stream.DecodeDictionaryEntries(c.dictEntries)
			if err != nil {
				return dst, false
			}
			c.dictEntries = entries
			codes, err := stream.DecodeDictionaryCodes(c.dictCodes)
			if err != nil {
				clear(c.dictEntries)
				c.dictEntries = c.dictEntries[:0]
				return dst, false
			}
			c.dictCodes = codes
			if cap(c.dictOff) < len(entries) {
				c.dictOff = make([]uint32, len(entries))
				c.dictLn = make([]uint32, len(entries))
			} else {
				c.dictOff = c.dictOff[:len(entries)]
				c.dictLn = c.dictLn[:len(entries)]
			}
			for id, raw := range entries {
				if string(raw) == "null" {
					c.dictOff[id] = 0
					c.dictLn[id] = colByteSlabNull
					continue
				}
				inner, ok := unescapeSimpleJSONString(raw)
				if !ok || uint64(len(c.slab.data))+uint64(len(inner)) >= uint64(colByteSlabNull) {
					clear(c.dictEntries)
					c.dictEntries = c.dictEntries[:0]
					return dst, false
				}
				c.dictOff[id] = uint32(len(c.slab.data))
				c.dictLn[id] = uint32(len(inner))
				c.slab.data = append(c.slab.data, inner...)
			}
			clear(c.dictEntries)
			c.dictEntries = c.dictEntries[:0]

			c.strColStart[col] = len(c.slab.off)
			if mode == storeio.RawColAllPresent {
				for r, lr := range c.keepLeafRow {
					id := int(codes[lr])
					ln := c.dictLn[id]
					if ln == colByteSlabNull {
						c.slab.appendNull()
						markNull(r)
					} else {
						c.slab.appendSpan(c.dictOff[id], ln)
					}
				}
			} else {
				dense := 0
				prev := 0
				for r, lr := range c.keepLeafRow {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						c.slab.appendNull()
						markNull(r)
						continue
					}
					id := int(codes[dense])
					dense++
					ln := c.dictLn[id]
					if ln == colByteSlabNull {
						c.slab.appendNull()
						markNull(r)
					} else {
						c.slab.appendSpan(c.dictOff[id], ln)
					}
				}
			}
			c.colTypes[col] = byte(colwire.StreamColDict)
			strTotal += keepRows

		case storeio.RawStreamStructural, storeio.RawStreamAlphabet:
			isDec := false
			if stream.Kind() == storeio.RawStreamStructural {
				st := stream.Structural()
				if st == nil {
					return dst, false
				}
				isDec = st.Kind() == storeio.StructuralALP
			}
			c.strColStart[col] = len(c.slab.off)
			c.strColDec[col] = isDec
			dense := 0
			prev := 0
			for r, lr := range c.keepLeafRow {
				idx := lr
				if mode == storeio.RawColMasked {
					dense += countMaskBitsRange(colMask, prev, lr)
					prev = lr + 1
					if (colMask[lr>>3]>>(lr&7))&1 == 0 {
						c.slab.appendNull()
						markNull(r)
						continue
					}
					idx = dense
					dense++
				}
				st := len(c.slab.data)
				var ok bool
				c.slab.data, ok = stream.AppendRow(c.slab.data, idx)
				if !ok || uint64(len(c.slab.data)) >= uint64(colByteSlabNull) {
					return dst, false
				}
				raw := c.slab.data[st:]
				if string(raw) == "null" {
					c.slab.data = c.slab.data[:st]
					c.slab.appendNull()
					markNull(r)
					continue
				}
				if isDec {
					if len(raw) == 0 || raw[0] == '"' {
						return dst, false
					}
					c.slab.appendSpan(uint32(st), uint32(len(raw)))
				} else {
					inner, ok := unescapeSimpleJSONString(raw)
					if !ok {
						return dst, false
					}
					copy(c.slab.data[st:], inner)
					c.slab.data = c.slab.data[:st+len(inner)]
					c.slab.appendSpan(uint32(st), uint32(len(inner)))
				}
			}
			if isDec {
				c.colTypes[col] = byte(colwire.StreamColDecimal)
			} else {
				c.colTypes[col] = byte(colwire.StreamColStructural)
			}
			strTotal += keepRows

		default:
			return dst, false
		}
	}

	if cap(c.strRows) < strTotal {
		c.strRows = make([][]byte, strTotal)
	} else {
		c.strRows = c.strRows[:strTotal]
	}
	strCursor := 0
	for col := range ncols {
		start := c.strColStart[col]
		if start < 0 {
			off := c.intColOff[col]
			c.cols[col] = colwire.StreamColData{Ints: c.selInts[off : off+keepRows]}
			continue
		}
		var nullVal []byte
		if c.strColDec[col] {
			nullVal = csbaZeroDecimal
		}
		rows := c.slab.materializeInto(c.strRows[strCursor:], start, keepRows, nullVal)
		strCursor += keepRows
		c.cols[col] = colwire.StreamColData{Strings: rows}
	}

	hdrBytes := 20 + ncols
	var flags byte
	if c.anyNull {
		flags = csbaFlagNulls
		hdrBytes += len(c.nullColMask)
		for col := range ncols {
			if c.nullColOff[col] >= 0 {
				hdrBytes += rowMaskBytes
			}
		}
	}
	start := len(dst)
	dst = slices.Grow(dst, hdrBytes)[:start+hdrBytes]
	bodyHdr := dst[start+20 : start+hdrBytes]
	pos := copy(bodyHdr, c.colTypes)
	if c.anyNull {
		pos += copy(bodyHdr[pos:], c.nullColMask)
		for col := range ncols {
			if off := c.nullColOff[col]; off >= 0 {
				pos += copy(bodyHdr[pos:], c.nullRows[off:off+rowMaskBytes])
			}
		}
	}

	enc := c.ensureEncoder(ncols, c.colTypes)
	var err error
	dst, err = enc.EncodeBatchInto(dst, c.cols)
	clear(c.strRows)
	c.strRows = c.strRows[:0]
	clear(c.cols)
	if err != nil {
		return dst[:start], false
	}

	bodyLen := len(dst) - start - 20
	if 20+bodyLen >= cwptBytes {
		return dst[:start], false
	}

	hdr := dst[start : start+20]
	hdr[0], hdr[1], hdr[2], hdr[3] = 'C', 'S', 'B', 'A'
	hdr[4] = csbaVersion
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(ncols))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(keepRows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(hdr[16:20], storeio.PageChecksum(dst[start+20:]))
	return dst, true
}

var csbaZeroDecimal = []byte("0")

// countMaskBitsRange returns the number of set bits in mask at bit positions [start, end).
func countMaskBitsRange(mask []byte, start, end int) int {
	if start >= end {
		return 0
	}
	sb := start >> 3
	eb := end >> 3
	if sb == eb {
		lo := byte(0xff << uint(start&7))
		hi := byte((1 << uint(end&7)) - 1)
		return bits.OnesCount8(mask[sb] & lo & hi)
	}
	count := bits.OnesCount8(mask[sb] >> uint(start&7))
	for i := sb + 1; i < eb; i++ {
		count += bits.OnesCount8(mask[i])
	}
	if rem := uint(end & 7); rem != 0 {
		count += bits.OnesCount8(mask[eb] & byte((1<<rem)-1))
	}
	return count
}
