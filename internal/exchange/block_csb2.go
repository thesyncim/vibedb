package exchange

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"
	"strconv"
	"sync"

	"github.com/pierrec/lz4/v4"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// xcb2Magic identifies an exchange CSB2 block envelope ("XCB2").
	// As a little-endian uint32 it is 0x32424358 (~843 MiB), far above
	// MaxBatchBytes (4 MiB), so it cannot collide with any valid colwire v1 block.
	xcb2Magic       = "XCB2"
	xcb2Version     = 1
	xcb2FlagLZ4     = 1
	xcb2HeaderFixed = 8 // magic(4)+ver(1)+flags(1)+colCount(2)
	xcb2CRCBytes    = 4
	xcb2LZ4MinBytes = 256
	xcb2MinRows     = 8 // small blocks stay on colwire v1 plain framing

	xcbColInt64      uint8 = 0
	xcbColDecimal    uint8 = 1
	xcbColDict       uint8 = 2
	xcbColStructural uint8 = 3
)

var (
	xcb2CRCTable = crc32.MakeTable(crc32.Castagnoli)

	csb2EncPool = sync.Pool{New: func() any { return new(csb2EncState) }}
	csb2DecPool = sync.Pool{New: func() any { return new(csb2DecState) }}
)

func isXCB2(data []byte) bool {
	return len(data) >= 4 &&
		data[0] == 'X' && data[1] == 'C' && data[2] == 'B' && data[3] == '2'
}

func xcbColType(kind uint8) colwire.StreamColType {
	switch kind {
	case xcbColInt64:
		return colwire.StreamColInt64
	case xcbColDecimal:
		return colwire.StreamColDecimal
	case xcbColDict:
		return colwire.StreamColDict
	default:
		return colwire.StreamColStructural
	}
}

func fillCSB2Spec(dst []colwire.StreamColSpec, kinds []uint8) []colwire.StreamColSpec {
	dst = slices.Grow(dst[:0], len(kinds))[:len(kinds)]
	for i, k := range kinds {
		s := colwire.StreamColSpec{Type: xcbColType(k)}
		if k == xcbColDict {
			s.MaxDictEntries = colwire.DefaultStreamDictMaxEntries
		}
		dst[i] = s
	}
	return dst
}

func sameCSB2Spec(a, b []colwire.StreamColSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// isCSB2Int reports whether cell is a canonical int64 value without a -0 spelling.
func isCSB2Int(c *query.Cell) (int64, bool) {
	v, ok := c.Int64()
	if !ok {
		return 0, false
	}
	if raw := c.Payload(); len(raw) != 0 && raw[0] == '-' && v == 0 {
		return 0, false
	}
	return v, true
}

// isCSB2Decimal reports whether cell is a non-integer finite JSON number with an exact spelling.
func isCSB2Decimal(c *query.Cell) ([]byte, bool) {
	if c.Kind() != query.TypeNumber {
		return nil, false
	}
	if _, isInt := c.Int64(); isInt {
		return nil, false
	}
	raw := c.Payload()
	if len(raw) == 0 {
		return nil, false
	}
	f, ok := c.Float64()
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, false
	}
	return raw, true
}

// isCSB2CleanString reports whether cell is a clean unescaped JSON string and
// returns its unquoted content bytes.
func isCSB2CleanString(c *query.Cell) ([]byte, bool) {
	raw := query.CleanStringSpelling(c)
	if len(raw) < 2 {
		return nil, false
	}
	return raw[1 : len(raw)-1], true
}

// classifyCSB2Cell returns the XCB2 column class for a single cell (using
// xcbColStructural as the generic clean-string class before cardinality choice).
func classifyCSB2Cell(c *query.Cell) (uint8, bool) {
	if _, ok := isCSB2Int(c); ok {
		return xcbColInt64, true
	}
	if _, ok := isCSB2Decimal(c); ok {
		return xcbColDecimal, true
	}
	if _, ok := isCSB2CleanString(c); ok {
		return xcbColStructural, true
	}
	return 0, false
}

// looksStructural reports whether s matches a shape handled by CSB2's CSW1
// structural codecs (UUID, UTC timestamp, or IPv4).
func looksStructural(s []byte) bool {
	n := len(s)
	// UUID: 8-4-4-4-12
	if n == 36 && s[8] == '-' && s[13] == '-' && s[18] == '-' && s[23] == '-' {
		return true
	}
	// UTC timestamp: YYYY-MM-DDTHH:MM:SS...Z
	if n >= 20 && s[4] == '-' && s[7] == '-' && s[10] == 'T' && s[13] == ':' && s[16] == ':' && s[n-1] == 'Z' {
		return true
	}
	// IPv4: 7..15 bytes, digits and 3 dots
	if n >= 7 && n <= 15 {
		dots := 0
		ok := true
		for _, b := range s {
			if b == '.' {
				dots++
			} else if b < '0' || b > '9' {
				ok = false
				break
			}
		}
		if ok && dots == 3 {
			return true
		}
	}
	return false
}

func fnv1a64(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}

// pickStringColKind chooses xcbColDict vs xcbColStructural with zero allocations
// using a small stack hash table over up to 128 sampled rows.
func pickStringColKind(rows [][]byte) uint8 {
	n := len(rows)
	if n == 0 {
		return xcbColStructural
	}
	if looksStructural(rows[0]) {
		return xcbColStructural
	}
	const sampleCap = 128
	sample := min(n, sampleCap)
	var table [256]uint64
	distinct := 0
	for i := range sample {
		h := fnv1a64(rows[i])
		idx := uint8(h ^ (h >> 8))
		for {
			cur := table[idx]
			if cur == 0 {
				table[idx] = h
				distinct++
				break
			}
			if cur == h {
				break
			}
			idx++
		}
		if distinct*2 > sample {
			return xcbColStructural
		}
	}
	return xcbColDict
}

// pickStringColKindStaged chooses xcbColDict vs xcbColStructural directly over
// a pointer-free staged column.
func pickStringColKindStaged(st *csb2ColStage) uint8 {
	n := len(st.ends)
	if n == 0 {
		return xcbColStructural
	}
	if looksStructural(st.bytes[:st.ends[0]]) {
		return xcbColStructural
	}
	const sampleCap = 128
	sample := min(n, sampleCap)
	var table [256]uint64
	distinct := 0
	var start uint32
	for i := range sample {
		end := st.ends[i]
		h := fnv1a64(st.bytes[start:end])
		start = end
		idx := uint8(h ^ (h >> 8))
		for {
			cur := table[idx]
			if cur == 0 {
				table[idx] = h
				distinct++
				break
			}
			if cur == h {
				break
			}
			idx++
		}
		if distinct*2 > sample {
			return xcbColStructural
		}
	}
	return xcbColDict
}

// csb2ColStage is a pointer-free (noscan) per-column staging buffer used by
// Producer blocks so staged rows never incur GC pointer scanning.
type csb2ColStage struct {
	kind  uint8
	ints  []int64
	bytes []byte
	ends  []uint32
}

func (s *csb2ColStage) reset() {
	s.kind = 0
	s.ints = s.ints[:0]
	s.bytes = s.bytes[:0]
	s.ends = s.ends[:0]
}

// appendCells gathers rows at positions from col into s, failing cleanly if any
// cell violates the column's homogeneous XCB2 type.
func (s *csb2ColStage) appendCells(col []query.Cell, positions []int32, setKind bool) bool {
	if len(positions) == 0 {
		return true
	}
	if setKind {
		k, ok := classifyCSB2Cell(&col[positions[0]])
		if !ok {
			return false
		}
		s.kind = k
	}
	switch s.kind {
	case xcbColInt64:
		s.ints = slices.Grow(s.ints, len(positions))
		for _, pos := range positions {
			v, ok := isCSB2Int(&col[pos])
			if !ok {
				return false
			}
			s.ints = append(s.ints, v)
		}
		return true
	case xcbColDecimal:
		s.ends = slices.Grow(s.ends, len(positions))
		for _, pos := range positions {
			raw, ok := isCSB2Decimal(&col[pos])
			if !ok {
				return false
			}
			if uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends = append(s.ends, uint32(len(s.bytes)))
		}
		return true
	case xcbColDict, xcbColStructural:
		s.ends = slices.Grow(s.ends, len(positions))
		for _, pos := range positions {
			raw, ok := isCSB2CleanString(&col[pos])
			if !ok {
				return false
			}
			if uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends = append(s.ends, uint32(len(s.bytes)))
		}
		return true
	default:
		return false
	}
}

// appendAllCells appends every cell in col into s (used by AppendBlock fast path).
func (s *csb2ColStage) appendAllCells(col []query.Cell) bool {
	if len(col) == 0 {
		return false
	}
	k, ok := classifyCSB2Cell(&col[0])
	if !ok {
		return false
	}
	s.kind = k
	switch k {
	case xcbColInt64:
		s.ints = slices.Grow(s.ints[:0], len(col))[:len(col)]
		for i := range col {
			v, ok := isCSB2Int(&col[i])
			if !ok {
				return false
			}
			s.ints[i] = v
		}
		return true
	case xcbColDecimal:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], len(col))[:len(col)]
		for i := range col {
			raw, ok := isCSB2Decimal(&col[i])
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends[i] = uint32(len(s.bytes))
		}
		return true
	case xcbColStructural:
		s.bytes = s.bytes[:0]
		s.ends = slices.Grow(s.ends[:0], len(col))[:len(col)]
		for i := range col {
			raw, ok := isCSB2CleanString(&col[i])
			if !ok || uint64(len(s.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			s.bytes = append(s.bytes, raw...)
			s.ends[i] = uint32(len(s.bytes))
		}
		return true
	default:
		return false
	}
}

type csb2EncState struct {
	spec    []colwire.StreamColSpec
	need    []colwire.StreamColSpec
	enc     *colwire.StreamBatchEncoder
	kinds   []uint8
	cols    []colwire.StreamColData
	strRows [][]byte
	stages  []csb2ColStage
	rawBuf  []byte
	lz4Buf  []byte
	lz4Comp lz4.Compressor
}

func (e *csb2EncState) ensureEncoder(kinds []uint8) *colwire.StreamBatchEncoder {
	e.need = fillCSB2Spec(e.need[:0], kinds)
	if e.enc == nil || !sameCSB2Spec(e.spec, e.need) {
		e.spec = slices.Grow(e.spec[:0], len(e.need))[:len(e.need)]
		copy(e.spec, e.need)
		e.enc = colwire.NewStreamBatchEncoder(e.spec)
	} else {
		e.enc.Reset()
	}
	return e.enc
}

func (e *csb2EncState) encodeStages(dst []byte, stages []csb2ColStage, n int) ([]byte, bool) {
	numCols := len(stages)
	if numCols == 0 || numCols > int(MaxBlockColumns) || n < xcb2MinRows {
		return dst, false
	}
	e.kinds = slices.Grow(e.kinds[:0], numCols)[:numCols]
	e.cols = slices.Grow(e.cols[:0], numCols)[:numCols]

	totalStrRows := 0
	for c := range stages {
		k := stages[c].kind
		if k == xcbColStructural || k == xcbColDict {
			k = pickStringColKindStaged(&stages[c])
		}
		e.kinds[c] = k
		if k != xcbColInt64 {
			totalStrRows += n
		}
	}

	e.strRows = slices.Grow(e.strRows[:0], totalStrRows)[:totalStrRows]
	rowOff := 0
	for c := range stages {
		st := &stages[c]
		if e.kinds[c] == xcbColInt64 {
			e.cols[c] = colwire.StreamColData{Ints: st.ints[:n]}
			continue
		}
		chunk := e.strRows[rowOff : rowOff+n]
		rowOff += n
		var start uint32
		b := st.bytes
		ends := st.ends[:n]
		for i, end := range ends {
			chunk[i] = b[start:end:end]
			start = end
		}
		e.cols[c] = colwire.StreamColData{Strings: chunk}
	}

	start := len(dst)
	hdrLen := xcb2HeaderFixed + numCols + xcb2CRCBytes
	if cap(dst)-start < hdrLen {
		grown := make([]byte, start+hdrLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+hdrLen]
	}

	enc := e.ensureEncoder(e.kinds)
	rawFrame, err := enc.EncodeBatchInto(e.rawBuf[:0], e.cols)
	if err != nil {
		return dst[:start], false
	}
	e.rawBuf = rawFrame

	flags := uint8(0)
	payload := rawFrame
	var rawLenPrefix [4]byte
	if len(rawFrame) >= xcb2LZ4MinBytes {
		bound := lz4.CompressBlockBound(len(rawFrame))
		e.lz4Buf = slices.Grow(e.lz4Buf[:0], bound)[:bound]
		nComp, cerr := e.lz4Comp.CompressBlock(rawFrame, e.lz4Buf)
		// Only apply LZ4 when it saves at least 12.5% (including the 4-byte raw length prefix).
		if cerr == nil && nComp > 0 && nComp+4 < len(rawFrame)-len(rawFrame)/8 {
			flags = xcb2FlagLZ4
			binary.LittleEndian.PutUint32(rawLenPrefix[:], uint32(len(rawFrame)))
			payload = e.lz4Buf[:nComp]
		}
	}

	hdr := dst[start : start+xcb2HeaderFixed+numCols]
	copy(hdr[:4], xcb2Magic)
	hdr[4] = xcb2Version
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(numCols))
	copy(hdr[8:], e.kinds)
	hdrCRC := crc32.Checksum(hdr, xcb2CRCTable)
	binary.LittleEndian.PutUint32(dst[start+xcb2HeaderFixed+numCols:start+hdrLen], hdrCRC)
	if flags&xcb2FlagLZ4 != 0 {
		dst = append(dst, rawLenPrefix[:]...)
		bodyStart := len(dst)
		dst = append(dst, payload...)
		var bodyCRC [xcb2CRCBytes]byte
		binary.LittleEndian.PutUint32(bodyCRC[:], crc32.Checksum(dst[bodyStart-4:], xcb2CRCTable))
		dst = append(dst, bodyCRC[:]...)
		return dst, true
	}
	dst = append(dst, payload...)
	return dst, true
}

func (e *csb2EncState) tryEncodeRows(dst []byte, rows *colwire.Rows) ([]byte, bool) {
	n := rows.Len()
	numCols := rows.Columns()
	if n < xcb2MinRows || numCols == 0 || numCols > int(MaxBlockColumns) {
		return dst, false
	}
	if cap(e.stages) < numCols {
		e.stages = make([]csb2ColStage, numCols)
	} else {
		e.stages = e.stages[:numCols]
	}
	for c := range numCols {
		if !e.stages[c].appendAllCells(rows.Column(c)) {
			return dst, false
		}
	}
	return e.encodeStages(dst, e.stages, n)
}

func parseXCB2Header(data []byte, wantCols int) (kinds []uint8, flags uint8, body []byte, err error) {
	if len(data) < xcb2HeaderFixed+xcb2CRCBytes+4 {
		return nil, 0, nil, ErrBlockData
	}
	if !isXCB2(data) || data[4] != xcb2Version || (data[5]&^uint8(xcb2FlagLZ4)) != 0 {
		return nil, 0, nil, ErrBlockData
	}
	flags = data[5]
	colCount := int(binary.LittleEndian.Uint16(data[6:8]))
	if colCount == 0 || colCount != wantCols || uint64(colCount) > uint64(MaxBlockColumns) {
		return nil, 0, nil, ErrBlockData
	}
	hdrEnd := xcb2HeaderFixed + colCount
	frameStart := hdrEnd + xcb2CRCBytes
	minBody := 20
	if flags&xcb2FlagLZ4 != 0 {
		minBody = 4 + 1 + xcb2CRCBytes
	}
	if len(data) < frameStart+minBody {
		return nil, 0, nil, ErrBlockData
	}
	wantCRC := binary.LittleEndian.Uint32(data[hdrEnd:frameStart])
	if crc32.Checksum(data[:hdrEnd], xcb2CRCTable) != wantCRC {
		return nil, 0, nil, ErrBlockData
	}
	kinds = data[xcb2HeaderFixed:hdrEnd]
	for _, k := range kinds {
		if k > xcbColStructural {
			return nil, 0, nil, ErrBlockData
		}
	}
	return kinds, flags, data[frameStart:], nil
}

type csb2DecState struct {
	spec    []colwire.StreamColSpec
	need    []colwire.StreamColSpec
	dec     *colwire.StreamBatchDecoder
	out     colwire.StreamBatchOutput
	colBufs [][]query.Cell
	tmp     colwire.Rows
	lz4Buf  []byte
}

func (d *csb2DecState) ensureScratch(columns, n int) {
	if cap(d.colBufs) < columns {
		d.colBufs = make([][]query.Cell, columns)
	} else {
		d.colBufs = d.colBufs[:columns]
	}
	needRebuild := d.tmp.Columns() != columns || d.tmp.Len() < n
	for c := range columns {
		if cap(d.colBufs[c]) < n {
			d.colBufs[c] = make([]query.Cell, n)
			needRebuild = true
		} else if needRebuild {
			d.colBufs[c] = d.colBufs[c][:n]
		}
	}
	if needRebuild {
		targetN := max(n, d.tmp.Len())
		if d.tmp.Columns() != columns {
			targetN = n
		}
		d.tmp.Reset(0)
		for c := range columns {
			if len(d.colBufs[c]) < targetN {
				d.colBufs[c] = make([]query.Cell, targetN)
			} else {
				d.colBufs[c] = d.colBufs[c][:targetN]
			}
			d.tmp.SetColumn(c, d.colBufs[c])
		}
	}
}

func (d *csb2DecState) ensureDecoder(kinds []uint8) *colwire.StreamBatchDecoder {
	d.need = fillCSB2Spec(d.need[:0], kinds)
	if d.dec == nil || !sameCSB2Spec(d.spec, d.need) {
		d.spec = slices.Grow(d.spec[:0], len(d.need))[:len(d.need)]
		copy(d.spec, d.need)
		d.dec = colwire.NewStreamBatchDecoder(d.spec)
	} else {
		d.dec.Reset()
	}
	return d.dec
}

// fastParseDecimalFloat64 parses common plain canonical decimals (e.g. "123.45",
// "-0.5") without strconv overhead, falling back to strconv.ParseFloat.
func fastParseDecimalFloat64(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 {
		return 0, false
	}
	// Fast path: optional '-', up to 15 total digits, optional single '.'.
	if n <= 18 {
		pos := 0
		neg := false
		if raw[0] == '-' {
			neg = true
			pos = 1
		}
		if pos < n {
			var mant uint64
			digits := 0
			fracDigits := 0
			seenDot := false
			ok := true
			for ; pos < n; pos++ {
				b := raw[pos]
				if b == '.' {
					if seenDot {
						ok = false
						break
					}
					seenDot = true
					continue
				}
				d := b - '0'
				if d > 9 {
					ok = false
					break
				}
				digits++
				if digits > 15 {
					ok = false
					break
				}
				mant = mant*10 + uint64(d)
				if seenDot {
					fracDigits++
				}
			}
			if ok && digits > 0 && fracDigits <= 10 {
				var pow10 = [11]float64{
					1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
				}
				f := float64(mant)
				if fracDigits > 0 {
					f /= pow10[fracDigits]
				}
				if neg {
					f = -f
				}
				return f, true
			}
		}
	}
	f, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func isValidCleanStringContent(b []byte) bool {
	return bytes.IndexByte(b, '"') < 0 && bytes.IndexByte(b, '\\') < 0
}

// readXCB2 decodes an XCB2/CSB2 batch into rows. If reusableArena is non-nil it
// reuses *reusableArena (zero allocations once warm); otherwise it allocates a
// single flat noscan []byte slab when non-integer columns are present so decoded
// cells remain valid after decoder.Detach().
func readXCB2(rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	st := csb2DecPool.Get().(*csb2DecState)
	defer csb2DecPool.Put(st)
	return readXCB2WithState(st, rows, batch, columns, reusableArena)
}

func readXCB2WithState(st *csb2DecState, rows *colwire.Rows, batch *Batch, columns int, reusableArena *[]byte) error {
	kinds, flags, body, err := parseXCB2Header(batch.Data, columns)
	if err != nil {
		return err
	}

	frame := body
	if flags&xcb2FlagLZ4 != 0 {
		bodyPayloadLen := len(body) - xcb2CRCBytes
		wantBodyCRC := binary.LittleEndian.Uint32(body[bodyPayloadLen:])
		if crc32.Checksum(body[:bodyPayloadLen], xcb2CRCTable) != wantBodyCRC {
			return ErrBlockData
		}
		rawLen := int(binary.LittleEndian.Uint32(body[:4]))
		if rawLen < 20 || rawLen > maxDecodedBlock {
			return ErrBlockData
		}
		st.lz4Buf = slices.Grow(st.lz4Buf[:0], rawLen)[:rawLen]
		uncomp, uerr := lz4.UncompressBlock(body[4:bodyPayloadLen], st.lz4Buf)
		if uerr != nil || uncomp != rawLen {
			return ErrBlockData
		}
		frame = st.lz4Buf[:uncomp]
	}

	dec := st.ensureDecoder(kinds)
	if err := dec.DecodeBatchInto(&st.out, frame); err != nil {
		return errors.Join(ErrBlockData, err)
	}
	n := st.out.RowCount
	if uint32(n) != batch.Rows || uint64(columns)*uint64(n) > MaxBlockCells {
		return ErrBlockData
	}

	// Pre-compute total flat byte slab needed for decimals and quoted strings.
	totalBytes := 0
	for c, k := range kinds {
		switch k {
		case xcbColDecimal:
			for _, raw := range st.out.Cols[c].Strings {
				totalBytes += len(raw)
			}
		case xcbColDict, xcbColStructural:
			for _, raw := range st.out.Cols[c].Strings {
				totalBytes += len(raw) + 2
			}
		}
	}
	if totalBytes > maxDecodedBlock {
		return ErrBlockData
	}

	var arena []byte
	if totalBytes > 0 {
		if reusableArena != nil {
			arena = slices.Grow((*reusableArena)[:0], totalBytes)[:0]
		} else {
			arena = make([]byte, 0, totalBytes)
		}
	}

	st.ensureScratch(columns, n)
	for c, k := range kinds {
		cells := st.colBufs[c][:n]
		switch k {
		case xcbColInt64:
			vals := st.out.Cols[c].Ints
			if len(vals) != n {
				return ErrBlockData
			}
			for i, v := range vals {
				cells[i] = query.Int64Cell(v)
			}
		case xcbColDecimal:
			strs := st.out.Cols[c].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return ErrBlockData
				}
				start := len(arena)
				arena = append(arena, raw...)
				cells[i] = query.FloatSpellingCell(f, arena[start:len(arena):len(arena)])
			}
		case xcbColDict, xcbColStructural:
			strs := st.out.Cols[c].Strings
			if len(strs) != n {
				return ErrBlockData
			}
			for i, raw := range strs {
				if !isValidCleanStringContent(raw) {
					return ErrBlockData
				}
				start := len(arena)
				arena = append(arena, '"')
				arena = append(arena, raw...)
				arena = append(arena, '"')
				cells[i] = query.QuotedStringCell(arena[start:len(arena):len(arena)])
			}
		default:
			return ErrBlockData
		}
	}
	rows.Reset(columns)
	rows.AppendRange(&st.tmp, 0, n)
	if reusableArena != nil && totalBytes > 0 {
		*reusableArena = arena
	}
	return nil
}

// BlockDecoder decodes both XCB2/CSB2 and legacy colwire v1 exchange blocks
// with zero warm heap allocations when cells are consumed before the next call.
type BlockDecoder struct {
	legacy colwire.Decoder
	arena  []byte
}

// Read decodes batch into rows. Cells remain valid until the next Read, Detach,
// or Release call.
func (d *BlockDecoder) Read(rows *colwire.Rows, batch *Batch, columns int) error {
	if isXCB2(batch.Data) {
		return readXCB2(rows, batch, columns, &d.arena)
	}
	return ReadBlock(&d.legacy, rows, batch, columns)
}

// Detach drops borrowed text arenas so previously read cells remain immutable
// while the decoder serves subsequent blocks.
func (d *BlockDecoder) Detach() {
	d.legacy.Detach()
	d.arena = nil
}

// Release releases transient scratch while retaining reusable backing memory.
func (d *BlockDecoder) Release() {
	d.legacy.Release()
	d.arena = d.arena[:0]
}

// materializeStageToHeld converts pointer-free staged columns back into
// colwire.Rows when a later batch forces a fallback to legacy colwire v1.
func materializeStageToHeld(stages []csb2ColStage, n int, held *colwire.Rows, arena []byte) ([]byte, error) {
	numCols := len(stages)
	held.Reset(0)
	if n == 0 {
		held.Reset(numCols)
		return arena, nil
	}
	for c := range stages {
		st := &stages[c]
		cells := make([]query.Cell, n)
		switch st.kind {
		case xcbColInt64:
			for i := range n {
				cells[i] = query.Int64Cell(st.ints[i])
			}
		case xcbColDecimal:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				f, ok := fastParseDecimalFloat64(raw)
				if !ok {
					return arena, ErrBlockData
				}
				off := len(arena)
				arena = append(arena, raw...)
				cells[i] = query.FloatSpellingCell(f, arena[off:len(arena):len(arena)])
			}
		case xcbColDict, xcbColStructural:
			var start uint32
			for i := range n {
				end := st.ends[i]
				raw := st.bytes[start:end]
				start = end
				off := len(arena)
				arena = append(arena, '"')
				arena = append(arena, raw...)
				arena = append(arena, '"')
				cells[i] = query.QuotedStringCell(arena[off:len(arena):len(arena)])
			}
		default:
			return arena, ErrBlockData
		}
		held.SetColumn(c, cells)
	}
	return arena, nil
}
