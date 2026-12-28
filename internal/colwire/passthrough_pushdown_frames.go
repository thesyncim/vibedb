package colwire

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ColumnMaskMode returns col's presence mode on single-shape frames.
func (d *PassthroughDecoder) ColumnMaskMode(col int) storeio.RawColMaskMode {
	if len(d.colMaskModes) == 0 || d.multiShape {
		return storeio.RawColAllPresent
	}
	return d.colMaskModes[col]
}

// ColumnPresentMask returns col's LSB-first presence bitmap when its mask mode
// is RawColMasked, or nil otherwise.
func (d *PassthroughDecoder) ColumnPresentMask(col int) []byte {
	if len(d.colMasks) == 0 || d.multiShape {
		return nil
	}
	return d.colMasks[col]
}

// IsMultiShape reports whether the last decoded frame carries multiple shapes.
func (d *PassthroughDecoder) IsMultiShape() bool { return d.multiShape }

// ShapeCount returns the number of shapes in the last decoded frame (1 for
// single-shape frames, >=2 for multi-shape frames).
func (d *PassthroughDecoder) ShapeCount() int {
	if !d.multiShape {
		return 1
	}
	return d.shapeCount
}

// ShapeRows returns the row count belonging to shape.
func (d *PassthroughDecoder) ShapeRows(shape int) int {
	if !d.multiShape {
		return d.rows
	}
	return d.shapeRows[shape]
}

// RowShape returns the shape ordinal of row (0 for single-shape frames).
func (d *PassthroughDecoder) RowShape(row int) int {
	if !d.multiShape {
		return 0
	}
	return int(readPackedBitsU16(d.shapeCodes, row*int(d.shapeWidth), int(d.shapeWidth)))
}

// ShapeColumn returns the stream view, mask mode, and optional presence bitmap
// for (shape, col) in a multi-shape frame.
func (d *PassthroughDecoder) ShapeColumn(shape, col int) (*storeio.RawStreamView, storeio.RawColMaskMode, []byte) {
	if !d.multiShape {
		if len(d.colMaskModes) == 0 {
			return &d.cols[col], storeio.RawColAllPresent, nil
		}
		return &d.cols[col], d.colMaskModes[col], d.colMasks[col]
	}
	idx := shape*d.numCols + col
	return &d.cols[idx], d.colMaskModes[idx], d.colMasks[idx]
}

func (d *PassthroughDecoder) decodeMasked(body []byte, ncols, rows int) error {
	maskBytes := (rows + 7) / 8
	d.growCols(ncols, true)
	pos := 0
	for i := range ncols {
		var err error
		pos, err = d.decodeOneMaskedCol(body, pos, i, rows, maskBytes, false)
		if err != nil {
			d.Release()
			return err
		}
	}
	if pos != len(body) {
		d.Release()
		return ErrCorrupt
	}
	if !storeio.ValidateRawCrossStreamsDAG(d.cols, d.colMaskModes) {
		d.Release()
		return ErrCorrupt
	}
	d.numCols = ncols
	d.rows = rows
	d.multiShape = false
	d.shapeCount = 1
	return nil
}

func (d *PassthroughDecoder) decodeMultiShape(body []byte, ncols, rows int) error {
	if rows <= 0 || ncols <= 0 || len(body) < passthroughMultiMetaHdr {
		d.Release()
		return ErrCorrupt
	}
	shapeCount := int(binary.LittleEndian.Uint16(body[0:2]))
	shapeWidth := body[2]
	reserved := body[3]
	codesLen := binary.LittleEndian.Uint32(body[4:8])
	if shapeCount < 2 || reserved != 0 ||
		int(shapeWidth) != bits.Len(uint(shapeCount-1)) || shapeWidth > 16 {
		d.Release()
		return ErrCorrupt
	}
	wantCodesLen := (rows*int(shapeWidth) + 7) / 8
	pos := passthroughMultiMetaHdr
	if uint64(codesLen) != uint64(wantCodesLen) || uint64(codesLen) > uint64(len(body)-pos) {
		d.Release()
		return ErrCorrupt
	}
	shapeCodes := body[pos : pos+int(codesLen) : pos+int(codesLen)]
	pos += int(codesLen)
	if tail := uint((rows * int(shapeWidth)) & 7); tail != 0 && shapeCodes[len(shapeCodes)-1]>>tail != 0 {
		d.Release()
		return ErrCorrupt
	}
	if uint64(shapeCount)*4 > uint64(len(body)-pos) {
		d.Release()
		return ErrCorrupt
	}
	if cap(d.shapeRows) < shapeCount {
		d.shapeRows = make([]int, shapeCount)
	} else {
		d.shapeRows = d.shapeRows[:shapeCount]
	}
	if cap(d.shapeSeen) < shapeCount {
		d.shapeSeen = make([]int, shapeCount)
	} else {
		d.shapeSeen = d.shapeSeen[:shapeCount]
		clear(d.shapeSeen)
	}
	rowSum := uint64(0)
	for s := range shapeCount {
		sr := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
		pos += 4
		if sr <= 0 || sr > rows {
			d.Release()
			return ErrCorrupt
		}
		d.shapeRows[s] = sr
		rowSum += uint64(sr)
	}
	if rowSum != uint64(rows) {
		d.Release()
		return ErrCorrupt
	}
	// Verify every shapeCode is < shapeCount and exact histogram matches shapeRows.
	w := int(shapeWidth)
	switch w {
	case 1:
		if shapeCount == 2 {
			ones := countSetBits(shapeCodes)
			d.shapeSeen[1] = ones
			d.shapeSeen[0] = rows - ones
		} else {
			for r := range rows {
				sc := int((shapeCodes[r>>3] >> uint(r&7)) & 1)
				if sc >= shapeCount {
					d.Release()
					return ErrCorrupt
				}
				d.shapeSeen[sc]++
			}
		}
	case 2:
		for r := range rows {
			sc := int((shapeCodes[r>>2] >> uint((r&3)*2)) & 3)
			if sc >= shapeCount {
				d.Release()
				return ErrCorrupt
			}
			d.shapeSeen[sc]++
		}
	case 4:
		for r := range rows {
			sc := int((shapeCodes[r>>1] >> uint((r&1)*4)) & 0x0f)
			if sc >= shapeCount {
				d.Release()
				return ErrCorrupt
			}
			d.shapeSeen[sc]++
		}
	case 8:
		for _, b := range shapeCodes[:rows] {
			sc := int(b)
			if sc >= shapeCount {
				d.Release()
				return ErrCorrupt
			}
			d.shapeSeen[sc]++
		}
	default:
		for r := range rows {
			sc := int(readPackedBitsU16(shapeCodes, r*w, w))
			if sc >= shapeCount {
				d.Release()
				return ErrCorrupt
			}
			d.shapeSeen[sc]++
		}
	}
	for s := range shapeCount {
		if d.shapeSeen[s] != d.shapeRows[s] {
			d.Release()
			return ErrCorrupt
		}
	}

	total := shapeCount * ncols
	d.growCols(total, true)
	for s := range shapeCount {
		sr := d.shapeRows[s]
		maskBytes := (sr + 7) / 8
		base := s * ncols
		for c := range ncols {
			var err error
			pos, err = d.decodeOneMaskedCol(body, pos, base+c, sr, maskBytes, true)
			if err != nil {
				d.Release()
				return err
			}
		}
	}
	if pos != len(body) {
		d.Release()
		return ErrCorrupt
	}
	for s := range shapeCount {
		base := s * ncols
		if !storeio.ValidateRawCrossStreamsDAG(d.cols[base:base+ncols], d.colMaskModes[base:base+ncols]) {
			d.Release()
			return ErrCorrupt
		}
	}
	d.numCols = ncols
	d.rows = rows
	d.multiShape = true
	d.shapeCount = shapeCount
	d.shapeWidth = shapeWidth
	d.shapeCodes = shapeCodes
	return nil
}

func (d *PassthroughDecoder) growCols(n int, withMasks bool) {
	if cap(d.cols) < n {
		d.cols = make([]storeio.RawStreamView, n)
	} else {
		d.cols = d.cols[:n]
	}
	if withMasks {
		if cap(d.colMaskModes) < n {
			d.colMaskModes = make([]storeio.RawColMaskMode, n)
		} else {
			d.colMaskModes = d.colMaskModes[:n]
		}
		if cap(d.colMasks) < n {
			d.colMasks = make([][]byte, n)
		} else {
			d.colMasks = d.colMasks[:n]
		}
	} else {
		d.colMaskModes = d.colMaskModes[:0]
		d.colMasks = d.colMasks[:0]
	}
}

func (d *PassthroughDecoder) decodeOneMaskedCol(body []byte, pos, idx, shapeRows, maskBytes int, multi bool) (int, error) {
	if pos+passthroughMaskedColHdr > len(body) {
		return 0, ErrCorrupt
	}
	kind := storeio.RawStreamKind(body[pos])
	subKind := body[pos+1]
	mode := storeio.RawColMaskMode(body[pos+2])
	reserved := body[pos+3]
	rawLen := binary.LittleEndian.Uint32(body[pos+4 : pos+8])
	pos += passthroughMaskedColHdr
	if reserved != 0 {
		return 0, ErrCorrupt
	}
	switch mode {
	case storeio.RawColAbsent:
		if rawLen != 0 || kind != storeio.RawStreamNone || subKind != 0 {
			return 0, ErrCorrupt
		}
		d.cols[idx].Clear()
		d.colMaskModes[idx] = storeio.RawColAbsent
		d.colMasks[idx] = nil
		return pos, nil
	case storeio.RawColAllPresent:
		if rawLen == 0 || uint64(rawLen) > uint64(len(body)-pos) {
			return 0, ErrCorrupt
		}
		raw := body[pos : pos+int(rawLen) : pos+int(rawLen)]
		pos += int(rawLen)
		if err := storeio.OpenRawColumnStreamInto(&d.cols[idx], kind, subKind, shapeRows, raw); err != nil {
			return 0, ErrCorrupt
		}
		if multi && kind == storeio.RawStreamRankAffine {
			return 0, ErrCorrupt
		}
		d.colMaskModes[idx] = storeio.RawColAllPresent
		d.colMasks[idx] = nil
		return pos, nil
	case storeio.RawColMasked:
		if uint64(maskBytes) > uint64(len(body)-pos) {
			return 0, ErrCorrupt
		}
		mask := body[pos : pos+maskBytes : pos+maskBytes]
		pos += maskBytes
		pop, ok := popcountValidMask(mask, shapeRows)
		if !ok || rawLen == 0 || uint64(rawLen) > uint64(len(body)-pos) {
			return 0, ErrCorrupt
		}
		raw := body[pos : pos+int(rawLen) : pos+int(rawLen)]
		pos += int(rawLen)
		if err := storeio.OpenRawColumnStreamInto(&d.cols[idx], kind, subKind, pop, raw); err != nil {
			return 0, ErrCorrupt
		}
		if kind == storeio.RawStreamRankAffine {
			return 0, ErrCorrupt
		}
		d.colMaskModes[idx] = storeio.RawColMasked
		d.colMasks[idx] = mask
		return pos, nil
	default:
		return 0, ErrCorrupt
	}
}

// applyPassthroughTake wraps the frame starting at start with passthroughFlagLimit
// and a 4-byte little-endian takeRows prefix inside the CRC32C-protected body.
func applyPassthroughTake(dst []byte, start, rows, takeRows int) ([]byte, error) {
	if takeRows <= 0 || takeRows > rows {
		return dst[:start], ErrCorrupt
	}
	if takeRows == rows {
		return dst, nil
	}
	bodyLen := uint64(len(dst) - start - passthroughHdrLen)
	if bodyLen+4 > math.MaxUint32 {
		return dst[:start], ErrCorrupt
	}
	dst = slices.Grow(dst, 4)[:len(dst)+4]
	bodyStart := start + passthroughHdrLen
	copy(dst[bodyStart+4:], dst[bodyStart:len(dst)-4])
	binary.LittleEndian.PutUint32(dst[bodyStart:bodyStart+4], uint32(takeRows))
	dst[start+5] |= passthroughFlagLimit
	newBodyLen := uint32(bodyLen + 4)
	binary.LittleEndian.PutUint32(dst[start+12:start+16], newBodyLen)
	body := dst[bodyStart : bodyStart+int(newBodyLen)]
	binary.LittleEndian.PutUint32(dst[start+16:start+20], crc32.Checksum(body, castagnoli))
	return dst, nil
}

// AppendPassthroughBatchTake appends a single-shape CWPT frame capped to takeRows
// without re-encoding or copying columns out of the leaf.
func AppendPassthroughBatchTake(dst []byte, rows, takeRows int, cols []storeio.RawColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughTake(dst, start, rows, takeRows)
}

// AppendMaskedPassthroughBatchTake appends a masked single-shape CWPT frame
// capped to takeRows without re-encoding columns.
func AppendMaskedPassthroughBatchTake(dst []byte, rows, takeRows int, cols []storeio.RawMaskedColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMaskedPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughTake(dst, start, rows, takeRows)
}

// applyPassthroughSlice wraps the frame starting at start with either
// passthroughFlagLimit (4B takeRows when skip==0) or passthroughFlagSlice
// (8B skipRows+takeRows when skip>0) inside the CRC32C-protected body.
func applyPassthroughSlice(dst []byte, start, rows, skipRows, takeRows int) ([]byte, error) {
	if skipRows < 0 || takeRows <= 0 || uint64(skipRows)+uint64(takeRows) > uint64(rows) {
		return dst[:start], ErrCorrupt
	}
	if skipRows == 0 && takeRows == rows {
		return dst, nil
	}
	if skipRows == 0 {
		return applyPassthroughTake(dst, start, rows, takeRows)
	}
	bodyLen := uint64(len(dst) - start - passthroughHdrLen)
	if bodyLen+8 > math.MaxUint32 {
		return dst[:start], ErrCorrupt
	}
	dst = slices.Grow(dst, 8)[:len(dst)+8]
	bodyStart := start + passthroughHdrLen
	copy(dst[bodyStart+8:], dst[bodyStart:len(dst)-8])
	binary.LittleEndian.PutUint32(dst[bodyStart:bodyStart+4], uint32(skipRows))
	binary.LittleEndian.PutUint32(dst[bodyStart+4:bodyStart+8], uint32(takeRows))
	dst[start+5] |= passthroughFlagSlice
	newBodyLen := uint32(bodyLen + 8)
	binary.LittleEndian.PutUint32(dst[start+12:start+16], newBodyLen)
	body := dst[bodyStart : bodyStart+int(newBodyLen)]
	binary.LittleEndian.PutUint32(dst[start+16:start+20], crc32.Checksum(body, castagnoli))
	return dst, nil
}

// AppendPassthroughBatchSlice appends a single-shape CWPT frame clipped to
// [skipRows, skipRows+takeRows) without re-encoding or copying columns.
func AppendPassthroughBatchSlice(dst []byte, rows, skipRows, takeRows int, cols []storeio.RawColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughSlice(dst, start, rows, skipRows, takeRows)
}

// AppendMaskedPassthroughBatchSlice appends a masked single-shape CWPT frame
// clipped to [skipRows, skipRows+takeRows) without re-encoding columns.
func AppendMaskedPassthroughBatchSlice(dst []byte, rows, skipRows, takeRows int, cols []storeio.RawMaskedColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMaskedPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughSlice(dst, start, rows, skipRows, takeRows)
}

// AppendMultiShapePassthroughBatchSlice appends a multi-shape CWPT frame
// clipped to [skipRows, skipRows+takeRows) without re-encoding columns.
func AppendMultiShapePassthroughBatchSlice(dst []byte, skipRows, takeRows int, batch storeio.RawMultiShapeBatch) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMultiShapePassthroughBatch(dst, batch)
	if err != nil {
		return dst, err
	}
	return applyPassthroughSlice(dst, start, batch.Rows, skipRows, takeRows)
}

// AppendMultiShapePassthroughBatchTake appends a multi-shape CWPT frame capped
// to takeRows without re-encoding columns.
func AppendMultiShapePassthroughBatchTake(dst []byte, takeRows int, batch storeio.RawMultiShapeBatch) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMultiShapePassthroughBatch(dst, batch)
	if err != nil {
		return dst, err
	}
	return applyPassthroughTake(dst, start, batch.Rows, takeRows)
}

// applyPassthroughRowMask wraps the frame starting at start with
// passthroughFlagRowMask and a 4-byte keepRows count plus LSB-first row bitmap
// over [0, rows) inside the CRC32C-protected body.
func applyPassthroughRowMask(dst []byte, start, rows, keepRows int, mask []byte) ([]byte, error) {
	if rows <= 0 || keepRows <= 0 || keepRows > rows {
		return dst[:start], ErrCorrupt
	}
	pop, ok := popcountValidMask(mask, rows)
	if !ok || pop != keepRows {
		return dst[:start], ErrCorrupt
	}
	if keepRows == rows {
		return dst, nil
	}
	prefixLen := 4 + len(mask)
	bodyLen := uint64(len(dst) - start - passthroughHdrLen)
	if bodyLen+uint64(prefixLen) > math.MaxUint32 {
		return dst[:start], ErrCorrupt
	}
	dst = slices.Grow(dst, prefixLen)[:len(dst)+prefixLen]
	bodyStart := start + passthroughHdrLen
	copy(dst[bodyStart+prefixLen:], dst[bodyStart:len(dst)-prefixLen])
	binary.LittleEndian.PutUint32(dst[bodyStart:bodyStart+4], uint32(keepRows))
	copy(dst[bodyStart+4:bodyStart+prefixLen], mask)
	dst[start+5] |= passthroughFlagRowMask
	newBodyLen := uint32(bodyLen + uint64(prefixLen))
	binary.LittleEndian.PutUint32(dst[start+12:start+16], newBodyLen)
	body := dst[bodyStart : bodyStart+int(newBodyLen)]
	binary.LittleEndian.PutUint32(dst[start+16:start+20], crc32.Checksum(body, castagnoli))
	return dst, nil
}

// AppendPassthroughBatchRowMask appends a single-shape CWPT frame filtered by
// an LSB-first row bitmap without re-encoding or copying column payloads.
func AppendPassthroughBatchRowMask(dst []byte, rows, keepRows int, mask []byte, cols []storeio.RawColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughRowMask(dst, start, rows, keepRows, mask)
}

// AppendMaskedPassthroughBatchRowMask appends a masked single-shape CWPT frame
// filtered by an LSB-first row bitmap without re-encoding column payloads.
func AppendMaskedPassthroughBatchRowMask(dst []byte, rows, keepRows int, mask []byte, cols []storeio.RawMaskedColumnStream) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMaskedPassthroughBatch(dst, rows, cols)
	if err != nil {
		return dst, err
	}
	return applyPassthroughRowMask(dst, start, rows, keepRows, mask)
}

// AppendMultiShapePassthroughBatchRowMask appends a multi-shape CWPT frame
// filtered by an LSB-first row bitmap without re-encoding column payloads.
func AppendMultiShapePassthroughBatchRowMask(dst []byte, keepRows int, mask []byte, batch storeio.RawMultiShapeBatch) ([]byte, error) {
	start := len(dst)
	dst, err := AppendMultiShapePassthroughBatch(dst, batch)
	if err != nil {
		return dst, err
	}
	return applyPassthroughRowMask(dst, start, batch.Rows, keepRows, mask)
}
