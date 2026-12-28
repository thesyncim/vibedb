package colwire

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Additional CWPT v1 flags for union-shape (masked) and multi-shape leaves.
// Legacy flags==0 frames are completely unchanged byte-for-byte.
//
// When flags == passthroughFlagMasked:
//
//	col = kind(u8) | subkind(u8) | maskMode(u8) | reserved(u8=0) | raw_len(u32) |
//	      [present_mask((rows+7)/8)] | raw(raw_len)
//
// When flags == passthroughFlagMultiShape:
//
//	meta       = shapeCount(u16) | shapeWidth(u8) | reserved(u8=0) |
//	             shapeCodesLen(u32) | shapeCodes(shapeCodesLen) |
//	             shapeRows[shapeCount](u32 each)
//	streams    = for s in 0..shapeCount-1, for c in 0..cols-1: masked col entry
const (
	passthroughFlagMasked     = 1 << 0
	passthroughFlagMultiShape = 1 << 1
	passthroughMaskedColHdr   = 8
	passthroughMultiMetaHdr   = 8
)

// AppendMaskedPassthroughBatch appends one CRC32C-protected CWPT frame carrying
// union-shape masked raw column streams (AllPresent, Masked, or AllAbsent).
// Zero heap allocations when dst has capacity.
func AppendMaskedPassthroughBatch(dst []byte, rows int, cols []storeio.RawMaskedColumnStream) ([]byte, error) {
	if rows < 0 || uint64(rows) > math.MaxUint32 || len(cols) > math.MaxUint16 {
		return dst, ErrCorrupt
	}
	maskBytes := (rows + 7) / 8
	bodyLen := uint64(0)
	for i := range cols {
		step, err := maskedColEncodedLen(&cols[i], rows, maskBytes)
		if err != nil || bodyLen > math.MaxUint32-step {
			return dst, ErrCorrupt
		}
		bodyLen += step
	}
	start := len(dst)
	total := passthroughHdrLen + int(bodyLen)
	dst = slices.Grow(dst, total)[:start+total]
	hdr := dst[start : start+passthroughHdrLen]
	hdr[0] = passthroughMagic0
	hdr[1] = passthroughMagic1
	hdr[2] = passthroughMagic2
	hdr[3] = passthroughMagic3
	hdr[4] = passthroughVersion
	hdr[5] = passthroughFlagMasked
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))

	pos := start + passthroughHdrLen
	for i := range cols {
		pos = encodeMaskedCol(dst, pos, &cols[i])
	}
	body := dst[start+passthroughHdrLen : start+total]
	binary.LittleEndian.PutUint32(hdr[16:20], crc32.Checksum(body, castagnoli))
	return dst, nil
}

// AppendMultiShapePassthroughBatch appends one CRC32C-protected CWPT frame
// carrying per-shape raw column streams for a multi-shape, overflow-free leaf.
// Zero heap allocations when dst has capacity.
func AppendMultiShapePassthroughBatch(dst []byte, batch storeio.RawMultiShapeBatch) ([]byte, error) {
	if batch.Rows <= 0 || uint64(batch.Rows) > math.MaxUint32 ||
		batch.Cols <= 0 || batch.Cols > math.MaxUint16 ||
		batch.ShapeCount < 2 || batch.ShapeCount > math.MaxUint16 ||
		len(batch.ShapeRows) != batch.ShapeCount ||
		len(batch.Streams) != batch.ShapeCount*batch.Cols {
		return dst, ErrCorrupt
	}
	wantWidth := bits.Len(uint(batch.ShapeCount - 1))
	if int(batch.ShapeWidth) != wantWidth || wantWidth > 16 {
		return dst, ErrCorrupt
	}
	wantCodeBytes := (batch.Rows*wantWidth + 7) / 8
	if len(batch.ShapeCodes) != wantCodeBytes {
		return dst, ErrCorrupt
	}
	bodyLen := uint64(passthroughMultiMetaHdr) + uint64(len(batch.ShapeCodes)) + uint64(batch.ShapeCount)*4
	rowSum := uint64(0)
	for s := range batch.ShapeCount {
		sr := batch.ShapeRows[s]
		if sr <= 0 || sr > batch.Rows {
			return dst, ErrCorrupt
		}
		rowSum += uint64(sr)
		maskBytes := (sr + 7) / 8
		base := s * batch.Cols
		for c := range batch.Cols {
			step, err := maskedColEncodedLen(&batch.Streams[base+c], sr, maskBytes)
			if err != nil || bodyLen > math.MaxUint32-step {
				return dst, ErrCorrupt
			}
			bodyLen += step
		}
	}
	if rowSum != uint64(batch.Rows) || bodyLen > math.MaxUint32 {
		return dst, ErrCorrupt
	}

	start := len(dst)
	total := passthroughHdrLen + int(bodyLen)
	dst = slices.Grow(dst, total)[:start+total]
	hdr := dst[start : start+passthroughHdrLen]
	hdr[0] = passthroughMagic0
	hdr[1] = passthroughMagic1
	hdr[2] = passthroughMagic2
	hdr[3] = passthroughMagic3
	hdr[4] = passthroughVersion
	hdr[5] = passthroughFlagMultiShape
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(batch.Cols))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(batch.Rows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))

	pos := start + passthroughHdrLen
	binary.LittleEndian.PutUint16(dst[pos:pos+2], uint16(batch.ShapeCount))
	dst[pos+2] = batch.ShapeWidth
	dst[pos+3] = 0
	binary.LittleEndian.PutUint32(dst[pos+4:pos+8], uint32(len(batch.ShapeCodes)))
	pos += passthroughMultiMetaHdr
	pos += copy(dst[pos:], batch.ShapeCodes)
	for s := range batch.ShapeCount {
		binary.LittleEndian.PutUint32(dst[pos:pos+4], uint32(batch.ShapeRows[s]))
		pos += 4
	}
	for i := range batch.Streams {
		pos = encodeMaskedCol(dst, pos, &batch.Streams[i])
	}
	body := dst[start+passthroughHdrLen : start+total]
	binary.LittleEndian.PutUint32(hdr[16:20], crc32.Checksum(body, castagnoli))
	return dst, nil
}

func maskedColEncodedLen(c *storeio.RawMaskedColumnStream, shapeRows, maskBytes int) (uint64, error) {
	switch c.MaskMode {
	case storeio.RawColAbsent:
		if len(c.Stream.Raw) != 0 || len(c.Present) != 0 {
			return 0, ErrCorrupt
		}
		return passthroughMaskedColHdr, nil
	case storeio.RawColAllPresent:
		if c.Stream.Kind < storeio.RawStreamFOR || c.Stream.Kind > storeio.RawStreamCrossFD ||
			c.Stream.Rows != shapeRows || len(c.Stream.Raw) == 0 || len(c.Present) != 0 ||
			uint64(len(c.Stream.Raw)) > math.MaxUint32 {
			return 0, ErrCorrupt
		}
		return uint64(passthroughMaskedColHdr) + uint64(len(c.Stream.Raw)), nil
	case storeio.RawColMasked:
		if c.Stream.Kind < storeio.RawStreamFOR || c.Stream.Kind > storeio.RawStreamCrossFD ||
			c.Stream.Rows <= 0 || c.Stream.Rows > shapeRows || len(c.Stream.Raw) == 0 ||
			len(c.Present) != maskBytes || uint64(len(c.Stream.Raw)) > math.MaxUint32 {
			return 0, ErrCorrupt
		}
		return uint64(passthroughMaskedColHdr) + uint64(maskBytes) + uint64(len(c.Stream.Raw)), nil
	default:
		return 0, ErrCorrupt
	}
}

func encodeMaskedCol(dst []byte, pos int, c *storeio.RawMaskedColumnStream) int {
	dst[pos] = byte(c.Stream.Kind)
	dst[pos+1] = c.Stream.SubKind
	dst[pos+2] = byte(c.MaskMode)
	dst[pos+3] = 0
	binary.LittleEndian.PutUint32(dst[pos+4:pos+8], uint32(len(c.Stream.Raw)))
	pos += passthroughMaskedColHdr
	if c.MaskMode == storeio.RawColMasked {
		pos += copy(dst[pos:], c.Present)
	}
	if len(c.Stream.Raw) != 0 {
		pos += copy(dst[pos:], c.Stream.Raw)
	}
	return pos
}

func popcountValidMask(mask []byte, rows int) (int, bool) {
	if rows <= 0 || len(mask) != (rows+7)/8 {
		return 0, false
	}
	if tail := uint(rows & 7); tail != 0 {
		if mask[len(mask)-1]>>tail != 0 {
			return 0, false
		}
	}
	pop := countSetBits(mask)
	if pop <= 0 || pop > rows {
		return 0, false
	}
	return pop, true
}

func readPackedBitsU16(src []byte, bit, width int) uint16 {
	bi := bit >> 3
	shift := uint(bit & 7)
	switch width {
	case 1:
		return uint16((src[bi] >> shift) & 1)
	case 2:
		return uint16((src[bi] >> shift) & 3)
	case 4:
		return uint16((src[bi] >> shift) & 0x0f)
	case 8:
		return uint16(src[bi])
	}
	if bi+4 <= len(src) {
		return uint16((binary.LittleEndian.Uint32(src[bi:]) >> shift) & ((uint32(1) << uint(width)) - 1))
	}
	var v uint32
	written := 0
	for width > 0 {
		bi = bit >> 3
		s := bit & 7
		take := min(width, 8-s)
		mask := byte((1 << take) - 1)
		v |= uint32((src[bi]>>s)&mask) << written
		written += take
		bit += take
		width -= take
	}
	return uint16(v)
}

// mapDenseOrdinalsInPlace maps strictly ascending dense ordinals in dst to
// ascending leaf row indices using LSB-first presence bitmap mask, in place
// with zero allocations.
func mapDenseOrdinalsInPlace(dst []uint32, mask []byte) {
	if len(dst) == 0 {
		return
	}
	out := 0
	denseBase := 0
	rowBase := 0
	for off := 0; off < len(mask) && out < len(dst); off += 8 {
		var w uint64
		if off+8 <= len(mask) {
			w = binary.LittleEndian.Uint64(mask[off:])
		} else {
			for j := off; j < len(mask); j++ {
				w |= uint64(mask[j]) << uint((j-off)*8)
			}
		}
		pop := bits.OnesCount64(w)
		if int(dst[out]) >= denseBase+pop {
			denseBase += pop
			rowBase += 64
			continue
		}
		d := denseBase
		for w != 0 && out < len(dst) {
			tz := bits.TrailingZeros64(w)
			if d == int(dst[out]) {
				dst[out] = uint32(rowBase + tz)
				out++
			}
			d++
			w &= w - 1
		}
		denseBase += pop
		rowBase += 64
	}
}

// mapShapeOrdinalsToRowsInto appends leaf row indices corresponding to sorted
// per-shape ordinals in shapeOrds (for shape target) into dst, returning the
// updated dst. Zero heap allocations.
func mapShapeOrdinalsToRowsInto(dst, shapeOrds []uint32, shapeCodes []byte, width int, rows int, target int) []uint32 {
	if len(shapeOrds) == 0 {
		return dst
	}
	want := uint16(target)
	ord := 0
	out := 0
	switch width {
	case 1:
		wb := byte(target)
		for r := range rows {
			if (shapeCodes[r>>3]>>uint(r&7))&1 != wb {
				continue
			}
			if ord == int(shapeOrds[out]) {
				dst = append(dst, uint32(r))
				out++
				if out == len(shapeOrds) {
					return dst
				}
			}
			ord++
		}
		return dst
	case 2:
		wb := byte(target)
		for r := range rows {
			if (shapeCodes[r>>2]>>uint((r&3)*2))&3 != wb {
				continue
			}
			if ord == int(shapeOrds[out]) {
				dst = append(dst, uint32(r))
				out++
				if out == len(shapeOrds) {
					return dst
				}
			}
			ord++
		}
		return dst
	case 4:
		wb := byte(target)
		for r := range rows {
			if (shapeCodes[r>>1]>>uint((r&1)*4))&0x0f != wb {
				continue
			}
			if ord == int(shapeOrds[out]) {
				dst = append(dst, uint32(r))
				out++
				if out == len(shapeOrds) {
					return dst
				}
			}
			ord++
		}
		return dst
	case 8:
		wb := byte(target)
		for r, b := range shapeCodes[:rows] {
			if b != wb {
				continue
			}
			if ord == int(shapeOrds[out]) {
				dst = append(dst, uint32(r))
				out++
				if out == len(shapeOrds) {
					return dst
				}
			}
			ord++
		}
		return dst
	}
	for r := range rows {
		if readPackedBitsU16(shapeCodes, r*width, width) != want {
			continue
		}
		if ord == int(shapeOrds[out]) {
			dst = append(dst, uint32(r))
			out++
			if out == len(shapeOrds) {
				return dst
			}
		}
		ord++
	}
	return dst
}

// DecodeStructuralColumnInto copies column col's already-validated
// StructuralColumn into dst with zero heap allocations.
func (d *PassthroughDecoder) DecodeStructuralColumnInto(col int, dst *storeio.StructuralColumn) error {
	if d.multiShape || col < 0 || col >= len(d.cols) {
		return ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return ErrCorrupt
	}
	if err := d.cols[col].DecodeStructuralColumnInto(dst); err != nil {
		return ErrCorrupt
	}
	return nil
}

// CountIntRange counts rows with column col in [lo, hi] directly on compressed
// wire bytes (supporting unmasked, masked union, and multi-shape frames).
func (d *PassthroughDecoder) CountIntRange(col int, lo, hi int64) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountIntRange(lo, hi)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountIntRange(lo, hi)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterIntRangeInto appends ascending leaf row indices with column col in
// [lo, hi] directly into dst[:0] (zero allocs warm).
func (d *PassthroughDecoder) FilterIntRangeInto(col int, dst []uint32, lo, hi int64) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterIntRangeInto(out, lo, hi)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterIntRangeInto(dst, lo, hi)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

// CountTimestampRange counts rows with StructuralTimestamp column col in the
// given nanosecond interval directly on compressed wire bytes.
func (d *PassthroughDecoder) CountTimestampRange(col int, loNanos, hiNanos int64, loIncl, hiIncl bool) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountTimestampRange(loNanos, hiNanos, loIncl, hiIncl)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountTimestampRange(loNanos, hiNanos, loIncl, hiIncl)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterTimestampRangeInto appends ascending leaf row indices whose timestamp
// column col falls in the given nanosecond interval directly into dst[:0].
func (d *PassthroughDecoder) FilterTimestampRangeInto(col int, dst []uint32, loNanos, hiNanos int64, loIncl, hiIncl bool) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterTimestampRangeInto(out, loNanos, hiNanos, loIncl, hiIncl)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterTimestampRangeInto(dst, loNanos, hiNanos, loIncl, hiIncl)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

// CountDictEq counts rows whose dictionary column col exactly equals needle.
func (d *PassthroughDecoder) CountDictEq(col int, needle []byte) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountDictEq(needle)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountDictEq(needle)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterDictEqInto appends ascending leaf row indices whose dictionary column
// col exactly equals needle directly into dst[:0].
func (d *PassthroughDecoder) FilterDictEqInto(col int, dst []uint32, needle []byte) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterDictEqInto(out, needle)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterDictEqInto(dst, needle)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

// FilterDictInInto appends ascending leaf row indices whose dictionary column
// col matches any element in needles, using caller-owned scratch bitset.
func (d *PassthroughDecoder) FilterDictInInto(col int, dst []uint32, needles [][]byte, scratch []uint64) ([]uint32, []uint64, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], scratch, ErrCorrupt
	}
	if d.multiShape {
		dst, err := d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			var e error
			out, scratch, e = v.FilterDictInInto(out, needles, scratch)
			return out, e
		})
		return dst, scratch, err
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], scratch, nil
	}
	dst, scratch, err := d.cols[col].FilterDictInInto(dst, needles, scratch)
	if err != nil {
		return dst[:0], scratch, ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, scratch, nil
}

// CountIPEq counts rows whose binary IP column col equals addr[:size].
func (d *PassthroughDecoder) CountIPEq(col int, addr [16]byte, size uint8) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountIPEq(addr, size)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountIPEq(addr, size)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterIPEqInto appends ascending leaf row indices whose binary IP column col
// equals addr[:size] directly into dst[:0].
func (d *PassthroughDecoder) FilterIPEqInto(col int, dst []uint32, addr [16]byte, size uint8) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterIPEqInto(out, addr, size)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterIPEqInto(dst, addr, size)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

// CountUUIDEq counts rows whose binary UUID column col equals uuid.
func (d *PassthroughDecoder) CountUUIDEq(col int, uuid [16]byte) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountUUIDEq(uuid)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountUUIDEq(uuid)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterUUIDEqInto appends ascending leaf row indices whose binary UUID column
// col equals uuid directly into dst[:0].
func (d *PassthroughDecoder) FilterUUIDEqInto(col int, dst []uint32, uuid [16]byte) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterUUIDEqInto(out, uuid)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterUUIDEqInto(dst, uuid)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

// CountALPDecimalRange counts rows whose StructuralALP exact JSON decimal
// column col lies in [lo, hi] directly on compressed wire bytes.
func (d *PassthroughDecoder) CountALPDecimalRange(col int, lo, hi storeio.ALPDecimal, loIncl, hiIncl bool) (int, error) {
	if col < 0 || col >= d.numCols {
		return 0, ErrCorrupt
	}
	if d.multiShape {
		total := 0
		for s := range d.shapeCount {
			idx := s*d.numCols + col
			if d.colMaskModes[idx] == storeio.RawColAbsent {
				continue
			}
			n, err := d.cols[idx].CountALPDecimalRange(lo, hi, loIncl, hiIncl)
			if err != nil {
				return 0, ErrCorrupt
			}
			total += n
		}
		return total, nil
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return 0, nil
	}
	n, err := d.cols[col].CountALPDecimalRange(lo, hi, loIncl, hiIncl)
	if err != nil {
		return 0, ErrCorrupt
	}
	return n, nil
}

// FilterALPDecimalRangeInto appends ascending leaf row indices whose
// StructuralALP exact JSON decimal column col lies in [lo, hi] directly into
// dst[:0] with zero ASCII formatting and zero heap allocations warm.
func (d *PassthroughDecoder) FilterALPDecimalRangeInto(col int, dst []uint32, lo, hi storeio.ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	if col < 0 || col >= d.numCols {
		return dst[:0], ErrCorrupt
	}
	if d.multiShape {
		return d.filterMultiShapeInto(col, dst, func(v *storeio.RawStreamView, out []uint32) ([]uint32, error) {
			return v.FilterALPDecimalRangeInto(out, lo, hi, loIncl, hiIncl)
		})
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColAbsent {
		return dst[:0], nil
	}
	dst, err := d.cols[col].FilterALPDecimalRangeInto(dst, lo, hi, loIncl, hiIncl)
	if err != nil {
		return dst[:0], ErrCorrupt
	}
	if len(d.colMaskModes) != 0 && d.colMaskModes[col] == storeio.RawColMasked {
		mapDenseOrdinalsInPlace(dst, d.colMasks[col])
	}
	return dst, nil
}

func (d *PassthroughDecoder) filterMultiShapeInto(
	col int,
	dst []uint32,
	fn func(v *storeio.RawStreamView, out []uint32) ([]uint32, error),
) ([]uint32, error) {
	dst = dst[:0]
	shapesMatched := 0
	for s := range d.shapeCount {
		idx := s*d.numCols + col
		mode := d.colMaskModes[idx]
		if mode == storeio.RawColAbsent {
			continue
		}
		var err error
		d.filterScratch, err = fn(&d.cols[idx], d.filterScratch[:0])
		if err != nil {
			return dst[:0], ErrCorrupt
		}
		if len(d.filterScratch) == 0 {
			continue
		}
		if mode == storeio.RawColMasked {
			mapDenseOrdinalsInPlace(d.filterScratch, d.colMasks[idx])
		}
		dst = mapShapeOrdinalsToRowsInto(dst, d.filterScratch, d.shapeCodes, int(d.shapeWidth), d.rows, s)
		shapesMatched++
	}
	if shapesMatched > 1 {
		slices.Sort(dst)
	}
	return dst, nil
}
