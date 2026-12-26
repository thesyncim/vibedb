package storeio

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

// CompactStripeBatchKind classifies a resolved scalar column bound for
// branchless batch projection on a uniform, zero-overflow compact stripe.
type CompactStripeBatchKind uint8

const (
	CompactStripeBatchAbsent CompactStripeBatchKind = iota
	CompactStripeBatchFOR
	CompactStripeBatchDate
	CompactStripeBatchDict
	CompactStripeBatchRankAffine
	CompactStripeBatchCrossDelta
	CompactStripeBatchCrossFD
)

// CompactStripeColumnKernel binds one resolved scalar hole of a single-shape,
// zero-overflow, non-union CompactPrimaryStripeView so callers can decode
// ranges or selection masks into typed buffers with zero per-row codec
// dispatch, zero stream-walk overhead, and zero heap allocations.
type CompactStripeColumnKernel struct {
	kind      CompactStripeBatchKind
	width     uint8
	isDate    bool
	exactDict bool
	mask      uint64
	base      int64
	step      int64
	rows      int
	dictCount uint32
	data      []byte
	stream    compactStreamView
	refs      *CompactColumnRefs
}

// Kind returns the column's batch-decodable encoding class.
func (k *CompactStripeColumnKernel) Kind() CompactStripeBatchKind {
	if k == nil {
		return CompactStripeBatchAbsent
	}
	return k.kind
}

// Rows returns the number of rows in the bound stripe column.
func (k *CompactStripeColumnKernel) Rows() int {
	if k == nil {
		return 0
	}
	return k.rows
}

// OpenCompactColumnKernel resolves one scalar path on a uniform,
// zero-overflow, non-union CompactPrimaryStripeView and binds it for
// branchless batch decoding. Returns ok=false if the stripe has multiple
// shapes, overflow rows, union encoding, an unsupported column codec, or a
// corrupt stream.
func (v *CompactPrimaryStripeView) OpenCompactColumnKernel(
	resolver *UnifiedHoleResolver,
	refs *CompactColumnRefs,
) (kernel CompactStripeColumnKernel, ok bool) {
	if v == nil || resolver == nil || v.hasUnion || v.shapeCount != 1 || len(v.overflow) != 0 {
		return kernel, false
	}
	entry, ok := v.shapeEntry(0)
	if !ok {
		return kernel, false
	}
	hole := resolver.resolveCompactTemplate(entry.template)
	if hole == UnifiedHoleAbsent {
		return CompactStripeColumnKernel{kind: CompactStripeBatchAbsent, rows: v.rows}, true
	}
	if hole < 0 || hole >= entry.template.holes {
		return kernel, false
	}
	stream, admitted := entry.streamAtHole(hole)
	if !admitted {
		return kernel, false
	}
	return bindCompactColumnKernel(entry, stream, v.rows, refs)
}

func bindCompactColumnKernel(
	entry compactPrimaryShapeView,
	stream compactStreamView,
	rows int,
	refs *CompactColumnRefs,
) (kernel CompactStripeColumnKernel, ok bool) {
	kernel.rows = rows
	kernel.stream = stream
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 || stream.width > 56 {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchFOR
		kernel.width = stream.width
		kernel.mask = compactBitMask(stream.width)
		kernel.base = int64(binary.LittleEndian.Uint64(stream.data))
		kernel.data = stream.data[8:]
		return kernel, true
	case compactStreamDate:
		if len(stream.data) < 4 || stream.width > 56 {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchDate
		kernel.width = stream.width
		kernel.isDate = true
		kernel.mask = compactBitMask(stream.width)
		kernel.base = int64(int32(binary.LittleEndian.Uint32(stream.data)))
		kernel.data = stream.data[4:]
		return kernel, true
	case compactStreamDictionary:
		if stream.dictCount <= 0 || stream.width > 32 {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchDict
		kernel.width = stream.width
		kernel.mask = compactBitMask(stream.width)
		kernel.dictCount = uint32(stream.dictCount)
		kernel.exactDict = stream.width != 0 && uint64(stream.dictCount) == kernel.mask+1
		kernel.data = stream.data
		return kernel, true
	case compactStreamRankAffine, compactStreamPrefixInt:
		if len(stream.data) != 18 || (stream.data[0] != 2 && stream.data[0] != 3) ||
			stream.dictCount != 2 || len(stream.dictDir) != 4 ||
			binary.LittleEndian.Uint32(stream.dictDir) != 0 {
			return kernel, false
		}
		base := int64(binary.LittleEndian.Uint64(stream.data[2:]))
		step := int64(binary.LittleEndian.Uint64(stream.data[10:]))
		if stream.data[0] == 3 && (base < 0 || base+step*int64(max(rows-1, 0)) < 0) {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchRankAffine
		kernel.base = base
		kernel.step = step
		return kernel, true
	case compactStreamCrossDelta:
		if refs == nil || len(stream.data) < vccCrossDeltaHdrBytes {
			return kernel, false
		}
		if !loadVCC1RefStreams(entry, rows, &refs.streams, &refs.count) {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchCrossDelta
		kernel.isDate = stream.data[3]&vccStreamFlagDate != 0
		kernel.refs = refs
		return kernel, true
	case compactStreamCrossFD:
		if refs == nil || len(stream.data) < vccCrossFDHdrBytes || stream.dictCount <= 0 {
			return kernel, false
		}
		if !loadVCC1RefStreams(entry, rows, &refs.streams, &refs.count) {
			return kernel, false
		}
		kernel.kind = CompactStripeBatchCrossFD
		kernel.dictCount = uint32(stream.dictCount)
		kernel.refs = refs
		return kernel, true
	default:
		return kernel, false
	}
}

func compactBitMask(width uint8) uint64 {
	if width == 0 {
		return 0
	}
	if width >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << uint(width)) - 1
}

// compactSafeUnpackRows returns the maximum row index (exclusive) for which
// a fixed load of loadBytes at (row*width)>>3 stays strictly inside dataLen.
func compactSafeUnpackRows(dataLen, width, loadBytes, end int) int {
	if width == 0 {
		return end
	}
	if dataLen < loadBytes {
		return 0
	}
	maxSafe := ((dataLen-loadBytes)*8)/width + 1
	if maxSafe < end {
		return maxSafe
	}
	return end
}

// DecodeInt64Range decodes rows [start, end) into dst[:end-start] without
// per-row codec dispatch or allocations. Supported kinds are FOR, RankAffine,
// and non-date CrossDelta.
func (k *CompactStripeColumnKernel) DecodeInt64Range(dst []int64, start, end int) (int, bool) {
	if k == nil || start < 0 || end < start || end > k.rows || len(dst) < end-start {
		return 0, false
	}
	n := end - start
	if n == 0 {
		return 0, true
	}
	out := dst[:n]
	switch k.kind {
	case CompactStripeBatchFOR:
		return n, decodePackedInt64Range(out, k.data, start, int(k.width), k.mask, k.base)
	case CompactStripeBatchRankAffine:
		base := k.base + k.step*int64(start)
		step := k.step
		i := 0
		for ; i+4 <= n; i += 4 {
			out[i] = base
			out[i+1] = base + step
			out[i+2] = base + step*2
			out[i+3] = base + step*3
			base += step * 4
		}
		for ; i < n; i++ {
			out[i] = base
			base += step
		}
		return n, true
	case CompactStripeBatchCrossDelta:
		if k.isDate || k.refs == nil {
			return 0, false
		}
		for i := range n {
			v, isDate, ok := decodeCrossDeltaValueAt(&k.stream, &k.refs.streams, k.refs.count, start+i)
			if !ok || isDate {
				return 0, false
			}
			out[i] = v
		}
		return n, true
	default:
		return 0, false
	}
}

// DecodeDateOrdinalRange decodes date ordinals for rows [start, end) into
// dst[:end-start] without per-row codec dispatch or allocations.
func (k *CompactStripeColumnKernel) DecodeDateOrdinalRange(dst []int32, start, end int) (int, bool) {
	if k == nil || start < 0 || end < start || end > k.rows || len(dst) < end-start {
		return 0, false
	}
	n := end - start
	if n == 0 {
		return 0, true
	}
	out := dst[:n]
	switch k.kind {
	case CompactStripeBatchDate:
		return n, decodePackedDateOrdinalRange(out, k.data, start, int(k.width), k.mask, int32(k.base))
	case CompactStripeBatchCrossDelta:
		if !k.isDate || k.refs == nil {
			return 0, false
		}
		for i := range n {
			v, isDate, ok := decodeCrossDeltaValueAt(&k.stream, &k.refs.streams, k.refs.count, start+i)
			if !ok || !isDate {
				return 0, false
			}
			out[i] = int32(v)
		}
		return n, true
	default:
		return 0, false
	}
}

// DecodeDateJSONRange appends canonical "\"YYYY-MM-DD\"" (12 bytes per row)
// for rows [start, end) onto dst with a single upfront capacity grow and
// branchless 1900..2099 formatting via writeCompactDate12Fast.
func (k *CompactStripeColumnKernel) DecodeDateJSONRange(dst []byte, start, end int) ([]byte, bool) {
	if k == nil || start < 0 || end < start || end > k.rows ||
		(k.kind != CompactStripeBatchDate && !(k.kind == CompactStripeBatchCrossDelta && k.isDate)) {
		return dst, false
	}
	n := end - start
	if n == 0 {
		return dst, true
	}
	baseLen := len(dst)
	need := n * 12
	dst = slices.Grow(dst, need)[:baseLen+need]
	buf := dst[baseLen:]
	dateLimit := int32(compactDaysBeforeYear(10_000))
	if k.kind == CompactStripeBatchDate {
		data := k.data
		width := int(k.width)
		mask := k.mask
		base := int32(k.base)
		if width == 0 {
			if base < 0 || base >= dateLimit {
				return dst[:baseLen], false
			}
			var rendered [12]byte
			writeCompactDate12Fast(rendered[:], base)
			for i := range n {
				copy(buf[i*12:i*12+12], rendered[:])
			}
			return dst, true
		}
		safe := compactSafeUnpackRows(len(data), width, 8, end)
		row := start
		pos := 0
		for ; row < safe; row++ {
			bp := row * width
			off := (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask
			day := base + int32(off)
			if day < 0 || day >= dateLimit {
				return dst[:baseLen], false
			}
			writeCompactDate12Fast(buf[pos:], day)
			pos += 12
		}
		for ; row < end; row++ {
			off, ok := scanReadBitsAt(data, row*width, width)
			if !ok {
				return dst[:baseLen], false
			}
			day := base + int32(off)
			if day < 0 || day >= dateLimit {
				return dst[:baseLen], false
			}
			writeCompactDate12Fast(buf[pos:], day)
			pos += 12
		}
		return dst, true
	}
	if k.refs == nil {
		return dst[:baseLen], false
	}
	pos := 0
	for i := range n {
		v, isDate, ok := decodeCrossDeltaValueAt(&k.stream, &k.refs.streams, k.refs.count, start+i)
		day := int32(v)
		if !ok || !isDate || day < 0 || day >= dateLimit {
			return dst[:baseLen], false
		}
		writeCompactDate12Fast(buf[pos:], day)
		pos += 12
	}
	return dst, true
}

// DecodeDictIDsRange decodes dictionary IDs for rows [start, end) into
// dst[:end-start] using branchless 4x-unrolled bit unpacking and deferred
// branchless bounds validation.
func (k *CompactStripeColumnKernel) DecodeDictIDsRange(dst []uint32, start, end int) (int, bool) {
	if k == nil || start < 0 || end < start || end > k.rows || len(dst) < end-start {
		return 0, false
	}
	n := end - start
	if n == 0 {
		return 0, true
	}
	out := dst[:n]
	switch k.kind {
	case CompactStripeBatchDict:
		return n, decodePackedDictIDsRange(out, k.data, start, int(k.width), k.mask, k.dictCount, k.exactDict)
	case CompactStripeBatchCrossFD:
		if k.refs == nil {
			return 0, false
		}
		var bad uint32
		limit := k.dictCount
		for i := range n {
			id, ok := decodeCrossFDValueIDAt(&k.stream, &k.refs.streams, k.refs.count, start+i)
			if !ok || id < 0 || uint64(id) >= uint64(limit) {
				return 0, false
			}
			out[i] = uint32(id)
		}
		_ = bad
		return n, true
	default:
		return 0, false
	}
}

// DecodeInt64Mask projects only rows set in the 256-bit mask into dst in
// ascending rank order using TrailingZeros64 bit-scanning.
func (k *CompactStripeColumnKernel) DecodeInt64Mask(dst []int64, mask [4]uint64) (int, bool) {
	if k == nil {
		return 0, false
	}
	total := bits.OnesCount64(mask[0]) + bits.OnesCount64(mask[1]) + bits.OnesCount64(mask[2]) + bits.OnesCount64(mask[3])
	if len(dst) < total {
		return 0, false
	}
	if total == 0 {
		return 0, true
	}
	written := 0
	switch k.kind {
	case CompactStripeBatchFOR:
		data := k.data
		width := int(k.width)
		bitMask := k.mask
		base := k.base
		for wi, word := range mask {
			rowBase := wi << 6
			for word != 0 {
				row := rowBase + bits.TrailingZeros64(word)
				word &= word - 1
				if row >= k.rows {
					return 0, false
				}
				var off uint64
				if width != 0 {
					bp := row * width
					if (bp>>3)+8 <= len(data) {
						off = (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & bitMask
					} else {
						var ok bool
						off, ok = scanReadBitsAt(data, bp, width)
						if !ok {
							return 0, false
						}
					}
				}
				dst[written] = base + int64(off)
				written++
			}
		}
		return written, true
	case CompactStripeBatchRankAffine:
		base := k.base
		step := k.step
		for wi, word := range mask {
			rowBase := wi << 6
			for word != 0 {
				row := rowBase + bits.TrailingZeros64(word)
				word &= word - 1
				if row >= k.rows {
					return 0, false
				}
				dst[written] = base + step*int64(row)
				written++
			}
		}
		return written, true
	default:
		return 0, false
	}
}

// DecodeDateOrdinalMask projects date ordinals for rows set in mask.
func (k *CompactStripeColumnKernel) DecodeDateOrdinalMask(dst []int32, mask [4]uint64) (int, bool) {
	if k == nil || k.kind != CompactStripeBatchDate {
		return 0, false
	}
	total := bits.OnesCount64(mask[0]) + bits.OnesCount64(mask[1]) + bits.OnesCount64(mask[2]) + bits.OnesCount64(mask[3])
	if len(dst) < total {
		return 0, false
	}
	if total == 0 {
		return 0, true
	}
	data := k.data
	width := int(k.width)
	bitMask := k.mask
	base := int32(k.base)
	written := 0
	for wi, word := range mask {
		rowBase := wi << 6
		for word != 0 {
			row := rowBase + bits.TrailingZeros64(word)
			word &= word - 1
			if row >= k.rows {
				return 0, false
			}
			var off uint64
			if width != 0 {
				bp := row * width
				if (bp>>3)+8 <= len(data) {
					off = (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & bitMask
				} else {
					var ok bool
					off, ok = scanReadBitsAt(data, bp, width)
					if !ok {
						return 0, false
					}
				}
			}
			dst[written] = base + int32(off)
			written++
		}
	}
	return written, true
}

// DecodeDictIDsMask projects dictionary IDs for rows set in mask with
// deferred branchless dictionary bounds validation.
func (k *CompactStripeColumnKernel) DecodeDictIDsMask(dst []uint32, mask [4]uint64) (int, bool) {
	if k == nil || k.kind != CompactStripeBatchDict {
		return 0, false
	}
	total := bits.OnesCount64(mask[0]) + bits.OnesCount64(mask[1]) + bits.OnesCount64(mask[2]) + bits.OnesCount64(mask[3])
	if len(dst) < total {
		return 0, false
	}
	if total == 0 {
		return 0, true
	}
	data := k.data
	width := int(k.width)
	bitMask := k.mask
	limit := k.dictCount
	var bad uint32
	written := 0
	for wi, word := range mask {
		rowBase := wi << 6
		for word != 0 {
			row := rowBase + bits.TrailingZeros64(word)
			word &= word - 1
			if row >= k.rows {
				return 0, false
			}
			var id uint32
			if width != 0 {
				bp := row * width
				if (bp>>3)+8 <= len(data) {
					id = uint32((binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & bitMask)
				} else {
					rawID, ok := scanReadBitsAt(data, bp, width)
					if !ok {
						return 0, false
					}
					id = uint32(rawID)
				}
			}
			dst[written] = id
			if id >= limit {
				bad = 1
			}
			written++
		}
	}
	return written, k.exactDict || bad == 0
}

func decodePackedInt64Range(out []int64, data []byte, start, width int, mask uint64, base int64) bool {
	n := len(out)
	if width == 0 {
		i := 0
		for ; i+4 <= n; i += 4 {
			out[i] = base
			out[i+1] = base
			out[i+2] = base
			out[i+3] = base
		}
		for ; i < n; i++ {
			out[i] = base
		}
		return true
	}
	end := start + n
	i := 0
	if width <= 8 {
		safe := compactSafeUnpackRows(len(data), width, 2, end)
		m := uint16(mask)
		bp := start * width
		for ; start+i+4 <= safe; i += 4 {
			v0 := (binary.LittleEndian.Uint16(data[bp>>3:]) >> uint(bp&7)) & m
			bp1 := bp + width
			v1 := (binary.LittleEndian.Uint16(data[bp1>>3:]) >> uint(bp1&7)) & m
			bp2 := bp1 + width
			v2 := (binary.LittleEndian.Uint16(data[bp2>>3:]) >> uint(bp2&7)) & m
			bp3 := bp2 + width
			v3 := (binary.LittleEndian.Uint16(data[bp3>>3:]) >> uint(bp3&7)) & m
			bp = bp3 + width
			out[i] = base + int64(v0)
			out[i+1] = base + int64(v1)
			out[i+2] = base + int64(v2)
			out[i+3] = base + int64(v3)
		}
		for ; start+i < safe; i++ {
			v := (binary.LittleEndian.Uint16(data[bp>>3:]) >> uint(bp&7)) & m
			bp += width
			out[i] = base + int64(v)
		}
	} else if width <= 16 {
		safe := compactSafeUnpackRows(len(data), width, 4, end)
		m := uint32(mask)
		bp := start * width
		for ; start+i+4 <= safe; i += 4 {
			v0 := (binary.LittleEndian.Uint32(data[bp>>3:]) >> uint(bp&7)) & m
			bp1 := bp + width
			v1 := (binary.LittleEndian.Uint32(data[bp1>>3:]) >> uint(bp1&7)) & m
			bp2 := bp1 + width
			v2 := (binary.LittleEndian.Uint32(data[bp2>>3:]) >> uint(bp2&7)) & m
			bp3 := bp2 + width
			v3 := (binary.LittleEndian.Uint32(data[bp3>>3:]) >> uint(bp3&7)) & m
			bp = bp3 + width
			out[i] = base + int64(v0)
			out[i+1] = base + int64(v1)
			out[i+2] = base + int64(v2)
			out[i+3] = base + int64(v3)
		}
		for ; start+i < safe; i++ {
			v := (binary.LittleEndian.Uint32(data[bp>>3:]) >> uint(bp&7)) & m
			bp += width
			out[i] = base + int64(v)
		}
	} else {
		safe := compactSafeUnpackRows(len(data), width, 8, end)
		bp := start * width
		for ; start+i+4 <= safe; i += 4 {
			v0 := (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask
			bp1 := bp + width
			v1 := (binary.LittleEndian.Uint64(data[bp1>>3:]) >> uint(bp1&7)) & mask
			bp2 := bp1 + width
			v2 := (binary.LittleEndian.Uint64(data[bp2>>3:]) >> uint(bp2&7)) & mask
			bp3 := bp2 + width
			v3 := (binary.LittleEndian.Uint64(data[bp3>>3:]) >> uint(bp3&7)) & mask
			bp = bp3 + width
			out[i] = base + int64(v0)
			out[i+1] = base + int64(v1)
			out[i+2] = base + int64(v2)
			out[i+3] = base + int64(v3)
		}
		for ; start+i < safe; i++ {
			v := (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask
			bp += width
			out[i] = base + int64(v)
		}
	}
	for ; i < n; i++ {
		v, ok := scanReadBitsAt(data, (start+i)*width, width)
		if !ok {
			return false
		}
		out[i] = base + int64(v)
	}
	return true
}

func decodePackedDateOrdinalRange(out []int32, data []byte, start, width int, mask uint64, base int32) bool {
	n := len(out)
	if width == 0 {
		i := 0
		for ; i+4 <= n; i += 4 {
			out[i] = base
			out[i+1] = base
			out[i+2] = base
			out[i+3] = base
		}
		for ; i < n; i++ {
			out[i] = base
		}
		return true
	}
	end := start + n
	i := 0
	safe := compactSafeUnpackRows(len(data), width, 8, end)
	bp := start * width
	for ; start+i+4 <= safe; i += 4 {
		v0 := (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask
		bp1 := bp + width
		v1 := (binary.LittleEndian.Uint64(data[bp1>>3:]) >> uint(bp1&7)) & mask
		bp2 := bp1 + width
		v2 := (binary.LittleEndian.Uint64(data[bp2>>3:]) >> uint(bp2&7)) & mask
		bp3 := bp2 + width
		v3 := (binary.LittleEndian.Uint64(data[bp3>>3:]) >> uint(bp3&7)) & mask
		bp = bp3 + width
		out[i] = base + int32(v0)
		out[i+1] = base + int32(v1)
		out[i+2] = base + int32(v2)
		out[i+3] = base + int32(v3)
	}
	for ; start+i < safe; i++ {
		v := (binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask
		bp += width
		out[i] = base + int32(v)
	}
	for ; i < n; i++ {
		v, ok := scanReadBitsAt(data, (start+i)*width, width)
		if !ok {
			return false
		}
		out[i] = base + int32(v)
	}
	return true
}

func decodePackedDictIDsRange(out []uint32, data []byte, start, width int, mask uint64, limit uint32, exact bool) bool {
	n := len(out)
	if width == 0 {
		clear(out)
		return limit != 0
	}
	end := start + n
	i := 0
	var bad uint32
	if width <= 8 {
		safe := compactSafeUnpackRows(len(data), width, 2, end)
		m := uint16(mask)
		bp := start * width
		for ; start+i+4 <= safe; i += 4 {
			v0 := uint32((binary.LittleEndian.Uint16(data[bp>>3:]) >> uint(bp&7)) & m)
			bp1 := bp + width
			v1 := uint32((binary.LittleEndian.Uint16(data[bp1>>3:]) >> uint(bp1&7)) & m)
			bp2 := bp1 + width
			v2 := uint32((binary.LittleEndian.Uint16(data[bp2>>3:]) >> uint(bp2&7)) & m)
			bp3 := bp2 + width
			v3 := uint32((binary.LittleEndian.Uint16(data[bp3>>3:]) >> uint(bp3&7)) & m)
			bp = bp3 + width
			out[i] = v0
			out[i+1] = v1
			out[i+2] = v2
			out[i+3] = v3
			if v0 >= limit || v1 >= limit || v2 >= limit || v3 >= limit {
				bad = 1
			}
		}
		for ; start+i < safe; i++ {
			v := uint32((binary.LittleEndian.Uint16(data[bp>>3:]) >> uint(bp&7)) & m)
			bp += width
			out[i] = v
			if v >= limit {
				bad = 1
			}
		}
	} else {
		safe := compactSafeUnpackRows(len(data), width, 8, end)
		bp := start * width
		for ; start+i+4 <= safe; i += 4 {
			v0 := uint32((binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask)
			bp1 := bp + width
			v1 := uint32((binary.LittleEndian.Uint64(data[bp1>>3:]) >> uint(bp1&7)) & mask)
			bp2 := bp1 + width
			v2 := uint32((binary.LittleEndian.Uint64(data[bp2>>3:]) >> uint(bp2&7)) & mask)
			bp3 := bp2 + width
			v3 := uint32((binary.LittleEndian.Uint64(data[bp3>>3:]) >> uint(bp3&7)) & mask)
			bp = bp3 + width
			out[i] = v0
			out[i+1] = v1
			out[i+2] = v2
			out[i+3] = v3
			if v0 >= limit || v1 >= limit || v2 >= limit || v3 >= limit {
				bad = 1
			}
		}
		for ; start+i < safe; i++ {
			v := uint32((binary.LittleEndian.Uint64(data[bp>>3:]) >> uint(bp&7)) & mask)
			bp += width
			out[i] = v
			if v >= limit {
				bad = 1
			}
		}
	}
	for ; i < n; i++ {
		v, ok := scanReadBitsAt(data, (start+i)*width, width)
		if !ok {
			return false
		}
		uid := uint32(v)
		out[i] = uid
		if uid >= limit {
			bad = 1
		}
	}
	return exact || bad == 0
}
