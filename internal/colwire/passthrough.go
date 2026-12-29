package colwire

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Passthrough frames carry validated VCS1 compact column streams directly from
// a shard's storage leaf to the receiver without unpacking to ColumnBlocks and
// re-encoding. Layout (little-endian):
//
//	header = magic("CWPT", 4B) | version(u8=1) | flags(u8=0) | cols(u16) |
//	         rows(u32) | body_len(u32) | crc32c(u32)
//	body   = col_entry * cols
//	col    = kind(u8: storeio.RawStreamKind) | subkind(u8) | raw_len(u32) | raw(raw_len)
const (
	passthroughMagic0      = 'C'
	passthroughMagic1      = 'W'
	passthroughMagic2      = 'P'
	passthroughMagic3      = 'T'
	passthroughVersion     = 1
	passthroughHdrLen      = 20
	passthroughColHdr      = 6
	passthroughFlagRowMask = 0x20
	passthroughFlagSlice   = 0x40
	passthroughFlagLimit   = 0x80
)

// IsPassthrough reports whether src starts with a passthrough frame magic.
func IsPassthrough(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == passthroughMagic0 && src[1] == passthroughMagic1 &&
		src[2] == passthroughMagic2 && src[3] == passthroughMagic3
}

// AppendPassthroughBatch appends one CRC32C-protected passthrough frame
// containing cols directly to dst with a single copy per column and zero heap
// allocations when dst has capacity.
func AppendPassthroughBatch(dst []byte, rows int, cols []storeio.RawColumnStream) ([]byte, error) {
	if rows < 0 || uint64(rows) > math.MaxUint32 || len(cols) > math.MaxUint16 {
		return dst, ErrCorrupt
	}
	bodyLen := uint64(0)
	for i := range cols {
		c := &cols[i]
		if c.Kind < storeio.RawStreamFOR || c.Kind > storeio.RawStreamCrossFD ||
			c.Rows != rows || len(c.Raw) == 0 || uint64(len(c.Raw)) > math.MaxUint32 {
			return dst, ErrCorrupt
		}
		step := uint64(passthroughColHdr) + uint64(len(c.Raw))
		if bodyLen > math.MaxUint32-step {
			return dst, ErrCorrupt
		}
		bodyLen += step
	}
	dst, start, pos := beginPassthroughFrame(dst, 0, len(cols), rows, bodyLen)
	for i := range cols {
		c := &cols[i]
		dst[pos] = byte(c.Kind)
		dst[pos+1] = c.SubKind
		binary.LittleEndian.PutUint32(dst[pos+2:pos+6], uint32(len(c.Raw)))
		pos += passthroughColHdr
		pos += copy(dst[pos:], c.Raw)
	}
	return finishPassthroughFrame(dst, start, int(bodyLen)), nil
}

func beginPassthroughFrame(dst []byte, flags byte, ncols, rows int, bodyLen uint64) ([]byte, int, int) {
	start := len(dst)
	total := passthroughHdrLen + int(bodyLen)
	dst = slices.Grow(dst, total)[:start+total]
	hdr := dst[start : start+passthroughHdrLen]
	hdr[0] = passthroughMagic0
	hdr[1] = passthroughMagic1
	hdr[2] = passthroughMagic2
	hdr[3] = passthroughMagic3
	hdr[4] = passthroughVersion
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(ncols))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))
	return dst, start, start + passthroughHdrLen
}

func finishPassthroughFrame(dst []byte, start, bodyLen int) []byte {
	body := dst[start+passthroughHdrLen : start+passthroughHdrLen+bodyLen]
	binary.LittleEndian.PutUint32(dst[start+16:start+20], crc32.Checksum(body, castagnoli))
	return dst
}

// PassthroughBlockScratch holds reusable buffers for DecodeToBlocks so warm
// calls perform zero heap allocations.
type PassthroughBlockScratch struct {
	ints    [][]int64
	entries [][][]byte
	data    [][]byte
	spans   [][]storeio.ColumnSpan
	nulls   [][]uint64
}

// Release drops borrowed references into wire buffers while keeping capacity.
func (s *PassthroughBlockScratch) Release() {
	for i := range s.entries {
		clear(s.entries[i][:cap(s.entries[i])])
		s.entries[i] = s.entries[i][:0]
	}
}

// PassthroughDecoder validates and exposes passthrough column streams directly
// from the received wire buffer without copying or allocating warm.
type PassthroughDecoder struct {
	// MaxRows, when positive, refuses frames claiming more rows.
	MaxRows int
	// MaxBytes, when positive, refuses frames whose body exceeds MaxBytes.
	MaxBytes int

	rows          int
	skipRows      int
	keepMask      []byte
	numCols       int
	multiShape    bool
	shapeCount    int
	shapeWidth    uint8
	shapeCodes    []byte
	shapeRows     []int
	shapeSeen     []int
	cols          []storeio.RawStreamView
	colMaskModes  []storeio.RawColMaskMode
	colMasks      [][]byte
	filterScratch []uint32
}

// Rows returns the emitted row count of the last decoded frame.
func (d *PassthroughDecoder) Rows() int { return d.rows }

// SkipRows returns the leading skipped row count for a sliced boundary frame.
func (d *PassthroughDecoder) SkipRows() int { return d.skipRows }

// KeepMask returns the LSB-first leaf row-selection bitmap when the frame was
// filtered with passthroughFlagRowMask, or nil when all [SkipRows, SkipRows+Rows)
// rows are selected.
func (d *PassthroughDecoder) KeepMask() []byte { return d.keepMask }

// Columns returns the column count of the last decoded frame.
func (d *PassthroughDecoder) Columns() int { return d.numCols }

// Column returns the validated RawStreamView for column col.
func (d *PassthroughDecoder) Column(col int) *storeio.RawStreamView { return &d.cols[col] }

// Release drops borrowed references into the last wire buffer while keeping
// slice capacities for reuse.
func (d *PassthroughDecoder) Release() {
	for i := range d.cols {
		d.cols[i].Clear()
	}
	clear(d.colMasks[:len(d.colMasks)])
	d.rows = 0
	d.skipRows = 0
	d.keepMask = nil
	d.numCols = 0
	d.multiShape = false
	d.shapeCount = 0
	d.shapeWidth = 0
	d.shapeCodes = nil
	d.shapeRows = d.shapeRows[:0]
	d.shapeSeen = d.shapeSeen[:0]
	d.cols = d.cols[:0]
	d.colMaskModes = d.colMaskModes[:0]
	d.colMasks = d.colMasks[:0]
}

// Decode validates the passthrough frame at the front of src (magic, version,
// flags, bounds, CRC32C, and full per-column stream validation) and returns
// the bytes after it. Fails closed on any corruption or truncation.
func (d *PassthroughDecoder) Decode(src []byte) ([]byte, error) {
	if len(src) < passthroughHdrLen || !IsPassthrough(src) || src[4] != passthroughVersion {
		d.Release()
		return nil, ErrCorrupt
	}
	flags := src[5]
	hasRowMask := flags&passthroughFlagRowMask != 0
	hasLimit := flags&passthroughFlagLimit != 0
	hasSlice := flags&passthroughFlagSlice != 0
	baseFlags := flags &^ (passthroughFlagRowMask | passthroughFlagLimit | passthroughFlagSlice)
	if (hasLimit && hasSlice) || (hasRowMask && (hasLimit || hasSlice)) ||
		(baseFlags != 0 && baseFlags != passthroughFlagMasked && baseFlags != passthroughFlagMultiShape) {
		d.Release()
		return nil, ErrCorrupt
	}
	ncols := int(binary.LittleEndian.Uint16(src[6:8]))
	rows := binary.LittleEndian.Uint32(src[8:12])
	bodyLen := binary.LittleEndian.Uint32(src[12:16])
	wantSum := binary.LittleEndian.Uint32(src[16:20])
	if (d.MaxBytes > 0 && uint64(bodyLen) > uint64(d.MaxBytes)) ||
		uint64(bodyLen) > uint64(len(src)-passthroughHdrLen) {
		d.Release()
		return nil, ErrCorrupt
	}
	body := src[passthroughHdrLen : passthroughHdrLen+int(bodyLen) : passthroughHdrLen+int(bodyLen)]
	if crc32.Checksum(body, castagnoli) != wantSum {
		d.Release()
		return nil, ErrCorrupt
	}
	skipRows := 0
	takeRows := int(rows)
	var keepMask []byte
	if hasRowMask {
		maskBytes := (int(rows) + 7) / 8
		if rows == 0 || uint64(len(body)) < uint64(4+maskBytes) {
			d.Release()
			return nil, ErrCorrupt
		}
		kr := binary.LittleEndian.Uint32(body[0:4])
		km := body[4 : 4+maskBytes : 4+maskBytes]
		pop, ok := popcountValidMask(km, int(rows))
		if !ok || kr == 0 || uint64(pop) != uint64(kr) {
			d.Release()
			return nil, ErrCorrupt
		}
		takeRows = int(kr)
		keepMask = km
		body = body[4+maskBytes:]
	} else if hasSlice {
		if len(body) < 8 {
			d.Release()
			return nil, ErrCorrupt
		}
		sk := binary.LittleEndian.Uint32(body[0:4])
		tk := binary.LittleEndian.Uint32(body[4:8])
		if tk == 0 || uint64(sk)+uint64(tk) > uint64(rows) {
			d.Release()
			return nil, ErrCorrupt
		}
		skipRows = int(sk)
		takeRows = int(tk)
		body = body[8:]
	} else if hasLimit {
		if len(body) < 4 {
			d.Release()
			return nil, ErrCorrupt
		}
		tk := binary.LittleEndian.Uint32(body[0:4])
		if tk == 0 || tk > rows {
			d.Release()
			return nil, ErrCorrupt
		}
		takeRows = int(tk)
		body = body[4:]
	}
	if d.MaxRows > 0 && uint64(takeRows) > uint64(d.MaxRows) {
		d.Release()
		return nil, ErrCorrupt
	}
	switch baseFlags {
	case passthroughFlagMasked:
		if err := d.decodeMasked(body, ncols, int(rows)); err != nil {
			return nil, err
		}
		d.skipRows = skipRows
		d.keepMask = keepMask
		d.rows = takeRows
		return src[passthroughHdrLen+int(bodyLen):], nil
	case passthroughFlagMultiShape:
		if err := d.decodeMultiShape(body, ncols, int(rows)); err != nil {
			return nil, err
		}
		d.skipRows = skipRows
		d.keepMask = keepMask
		d.rows = takeRows
		return src[passthroughHdrLen+int(bodyLen):], nil
	}
	d.growCols(ncols, false)
	pos := 0
	for i := range ncols {
		if pos+passthroughColHdr > len(body) {
			d.Release()
			return nil, ErrCorrupt
		}
		kind := storeio.RawStreamKind(body[pos])
		subKind := body[pos+1]
		rawLen := binary.LittleEndian.Uint32(body[pos+2 : pos+6])
		pos += passthroughColHdr
		if rawLen == 0 || uint64(rawLen) > uint64(len(body)-pos) {
			d.Release()
			return nil, ErrCorrupt
		}
		raw := body[pos : pos+int(rawLen) : pos+int(rawLen)]
		pos += int(rawLen)
		if err := storeio.OpenRawColumnStreamInto(&d.cols[i], kind, subKind, int(rows), raw); err != nil {
			d.Release()
			return nil, ErrCorrupt
		}
	}
	if pos != len(body) {
		d.Release()
		return nil, ErrCorrupt
	}
	if !storeio.ValidateRawCrossStreamsDAG(d.cols, nil) {
		d.Release()
		return nil, ErrCorrupt
	}
	d.skipRows = skipRows
	d.keepMask = keepMask
	d.rows = takeRows
	d.numCols = ncols
	d.multiShape = false
	d.shapeCount = 1
	return src[passthroughHdrLen+int(bodyLen):], nil
}

// DecodeColumnInts unpacks an int64 column (FOR, Delta, or DeltaPack) directly
// into dst with zero heap allocations.
func (d *PassthroughDecoder) DecodeColumnInts(col int, dst []int64) ([]int64, error) {
	if col < 0 || col >= len(d.cols) {
		return nil, ErrCorrupt
	}
	dst, err := d.cols[col].DecodeInts(dst)
	if err != nil {
		return nil, ErrCorrupt
	}
	return dst, nil
}

// DecodeColumnRow appends row's exact canonical JSON spelling for column col
// into dst with zero heap allocations.
func (d *PassthroughDecoder) DecodeColumnRow(col, row int, dst []byte) ([]byte, bool) {
	if col < 0 || col >= len(d.cols) {
		return dst, false
	}
	return d.cols[col].AppendRow(dst, row)
}

// DecodeToBlocks decodes every column in the last frame into storeio.ColumnBlock
// values reusing caller-owned ws (zero allocs warm).
func (d *PassthroughDecoder) DecodeToBlocks(dst []storeio.ColumnBlock, ws *PassthroughBlockScratch) ([]storeio.ColumnBlock, error) {
	if d.multiShape || d.keepMask != nil {
		return nil, ErrCorrupt
	}
	ncols := len(d.cols)
	if cap(dst) < ncols {
		dst = make([]storeio.ColumnBlock, ncols)
	} else {
		dst = dst[:ncols]
	}
	if cap(ws.ints) < ncols {
		ws.ints = make([][]int64, ncols)
		ws.entries = make([][][]byte, ncols)
		ws.data = make([][]byte, ncols)
		ws.spans = make([][]storeio.ColumnSpan, ncols)
		ws.nulls = make([][]uint64, ncols)
	}
	masked := len(d.colMaskModes) != 0
	var resolved [256]bool
	var hasCross bool
	for i := range ncols {
		if masked && d.colMaskModes[i] == storeio.RawColAbsent {
			dst[i] = storeio.ColumnBlock{Kind: storeio.ColumnBlockMissing}
			if i < len(resolved) {
				resolved[i] = true
			}
			continue
		}
		var nulls []uint64
		count := d.rows
		if masked && d.colMaskModes[i] == storeio.RawColMasked {
			count = d.cols[i].Rows()
			mask := d.colMasks[i]
			words := (d.rows + 63) / 64
			if cap(ws.nulls[i]) < words {
				nulls = make([]uint64, words)
			} else {
				nulls = ws.nulls[i][:words]
			}
			for w := range words {
				var present uint64
				off := w * 8
				if off+8 <= len(mask) {
					present = binary.LittleEndian.Uint64(mask[off:])
				} else {
					for j := off; j < len(mask); j++ {
						present |= uint64(mask[j]) << uint((j-off)*8)
					}
				}
				inv := ^present
				if w == words-1 {
					if rem := uint(d.rows & 63); rem != 0 {
						inv &= (uint64(1) << rem) - 1
					}
				}
				nulls[w] = inv
			}
			ws.nulls[i] = nulls
		}
		c := &d.cols[i]
		switch c.Kind() {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			ints, err := c.DecodeInts(ws.ints[i])
			if err != nil {
				return nil, ErrCorrupt
			}
			ws.ints[i] = ints
			if d.skipRows > 0 || count < len(ints) {
				ints = ints[d.skipRows : d.skipRows+count]
			}
			dst[i] = storeio.ColumnBlock{
				Kind:  storeio.ColumnBlockInts,
				Nulls: nulls,
				Count: count,
				Ints:  ints,
			}
			if i < len(resolved) {
				resolved[i] = true
			}
		case storeio.RawStreamDictionary:
			entries, err := c.DecodeDictionaryEntries(ws.entries[i])
			if err != nil {
				return nil, ErrCorrupt
			}
			codes, err := c.DecodeDictionaryCodes(ws.ints[i])
			if err != nil {
				return nil, ErrCorrupt
			}
			ws.entries[i] = entries
			ws.ints[i] = codes
			if d.skipRows > 0 || count < len(codes) {
				codes = codes[d.skipRows : d.skipRows+count]
			}
			dst[i] = storeio.ColumnBlock{
				Kind:    storeio.ColumnBlockDict,
				Nulls:   nulls,
				Count:   count,
				Codes:   codes,
				Entries: entries,
			}
			if i < len(resolved) {
				resolved[i] = true
			}
		case storeio.RawStreamStructural, storeio.RawStreamAlphabet:
			data := ws.data[i][:0]
			var spans []storeio.ColumnSpan
			if cap(ws.spans[i]) < count {
				spans = make([]storeio.ColumnSpan, count)
			} else {
				spans = ws.spans[i][:count]
			}
			for row := range count {
				start := len(data)
				var ok bool
				if data, ok = c.AppendRow(data, d.skipRows+row); !ok {
					return nil, ErrCorrupt
				}
				spans[row] = storeio.ColumnSpan{Start: uint32(start), End: uint32(len(data))}
			}
			ws.data[i] = data
			ws.spans[i] = spans
			dst[i] = storeio.ColumnBlock{
				Kind:  storeio.ColumnBlockJSON,
				Nulls: nulls,
				Count: count,
				Data:  data,
				Spans: spans,
			}
			if i < len(resolved) {
				resolved[i] = true
			}
		case storeio.RawStreamCrossDelta, storeio.RawStreamCrossFD:
			hasCross = true
		default:
			return nil, ErrCorrupt
		}
	}
	if hasCross {
		if ncols > len(resolved) || !storeio.ValidateRawCrossStreamsDAG(d.cols, d.colMaskModes) {
			return nil, ErrCorrupt
		}
		for pass := 0; pass < ncols; pass++ {
			progress := false
			pending := false
			for i := range ncols {
				if resolved[i] {
					continue
				}
				c := &d.cols[i]
				refIdx := int(c.SubKind())
				if !resolved[refIdx] {
					pending = true
					continue
				}
				count := d.rows
				switch c.Kind() {
				case storeio.RawStreamCrossDelta:
					ints, isDate, err := storeio.DecodeCrossDeltaIntsInto(ws.ints[i], c, ws.ints[refIdx])
					if err != nil {
						return nil, ErrCorrupt
					}
					ws.ints[i] = ints
					if isDate {
						data := ws.data[i][:0]
						var spans []storeio.ColumnSpan
						if cap(ws.spans[i]) < count {
							spans = make([]storeio.ColumnSpan, count)
						} else {
							spans = ws.spans[i][:count]
						}
						for row := range count {
							start := len(data)
							var ok bool
							data, ok = storeio.FormatCompactDateAppend(data, int32(ints[d.skipRows+row]))
							if !ok {
								return nil, ErrCorrupt
							}
							spans[row] = storeio.ColumnSpan{Start: uint32(start), End: uint32(len(data))}
						}
						ws.data[i] = data
						ws.spans[i] = spans
						dst[i] = storeio.ColumnBlock{
							Kind:  storeio.ColumnBlockJSON,
							Count: count,
							Data:  data,
							Spans: spans,
						}
					} else {
						viewInts := ints
						if d.skipRows > 0 || count < len(ints) {
							viewInts = ints[d.skipRows : d.skipRows+count]
						}
						dst[i] = storeio.ColumnBlock{
							Kind:  storeio.ColumnBlockInts,
							Count: count,
							Ints:  viewInts,
						}
					}
				case storeio.RawStreamCrossFD:
					entries, err := c.DecodeCrossFDDictionaryEntries(ws.entries[i])
					if err != nil {
						return nil, ErrCorrupt
					}
					codes, err := storeio.DecodeCrossFDCodesInto(ws.ints[i], c, ws.ints[refIdx])
					if err != nil {
						return nil, ErrCorrupt
					}
					ws.entries[i] = entries
					ws.ints[i] = codes
					viewCodes := codes
					if d.skipRows > 0 || count < len(codes) {
						viewCodes = codes[d.skipRows : d.skipRows+count]
					}
					dst[i] = storeio.ColumnBlock{
						Kind:    storeio.ColumnBlockDict,
						Count:   count,
						Codes:   viewCodes,
						Entries: entries,
					}
				default:
					return nil, ErrCorrupt
				}
				resolved[i] = true
				progress = true
			}
			if !pending {
				break
			}
			if !progress {
				return nil, ErrCorrupt
			}
		}
	}
	return dst, nil
}
