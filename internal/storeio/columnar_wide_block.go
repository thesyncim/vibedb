package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	// Additive flag bits on "VCSB" payload byte 5. Legacy v1 leaves have flags == 0.
	columnarFlagWideSkip       uint8 = 1 << 0 // inline WSK1 skip metadata + optional VTT1 filters
	columnarFlagStripeOverflow uint8 = 1 << 1 // raw VCSB wide stripe stored in chained PageOverflow extents
	columnarFlagKeysOverflow   uint8 = 1 << 2 // front-coded keyBlock stored in chained PageOverflow extents
	columnarFlagKnown                = columnarFlagWideSkip | columnarFlagStripeOverflow | columnarFlagKeysOverflow

	// ColumnarWideLeafMaxRows is the maximum number of rows stored in one wide
	// cold "VCSB" block (matching columnbatch.MaxWideStripeRows).
	ColumnarWideLeafMaxRows = columnbatch.MaxWideStripeRows

	// ColumnarWideMaxStripeBytes bounds the uncompressed VCSB wide stripe payload
	// stored inline or in chained <= 64 KiB PageOverflow extents.
	ColumnarWideMaxStripeBytes = 4 << 20

	// ColumnarWideSkipMagic identifies the CRC32C-protected inline skip trailer.
	ColumnarWideSkipMagic = "WSK1"
	// ColumnarWideSkipVersion is the wire version of the WSK1 skip trailer.
	ColumnarWideSkipVersion = uint8(1)
	// ColumnarWideSkipMaxBoundBytes caps truncated min/max byte prefixes stored
	// in WSK1 so wide leaves stay compact inside <= 64 KiB PagePrimaryLeaf extents.
	ColumnarWideSkipMaxBoundBytes = 64

	// ColumnarWideSkipMaxInlineVTT1BytesPerCol caps each column's inline VTT1
	// token+trigram filter inside a wide <= 64 KiB leaf. High-cardinality unique
	// columns (such as UUIDs or trace_id values) exceed this budget and have low
	// filter skip selectivity, so their VTT1 filter is omitted while preserving
	// their min/max bounds.
	ColumnarWideSkipMaxInlineVTT1BytesPerCol = 8 << 10

	// ColumnarWideSkipMaxTotalBytes bounds the total WSK1 skip trailer size so
	// header + worst-case overflow refs + first/last keys + WSK1 always fit
	// cleanly inside a <= 64 KiB PagePrimaryLeaf extent.
	ColumnarWideSkipMaxTotalBytes = 56 << 10

	columnarWideSkipHeaderBytes  = 12 // magic(4) + ver(1) + flags(1) + colCount(2) + crc32c(4)
	columnarWideOverflowRefBytes = PageRefSize + 4

	// Per-column skip descriptor flags inside WSK1.
	wideSkipAllNull      uint8 = 1 << 0
	wideSkipHasNull      uint8 = 1 << 1
	wideSkipHasMinMax    uint8 = 1 << 2
	wideSkipHasVTT1      uint8 = 1 << 3
	wideSkipMaxTruncated uint8 = 1 << 4
	wideSkipAllColFlags        = wideSkipAllNull | wideSkipHasNull | wideSkipHasMinMax | wideSkipHasVTT1 | wideSkipMaxTruncated
)

var wideSkipCRCTable = crc32.MakeTable(crc32.Castagnoli)

type vsk1HashSet struct {
	slots   []uint64
	uniq    []uint64
	hasZero bool
}

func (s *vsk1HashSet) reset(minCap int) {
	size := 256
	for size < minCap {
		size <<= 1
	}
	if cap(s.slots) < size {
		s.slots = make([]uint64, size)
	} else {
		s.slots = s.slots[:size]
		clear(s.slots)
	}
	s.uniq = s.uniq[:0]
	s.hasZero = false
}

func (s *vsk1HashSet) add(h uint64) bool {
	if h == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		s.uniq = append(s.uniq, 0)
		return true
	}
	mask := uint64(len(s.slots) - 1)
	idx := (h ^ (h >> 32)) & mask
	for {
		cur := s.slots[idx]
		if cur == h {
			return false
		}
		if cur == 0 {
			s.slots[idx] = h
			s.uniq = append(s.uniq, h)
			return true
		}
		idx = (idx + 1) & mask
	}
}

func hashBytesFNV64(b []byte) uint64 {
	h := vsk1FNVOffset64
	for _, c := range b {
		h ^= uint64(c)
		h *= vsk1FNVPrime64
	}
	return vsk1Mix64(h)
}

// ColumnarWideLeafBuilder owns reusable scratch buffers for encoding wide
// "VCSB" primary leaves and their inline WSK1/VTT1 skip metadata.
type ColumnarWideLeafBuilder struct {
	payload    []byte
	keyBlock   []byte
	skipMeta   []byte
	vttScratch VSK1TokenScratch
	textVals   [][]byte
	tokSet     vsk1HashSet
	triSet     vsk1HashSet
	rawHashes  []uint64
	valSeen    []uint32
}

// Reset clears scratch lengths while retaining capacities for warm reuse.
func (b *ColumnarWideLeafBuilder) Reset() {
	if b == nil {
		return
	}
	b.payload = b.payload[:0]
	b.keyBlock = b.keyBlock[:0]
	b.skipMeta = b.skipMeta[:0]
	b.vttScratch.Reset()
	b.textVals = b.textVals[:0]
	b.tokSet.uniq = b.tokSet.uniq[:0]
	b.triSet.uniq = b.triSet.uniq[:0]
	b.rawHashes = b.rawHashes[:0]
}

// encodeWideColVTT1Into builds a CRC32C-protected standalone VTT1
// token+trigram filter trailer directly from a TypeBytes column using O(N)
// streaming deduplication of both strings and hashes. If the encoded filter
// cannot possibly fit in colVTTBudget bytes, it bails out immediately and
// returns (dst, false, nil) without completing the scan or building Fuse8.
func encodeWideColVTT1Into(
	dst []byte,
	col *columnbatch.Column,
	rows int,
	colVTTBudget int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, bool, error) {
	if colVTTBudget <= vsk1TTHdrLen || rows <= 0 {
		return dst, false, nil
	}
	var localBuilder ColumnarWideLeafBuilder
	if builder == nil {
		builder = &localBuilder
	}
	maxSafeKeys := colVTTBudget - vsk1TTHdrLen
	// Size hash sets so load factor stays <= 0.5 up to maxSafeKeys.
	minSlots := (maxSafeKeys + 1) * 2
	builder.tokSet.reset(minSlots)
	builder.triSet.reset(minSlots)
	rawHashes := builder.rawHashes[:0]

	// Compact bounded open-addressing table for skipping duplicate string values
	// (stores row+1; 0 = empty). 8-step probe cap guarantees zero rehashing.
	valSlots := 1024
	for valSlots < rows*2 && valSlots < (1<<16) {
		valSlots <<= 1
	}
	if cap(builder.valSeen) < valSlots {
		builder.valSeen = make([]uint32, valSlots)
	}
	valSeen := builder.valSeen[:valSlots]
	clear(valSeen)
	valMask := uint64(valSlots - 1)

	hasFold := false
	for r := 0; r < rows; r++ {
		if col.IsNull(r) {
			continue
		}
		s := col.Bytes(r)
		// Skip duplicate values using bounded linear probing.
		if len(s) > 0 {
			vh := hashBytesFNV64(s)
			slot := vh & valMask
			dup := false
			for step := 0; step < 8; step++ {
				ent := valSeen[slot]
				if ent == 0 {
					valSeen[slot] = uint32(r + 1)
					break
				}
				if bytes.Equal(col.Bytes(int(ent-1)), s) {
					dup = true
					break
				}
				slot = (slot + 1) & valMask
			}
			if dup {
				continue
			}
		}
		if !hasFold && vsk1TextHasFoldToASCII(s) {
			hasFold = true
		}
		// Extract & deduplicate token hashes.
		rawHashes = vsk1AppendValueTokenHashes(rawHashes[:0], s)
		for _, h := range rawHashes {
			if builder.tokSet.add(h) {
				if len(builder.tokSet.uniq)+len(builder.triSet.uniq) > maxSafeKeys {
					builder.rawHashes = rawHashes[:0]
					return dst, false, nil
				}
			}
		}
		// Extract & deduplicate trigram hashes.
		rawHashes = vsk1AppendValueTrigramHashes(rawHashes[:0], s)
		for _, h := range rawHashes {
			if builder.triSet.add(h) {
				if len(builder.tokSet.uniq)+len(builder.triSet.uniq) > maxSafeKeys {
					builder.rawHashes = rawHashes[:0]
					return dst, false, nil
				}
			}
		}
	}
	builder.rawHashes = rawHashes[:0]

	uniqTok := builder.tokSet.uniq
	uniqTri := builder.triSet.uniq
	if len(uniqTok) == 0 && len(uniqTri) == 0 {
		return dst, false, nil
	}

	var (
		flags       uint8
		tokSegLen   uint32
		tokSegCount uint16
		tokSeed     uint32
		triSegLen   uint32
		triSegCount uint16
		triSeed     uint32
	)
	start := len(dst)
	dst = slices.Grow(dst, vsk1TTHdrLen)[:start+vsk1TTHdrLen]
	if len(uniqTok) > 0 {
		if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(uniqTok, 0x544f4b4e, &builder.vttScratch); ok {
			if len(dst)-start+len(fp) > colVTTBudget {
				return dst[:start], false, nil
			}
			flags |= VSK1TTFlagHasToken
			tokSegLen = sl
			tokSegCount = sc
			tokSeed = sd
			dst = append(dst, fp...)
		}
	}
	if len(uniqTri) > 0 {
		if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(uniqTri, 0x54524947, &builder.vttScratch); ok {
			if len(dst)-start+len(fp) > colVTTBudget {
				return dst[:start], false, nil
			}
			flags |= VSK1TTFlagHasTrigram
			triSegLen = sl
			triSegCount = sc
			triSeed = sd
			dst = append(dst, fp...)
		}
	}
	if hasFold {
		flags |= VSK1TTFlagHasFoldToASCII
	}

	hdr := dst[start : start+vsk1TTHdrLen]
	hdr[0] = vsk1TTMagic0
	hdr[1] = vsk1TTMagic1
	hdr[2] = vsk1TTMagic2
	hdr[3] = vsk1TTMagic3
	hdr[4] = vsk1TTVersion
	hdr[5] = flags
	hdr[6] = 0
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], tokSegLen)
	binary.LittleEndian.PutUint16(hdr[12:14], tokSegCount)
	binary.LittleEndian.PutUint16(hdr[14:16], triSegCount)
	binary.LittleEndian.PutUint32(hdr[16:20], tokSeed)
	binary.LittleEndian.PutUint32(hdr[20:24], triSegLen)
	binary.LittleEndian.PutUint32(hdr[24:28], triSeed)
	sum := vsk1CRC32(hdr[:vsk1TTCRCOffset], dst[start+vsk1TTHdrLen:])
	binary.LittleEndian.PutUint32(hdr[vsk1TTCRCOffset:vsk1TTHdrLen], sum)
	return dst, true, nil
}

// EncodeColumnarKeyBlockInto encodes strictly sorted primary keys into the
// canonical restart-anchor front-coded keyBlock format.
func EncodeColumnarKeyBlockInto(dst []byte, keys [][]byte) ([]byte, error) {
	if len(keys) > ColumnarWideLeafMaxRows {
		return dst, fmt.Errorf("%w: wide key count %d exceeds %d", ErrInvalidWrite, len(keys), ColumnarWideLeafMaxRows)
	}
	for i := range keys {
		if len(keys[i]) == 0 || len(keys[i]) > CommonPrimaryLeafMaxKeyBytes {
			return dst, fmt.Errorf("%w: wide key length", ErrInvalidWrite)
		}
		if i > 0 && bytes.Compare(keys[i-1], keys[i]) >= 0 {
			return dst, fmt.Errorf("%w: wide keys not strictly sorted", ErrInvalidWrite)
		}
	}
	return encodeColumnarKeyBlock(dst, keys), nil
}

// BuildColumnarWideSkipMetaInto constructs a CRC32C-protected WSK1 skip trailer
// for wb, embedding VTT1 Binary-Fuse3 token+trigram filters for every column
// index listed in skipTextCols (must be TypeBytes).
func BuildColumnarWideSkipMetaInto(
	dst []byte,
	wb *columnbatch.WideBatch,
	skipTextCols []int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, error) {
	if wb == nil || wb.Rows < 0 || wb.Rows > ColumnarWideLeafMaxRows || len(wb.Cols) > columnbatch.MaxBatchCols {
		return dst, fmt.Errorf("%w: wide skip batch bounds", ErrInvalidWrite)
	}
	numCols := len(wb.Cols)
	if numCols == 0 {
		return dst, fmt.Errorf("%w: wide skip requires at least one column", ErrInvalidWrite)
	}
	// Mark requested VTT1 text columns using a compact bool slice.
	var wantVTTStack [64]bool
	var wantVTT []bool
	if numCols <= len(wantVTTStack) {
		wantVTT = wantVTTStack[:numCols]
	} else {
		wantVTT = make([]bool, numCols)
	}
	for _, ci := range skipTextCols {
		if ci >= 0 && ci < numCols && wb.Cols[ci].Type == columnbatch.TypeBytes {
			wantVTT[ci] = true
		}
	}

	start := len(dst)
	tableEnd := columnarWideSkipHeaderBytes + numCols*4
	dst = slices.Grow(dst, tableEnd)[:start+tableEnd]
	// Store offsets relative to start inside the table area.
	for ci := range numCols {
		relOff := len(dst) - start
		binary.LittleEndian.PutUint32(dst[start+columnarWideSkipHeaderBytes+ci*4:], uint32(relOff))

		col := &wb.Cols[ci]
		if !col.Type.Valid() || col.Rows != wb.Rows {
			return dst[:start], fmt.Errorf("%w: wide skip col %d invalid", ErrInvalidWrite, ci)
		}
		var flags uint8
		hasNull := false
		if wb.Rows == 0 {
			flags |= wideSkipAllNull
			dst = append(dst, uint8(col.Type), flags)
			continue
		}

		metaPos := len(dst)
		dst = append(dst, uint8(col.Type), 0) // patch flags after computing bounds/VTT1

		// Fuse null check + min/max computation in a single pass per column.
		first := true
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			var minV, maxV int64
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.I64[r]
				if first {
					minV, maxV = v, v
					first = false
				} else {
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				flags |= wideSkipHasMinMax
				dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
				dst = binary.LittleEndian.AppendUint64(dst, uint64(maxV))
			}

		case columnbatch.TypeFloat64:
			var minV, maxV float64
			hasNaN := false
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.F64[r]
				if math.IsNaN(v) {
					hasNaN = true
				} else if first {
					minV, maxV = v, v
					first = false
				} else {
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
			}
			if first && !hasNaN {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				if !hasNaN {
					flags |= wideSkipHasMinMax
					dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(minV))
					dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(maxV))
				}
			}

		case columnbatch.TypeBool:
			minB, maxB := uint8(1), uint8(0)
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				first = false
				if col.Bool(r) {
					maxB = 1
				} else {
					minB = 0
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				flags |= wideSkipHasMinMax
				dst = append(dst, minB, maxB)
			}

		case columnbatch.TypeBytes:
			var minB, maxB []byte
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
					continue
				}
				v := col.Bytes(r)
				if first {
					minB, maxB = v, v
					first = false
				} else {
					if bytes.Compare(v, minB) < 0 {
						minB = v
					}
					if bytes.Compare(v, maxB) > 0 {
						maxB = v
					}
				}
			}
			if first {
				flags |= wideSkipAllNull | wideSkipHasNull
			} else {
				if hasNull {
					flags |= wideSkipHasNull
				}
				if len(minB) > ColumnarWideSkipMaxBoundBytes {
					minB = minB[:ColumnarWideSkipMaxBoundBytes]
				}
				if len(maxB) > ColumnarWideSkipMaxBoundBytes {
					maxB = maxB[:ColumnarWideSkipMaxBoundBytes]
					flags |= wideSkipMaxTruncated
				}
				flags |= wideSkipHasMinMax
				dst = binary.LittleEndian.AppendUint16(dst, uint16(len(minB)))
				dst = append(dst, minB...)
				dst = binary.LittleEndian.AppendUint16(dst, uint16(len(maxB)))
				dst = append(dst, maxB...)

				if wantVTT[ci] {
					// Reserve worst-case min/max metadata space for all remaining columns
					// so VTT1 filters never crowd out min/max bounds or push the leaf past
					// the 64 KiB PagePrimaryLeaf extent limit.
					remMinMax := 0
					for rci := ci + 1; rci < numCols; rci++ {
						switch wb.Cols[rci].Type {
						case columnbatch.TypeBytes:
							remMinMax += 2 + 2 + ColumnarWideSkipMaxBoundBytes + 2 + ColumnarWideSkipMaxBoundBytes
						case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeFloat64:
							remMinMax += 2 + 16
						case columnbatch.TypeBool:
							remMinMax += 2 + 2
						default:
							remMinMax += 2
						}
					}
					used := len(dst) - start
					remBudget := ColumnarWideSkipMaxTotalBytes - used - remMinMax - 4
					colVTTBudget := min(ColumnarWideSkipMaxInlineVTT1BytesPerCol, remBudget)
					if colVTTBudget > 0 {
						vttLenPos := len(dst)
						dst = binary.LittleEndian.AppendUint32(dst, 0)
						vttStart := len(dst)
						var fitted bool
						var err error
						dst, fitted, err = encodeWideColVTT1Into(dst, col, wb.Rows, colVTTBudget, builder)
						if err != nil {
							return dst[:start], fmt.Errorf("%w: build VTT1 col %d: %w", ErrInvalidWrite, ci, err)
						}
						vttLen := len(dst) - vttStart
						if fitted && vttLen > 0 && vttLen <= colVTTBudget {
							binary.LittleEndian.PutUint32(dst[vttLenPos:], uint32(vttLen))
							flags |= wideSkipHasVTT1
						} else {
							// Omit oversized VTT1 filter (e.g. unique UUID/trace_id) while
							// keeping min/max bounds intact.
							dst = dst[:vttLenPos]
						}
					}
				}
			}

		default:
			for r := 0; r < wb.Rows; r++ {
				if col.IsNull(r) {
					hasNull = true
				} else {
					first = false
				}
			}
			if first {
				flags |= wideSkipAllNull
			}
			if hasNull {
				flags |= wideSkipHasNull
			}
		}
		dst[metaPos+1] = flags
	}
	if builder != nil {
		builder.textVals = builder.textVals[:0]
	}

	hdr := dst[start : start+columnarWideSkipHeaderBytes]
	copy(hdr[0:4], ColumnarWideSkipMagic)
	hdr[4] = ColumnarWideSkipVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(numCols))
	crc := crc32.Checksum(dst[start+columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	binary.LittleEndian.PutUint32(hdr[8:12], crc)
	return dst, nil
}

// StripColumnarWideSkipVTT1Into copies a validated WSK1 skip trailer into dst
// with all embedded VTT1 token+trigram filters removed while preserving every
// column's null flags and min/max bounds. Used as a last-resort fallback if a
// leaf with huge keys or many columns would otherwise exceed 64 KiB.
func StripColumnarWideSkipVTT1Into(dst, src []byte, expectCols int) ([]byte, error) {
	if _, err := OpenWideBlockSkipView(src, expectCols); err != nil {
		return dst, err
	}
	colCount := expectCols
	start := len(dst)
	tableEnd := columnarWideSkipHeaderBytes + colCount*4
	dst = slices.Grow(dst, tableEnd)[:start+tableEnd]
	for ci := range colCount {
		relOff := len(dst) - start
		binary.LittleEndian.PutUint32(dst[start+columnarWideSkipHeaderBytes+ci*4:], uint32(relOff))
		entryStart := int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+ci*4:]))
		entryEnd := len(src)
		if ci+1 < colCount {
			entryEnd = int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+(ci+1)*4:]))
		}
		entry := src[entryStart:entryEnd]
		flags := entry[1]
		if flags&wideSkipHasVTT1 == 0 {
			dst = append(dst, entry...)
			continue
		}
		// Strip trailing vttLen(4) + VTT1 bytes and clear wideSkipHasVTT1.
		pos := 2
		if flags&wideSkipHasMinMax != 0 {
			minLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2 + minLen
			maxLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2 + maxLen
		}
		dst = append(dst, entry[0], flags&^wideSkipHasVTT1)
		dst = append(dst, entry[2:pos]...)
	}
	hdr := dst[start : start+columnarWideSkipHeaderBytes]
	copy(hdr[0:4], ColumnarWideSkipMagic)
	hdr[4] = ColumnarWideSkipVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	crc := crc32.Checksum(dst[start+columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	binary.LittleEndian.PutUint32(hdr[8:12], crc)
	return dst, nil
}

// WideBlockSkipView is a zero-copy, CRC32C-validated immutable view over an
// inline WSK1 skip trailer inside a wide "VCSB" leaf.
type WideBlockSkipView struct {
	raw      []byte
	colCount int
}

// OpenWideBlockSkipView strictly validates a WSK1 skip trailer (magic, version,
// reserved flags, column offset table, per-column bounds, embedded VTT1 CRC32C,
// and outer WSK1 CRC32C).
func OpenWideBlockSkipView(src []byte, expectCols int) (WideBlockSkipView, error) {
	corrupt := func(what string) (WideBlockSkipView, error) {
		return WideBlockSkipView{}, fmt.Errorf("%w: wide skip %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if len(src) < columnarWideSkipHeaderBytes {
		return corrupt("short header")
	}
	if string(src[0:4]) != ColumnarWideSkipMagic || src[4] != ColumnarWideSkipVersion || src[5] != 0 {
		return corrupt("header magic/version/flags")
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	if colCount <= 0 || colCount > columnbatch.MaxBatchCols || colCount != expectCols {
		return corrupt("col count")
	}
	wantCRC := binary.LittleEndian.Uint32(src[8:12])
	gotCRC := crc32.Checksum(src[columnarWideSkipHeaderBytes:], wideSkipCRCTable)
	if gotCRC != wantCRC {
		return corrupt("crc mismatch")
	}
	tableEnd := columnarWideSkipHeaderBytes + colCount*4
	if tableEnd > len(src) {
		return corrupt("offset table truncated")
	}
	prevOff := tableEnd
	for ci := range colCount {
		off := int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+ci*4:]))
		if off != prevOff || off >= len(src) {
			return corrupt("column offset order")
		}
		end := len(src)
		if ci+1 < colCount {
			end = int(binary.LittleEndian.Uint32(src[columnarWideSkipHeaderBytes+(ci+1)*4:]))
		}
		if end <= off || end > len(src) {
			return corrupt("column slice bounds")
		}
		if err := validateWideColSkipEntry(src[off:end]); err != nil {
			return corrupt(err.Error())
		}
		prevOff = end
	}
	if prevOff != len(src) {
		return corrupt("trailing bytes")
	}
	return WideBlockSkipView{raw: src, colCount: colCount}, nil
}

func validateWideColSkipEntry(entry []byte) error {
	if len(entry) < 2 {
		return fmt.Errorf("short col entry")
	}
	colType := columnbatch.ColType(entry[0])
	flags := entry[1]
	if !colType.Valid() {
		return fmt.Errorf("invalid col type")
	}
	if flags&^wideSkipAllColFlags != 0 {
		return fmt.Errorf("unknown col flags")
	}
	pos := 2
	if flags&wideSkipAllNull != 0 {
		if flags&(wideSkipHasMinMax|wideSkipHasVTT1|wideSkipMaxTruncated) != 0 || pos != len(entry) {
			return fmt.Errorf("all-null col has payload")
		}
		return nil
	}
	if flags&wideSkipHasMinMax != 0 {
		switch colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if pos+16 > len(entry) {
				return fmt.Errorf("int64 minmax truncated")
			}
			minV := int64(binary.LittleEndian.Uint64(entry[pos : pos+8]))
			maxV := int64(binary.LittleEndian.Uint64(entry[pos+8 : pos+16]))
			if minV > maxV {
				return fmt.Errorf("int64 min > max")
			}
			pos += 16
		case columnbatch.TypeFloat64:
			if pos+16 > len(entry) {
				return fmt.Errorf("float64 minmax truncated")
			}
			minV := math.Float64frombits(binary.LittleEndian.Uint64(entry[pos : pos+8]))
			maxV := math.Float64frombits(binary.LittleEndian.Uint64(entry[pos+8 : pos+16]))
			if math.IsNaN(minV) || math.IsNaN(maxV) || minV > maxV {
				return fmt.Errorf("float64 min/max invalid")
			}
			pos += 16
		case columnbatch.TypeBool:
			if pos+2 > len(entry) {
				return fmt.Errorf("bool minmax truncated")
			}
			if entry[pos] > 1 || entry[pos+1] > 1 || entry[pos] > entry[pos+1] {
				return fmt.Errorf("bool min/max invalid")
			}
			pos += 2
		case columnbatch.TypeBytes:
			if pos+2 > len(entry) {
				return fmt.Errorf("bytes min len truncated")
			}
			minLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2
			if minLen > ColumnarWideSkipMaxBoundBytes || pos+minLen+2 > len(entry) {
				return fmt.Errorf("bytes min bounds")
			}
			minB := entry[pos : pos+minLen]
			pos += minLen
			maxLen := int(binary.LittleEndian.Uint16(entry[pos : pos+2]))
			pos += 2
			if maxLen > ColumnarWideSkipMaxBoundBytes || pos+maxLen > len(entry) {
				return fmt.Errorf("bytes max bounds")
			}
			maxB := entry[pos : pos+maxLen]
			pos += maxLen
			if bytes.Compare(minB, maxB) > 0 {
				return fmt.Errorf("bytes min > max")
			}
		default:
			return fmt.Errorf("minmax unsupported for col type")
		}
	}
	if flags&wideSkipHasVTT1 != 0 {
		if colType != columnbatch.TypeBytes || pos+4 > len(entry) {
			return fmt.Errorf("vtt1 header bounds")
		}
		vttLen := uint64(binary.LittleEndian.Uint32(entry[pos : pos+4]))
		pos += 4
		if vttLen == 0 || vttLen != uint64(len(entry)-pos) {
			return fmt.Errorf("vtt1 length mismatch")
		}
		if _, err := DecodeTokenTrigramFilter(entry[pos : pos+int(vttLen)]); err != nil {
			return fmt.Errorf("vtt1 corrupt: %w", err)
		}
		pos += int(vttLen)
	}
	if pos != len(entry) {
		return fmt.Errorf("trailing col entry bytes")
	}
	return nil
}

// Raw returns the serialized WSK1 byte slice.
func (s WideBlockSkipView) Raw() []byte { return s.raw }

// Valid reports whether s holds validated WSK1 skip metadata.
func (s WideBlockSkipView) Valid() bool {
	return s.colCount > 0 && len(s.raw) >= columnarWideSkipHeaderBytes
}

// ColCount returns the number of columns described by s.
func (s WideBlockSkipView) ColCount() int { return s.colCount }

func (s WideBlockSkipView) colSlice(col int) ([]byte, bool) {
	if col < 0 || col >= s.colCount || len(s.raw) < columnarWideSkipHeaderBytes+s.colCount*4 {
		return nil, false
	}
	start := int(binary.LittleEndian.Uint32(s.raw[columnarWideSkipHeaderBytes+col*4:]))
	end := len(s.raw)
	if col+1 < s.colCount {
		end = int(binary.LittleEndian.Uint32(s.raw[columnarWideSkipHeaderBytes+(col+1)*4:]))
	}
	if start < 0 || end < start || end > len(s.raw) || end-start < 2 {
		return nil, false
	}
	return s.raw[start:end], true
}

// Int64Bounds returns the inline WSK1 min/max bounds and null flags for an
// int64/decimal column without allocating or touching overflow extents.
// When ok is false, callers must not drop or skip based on bounds.
func (s WideBlockSkipView) Int64Bounds(col int) (minV, maxV int64, hasNull, allNull, ok bool) {
	e, valid := s.colSlice(col)
	if !valid {
		return 0, 0, false, false, false
	}
	flags := e[1]
	allNull = flags&wideSkipAllNull != 0
	hasNull = allNull || flags&wideSkipHasNull != 0
	if allNull {
		return 0, 0, true, true, true
	}
	ct := columnbatch.ColType(e[0])
	if (ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal) || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return 0, 0, hasNull, false, false
	}
	minV = int64(binary.LittleEndian.Uint64(e[2:10]))
	maxV = int64(binary.LittleEndian.Uint64(e[10:18]))
	return minV, maxV, hasNull, false, true
}

// CanSkipInt64Range reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Guaranteed zero false positives and 0 allocs.
func (s WideBlockSkipView) CanSkipInt64Range(col int, lo, hi int64, hasLo, hasHi bool) bool {
	if hasLo && hasHi && lo > hi {
		return true
	}
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	ct := columnbatch.ColType(e[0])
	if (ct != columnbatch.TypeInt64 && ct != columnbatch.TypeDecimal) || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return false
	}
	minV := int64(binary.LittleEndian.Uint64(e[2:10]))
	maxV := int64(binary.LittleEndian.Uint64(e[10:18]))
	if hasLo && maxV < lo {
		return true
	}
	if hasHi && minV > hi {
		return true
	}
	return false
}

// CanSkipFloat64Range reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Guaranteed zero false positives and 0 allocs.
func (s WideBlockSkipView) CanSkipFloat64Range(col int, lo, hi float64, hasLo, hasHi bool) bool {
	if (hasLo && math.IsNaN(lo)) || (hasHi && math.IsNaN(hi)) {
		return false
	}
	if hasLo && hasHi && lo > hi {
		return true
	}
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeFloat64 || flags&wideSkipHasMinMax == 0 || len(e) < 18 {
		return false
	}
	minV := math.Float64frombits(binary.LittleEndian.Uint64(e[2:10]))
	maxV := math.Float64frombits(binary.LittleEndian.Uint64(e[10:18]))
	if hasLo && maxV < lo {
		return true
	}
	if hasHi && minV > hi {
		return true
	}
	return false
}

// CanSkipBoolEq reports whether col == target is provably absent from col.
func (s WideBlockSkipView) CanSkipBoolEq(col int, target bool) bool {
	e, ok := s.colSlice(col)
	if !ok {
		return false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBool || flags&wideSkipHasMinMax == 0 || len(e) < 4 {
		return false
	}
	minB, maxB := e[2], e[3]
	if target {
		return maxB == 0
	}
	return minB == 1
}

func (s WideBlockSkipView) bytesMinMax(col int) (minB, maxB []byte, maxTrunc bool, allNull bool, ok bool) {
	e, found := s.colSlice(col)
	if !found {
		return nil, nil, false, false, false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return nil, nil, false, true, true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBytes || flags&wideSkipHasMinMax == 0 || len(e) < 4 {
		return nil, nil, false, false, false
	}
	minLen := int(binary.LittleEndian.Uint16(e[2:4]))
	pos := 4
	if pos+minLen+2 > len(e) {
		return nil, nil, false, false, false
	}
	minB = e[pos : pos+minLen]
	pos += minLen
	maxLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
	pos += 2
	if pos+maxLen > len(e) {
		return nil, nil, false, false, false
	}
	maxB = e[pos : pos+maxLen]
	return minB, maxB, flags&wideSkipMaxTruncated != 0, false, true
}

// CanSkipBytesRange reports whether lo <= col <= hi is provably disjoint from
// every non-null value in col. Sound even when stored max is prefix-truncated.
func (s WideBlockSkipView) CanSkipBytesRange(col int, lo, hi []byte, hasLo, hasHi bool) bool {
	if hasLo && hasHi && bytes.Compare(lo, hi) > 0 {
		return true
	}
	minB, maxB, maxTrunc, allNull, ok := s.bytesMinMax(col)
	if !ok {
		return false
	}
	if allNull {
		return true
	}
	if hasHi && bytes.Compare(hi, minB) < 0 {
		return true
	}
	if hasLo {
		if !maxTrunc {
			if bytes.Compare(lo, maxB) > 0 {
				return true
			}
		} else {
			n := min(len(lo), len(maxB))
			if bytes.Compare(lo[:n], maxB) > 0 {
				return true
			}
		}
	}
	return false
}

// CanSkipBytesEq reports whether col == val is provably absent from col.
func (s WideBlockSkipView) CanSkipBytesEq(col int, val []byte) bool {
	return s.CanSkipBytesRange(col, val, val, true, true)
}

func (s WideBlockSkipView) vttView(col int) (VSK1TokenTrigramView, bool, bool) {
	e, ok := s.colSlice(col)
	if !ok {
		return VSK1TokenTrigramView{}, false, false
	}
	flags := e[1]
	if flags&wideSkipAllNull != 0 {
		return VSK1TokenTrigramView{}, true, true
	}
	if columnbatch.ColType(e[0]) != columnbatch.TypeBytes || flags&wideSkipHasVTT1 == 0 {
		return VSK1TokenTrigramView{}, false, false
	}
	pos := 2
	if flags&wideSkipHasMinMax != 0 {
		if pos+2 > len(e) {
			return VSK1TokenTrigramView{}, false, false
		}
		minLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
		pos += 2 + minLen
		if pos+2 > len(e) {
			return VSK1TokenTrigramView{}, false, false
		}
		maxLen := int(binary.LittleEndian.Uint16(e[pos : pos+2]))
		pos += 2 + maxLen
	}
	if pos+4 > len(e) {
		return VSK1TokenTrigramView{}, false, false
	}
	vttLen := int(binary.LittleEndian.Uint32(e[pos : pos+4]))
	pos += 4
	if vttLen <= 0 || pos+vttLen > len(e) {
		return VSK1TokenTrigramView{}, false, false
	}
	v, err := DecodeTokenTrigramFilter(e[pos : pos+vttLen])
	if err != nil {
		return VSK1TokenTrigramView{}, false, false
	}
	return v, false, true
}

// CanSkipLike reports whether SQL LIKE/ILIKE pattern is provably unmatched by
// every value in col using the embedded VTT1 Binary-Fuse3 token+trigram filter.
func (s WideBlockSkipView) CanSkipLike(col int, pattern []byte, caseInsensitive bool) bool {
	v, allNull, ok := s.vttView(col)
	if !ok {
		return false
	}
	if allNull {
		return true
	}
	return !TokenTrigramMayContainLike(v, pattern, caseInsensitive)
}

// CanSkipTokens reports whether the block provably cannot contain all given
// ASCII tokens using the embedded VTT1 Binary-Fuse3 token filter.
func (s WideBlockSkipView) CanSkipTokens(col int, tokens [][]byte) bool {
	v, allNull, ok := s.vttView(col)
	if !ok {
		return false
	}
	if allNull {
		return len(tokens) > 0
	}
	return !TokenTrigramMayContainTokens(v, tokens)
}

// HasVTT1 reports whether col carries an embedded VTT1 token+trigram filter.
func (s WideBlockSkipView) HasVTT1(col int) bool {
	_, _, ok := s.vttView(col)
	return ok
}

// BuildColumnarWideLeafInline seals a wide "VCSB" leaf 100% inline (zero
// overflow pages) if header + keyBlock + stripeData + skipMeta fits in
// CommonPrimaryLeafMaxExtentBytes (64 KiB). Returns (nil, false, nil) if it
// exceeds 64 KiB so the caller can spill via BuildColumnarWideLeafExternal.
func BuildColumnarWideLeafInline(
	dst []byte,
	header CommonPrimaryLeafHeader,
	keyBlock []byte,
	stripeData []byte,
	skipMeta []byte,
	rowCount, colCount int,
	builder *ColumnarWideLeafBuilder,
) ([]byte, bool, error) {
	if rowCount < 0 || rowCount > ColumnarWideLeafMaxRows || colCount <= 0 || colCount > columnbatch.MaxBatchCols {
		return nil, false, fmt.Errorf("%w: wide inline counts", ErrInvalidWrite)
	}
	if len(stripeData) > ColumnarWideMaxStripeBytes {
		return nil, false, fmt.Errorf("%w: wide stripe exceeds 4 MiB", ErrInvalidWrite)
	}
	totalPayload := uint64(columnarPrimaryHeaderBytes) + uint64(len(keyBlock)) + uint64(len(stripeData)) + uint64(len(skipMeta))
	if totalPayload > uint64(CommonPrimaryLeafMaxExtentBytes-PageHeaderSize-PageTrailerSize) {
		return nil, false, nil
	}
	n := int(totalPayload)
	var p []byte
	if builder != nil {
		if cap(builder.payload) < n {
			builder.payload = make([]byte, n)
		}
		p = builder.payload[:n]
	} else {
		p = make([]byte, n)
	}
	copy(p[0:4], columnarPrimaryMagic)
	p[4] = ColumnarPrimaryLeafVersion
	p[5] = columnarFlagWideSkip
	binary.LittleEndian.PutUint16(p[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(p[8:12], uint32(rowCount))
	binary.LittleEndian.PutUint32(p[12:16], uint32(len(keyBlock)))
	binary.LittleEndian.PutUint32(p[16:20], uint32(len(stripeData)))
	binary.LittleEndian.PutUint32(p[20:24], uint32(len(skipMeta)))
	off := columnarPrimaryHeaderBytes
	copy(p[off:], keyBlock)
	off += len(keyBlock)
	copy(p[off:], stripeData)
	off += len(stripeData)
	copy(p[off:], skipMeta)
	page, err := sealColumnarPayload(dst, header, p)
	if err != nil {
		return nil, false, err
	}
	return page, true, nil
}

// BuildColumnarWideLeafExternal seals a <= 64 KiB wide "VCSB" PagePrimaryLeaf
// whose stripe payload (and optionally keyBlock) resides in chained <= 64 KiB
// PageOverflow extents inside the same durable table file.
func BuildColumnarWideLeafExternal(
	dst []byte,
	header CommonPrimaryLeafHeader,
	rowCount, colCount int,
	inlineKeyBlock []byte,
	keysOverflow bool,
	firstKey, lastKey []byte,
	keyOverflowHead PageRef,
	keyBlockTotal uint32,
	inlineStripe []byte,
	stripeOverflow bool,
	stripeOverflowHead PageRef,
	stripeTotal uint32,
	skipMeta []byte,
	builder *ColumnarWideLeafBuilder,
) ([]byte, error) {
	if rowCount < 0 || rowCount > ColumnarWideLeafMaxRows || colCount <= 0 || colCount > columnbatch.MaxBatchCols {
		return nil, fmt.Errorf("%w: wide external counts", ErrInvalidWrite)
	}
	flags := columnarFlagWideSkip
	var keySectionLen int
	if keysOverflow {
		if keyOverflowHead == (PageRef{}) || keyOverflowHead.Kind != PageOverflow ||
			len(firstKey) == 0 || len(firstKey) > CommonPrimaryLeafMaxKeyBytes ||
			len(lastKey) == 0 || len(lastKey) > CommonPrimaryLeafMaxKeyBytes ||
			bytes.Compare(firstKey, lastKey) > 0 || keyBlockTotal == 0 {
			return nil, fmt.Errorf("%w: wide external key overflow metadata", ErrInvalidWrite)
		}
		flags |= columnarFlagKeysOverflow
		keySectionLen = columnarWideOverflowRefBytes + 2 + len(firstKey) + 2 + len(lastKey)
	} else {
		keySectionLen = len(inlineKeyBlock)
	}
	var stripeSectionLen int
	if stripeOverflow {
		if stripeOverflowHead == (PageRef{}) || stripeOverflowHead.Kind != PageOverflow ||
			stripeTotal == 0 || stripeTotal > ColumnarWideMaxStripeBytes {
			return nil, fmt.Errorf("%w: wide external stripe overflow metadata", ErrInvalidWrite)
		}
		flags |= columnarFlagStripeOverflow
		stripeSectionLen = columnarWideOverflowRefBytes
	} else {
		if len(inlineStripe) > ColumnarWideMaxStripeBytes {
			return nil, fmt.Errorf("%w: wide stripe exceeds 4 MiB", ErrInvalidWrite)
		}
		stripeSectionLen = len(inlineStripe)
	}

	totalPayload := uint64(columnarPrimaryHeaderBytes) + uint64(keySectionLen) + uint64(stripeSectionLen) + uint64(len(skipMeta))
	if totalPayload > uint64(CommonPrimaryLeafMaxExtentBytes-PageHeaderSize-PageTrailerSize) {
		return nil, ErrCommonPrimaryLeafFull
	}
	n := int(totalPayload)
	var p []byte
	if builder != nil {
		if cap(builder.payload) < n {
			builder.payload = make([]byte, n)
		}
		p = builder.payload[:n]
	} else {
		p = make([]byte, n)
	}
	copy(p[0:4], columnarPrimaryMagic)
	p[4] = ColumnarPrimaryLeafVersion
	p[5] = flags
	binary.LittleEndian.PutUint16(p[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(p[8:12], uint32(rowCount))
	binary.LittleEndian.PutUint32(p[12:16], uint32(keySectionLen))
	binary.LittleEndian.PutUint32(p[16:20], uint32(stripeSectionLen))
	binary.LittleEndian.PutUint32(p[20:24], uint32(len(skipMeta)))
	off := columnarPrimaryHeaderBytes
	if keysOverflow {
		encodePageRef(p[off:off+PageRefSize], keyOverflowHead)
		off += PageRefSize
		binary.LittleEndian.PutUint32(p[off:off+4], keyBlockTotal)
		off += 4
		binary.LittleEndian.PutUint16(p[off:off+2], uint16(len(firstKey)))
		off += 2
		copy(p[off:], firstKey)
		off += len(firstKey)
		binary.LittleEndian.PutUint16(p[off:off+2], uint16(len(lastKey)))
		off += 2
		copy(p[off:], lastKey)
		off += len(lastKey)
	} else {
		copy(p[off:], inlineKeyBlock)
		off += len(inlineKeyBlock)
	}
	if stripeOverflow {
		encodePageRef(p[off:off+PageRefSize], stripeOverflowHead)
		off += PageRefSize
		binary.LittleEndian.PutUint32(p[off:off+4], stripeTotal)
		off += 4
	} else {
		copy(p[off:], inlineStripe)
		off += len(inlineStripe)
	}
	copy(p[off:], skipMeta)
	return sealColumnarPayload(dst, header, p)
}

func openColumnarWideLeafPayload(
	payload []byte,
	pageHeader PageHeader,
	bucket BucketID,
	fullValidate bool,
) (ColumnarPrimaryLeafView, error) {
	corrupt := func(what string) (ColumnarPrimaryLeafView, error) {
		return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: wide columnar leaf %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	flags := payload[5]
	if flags&^columnarFlagKnown != 0 || flags&columnarFlagWideSkip == 0 {
		return corrupt("flags")
	}
	colCount := int(binary.LittleEndian.Uint16(payload[6:8]))
	rowCountU32 := binary.LittleEndian.Uint32(payload[8:12])
	keySecLenU32 := binary.LittleEndian.Uint32(payload[12:16])
	stripeSecLenU32 := binary.LittleEndian.Uint32(payload[16:20])
	skipLenU32 := binary.LittleEndian.Uint32(payload[20:24])
	if colCount <= 0 || colCount > columnbatch.MaxBatchCols || rowCountU32 > ColumnarWideLeafMaxRows {
		return corrupt("counts")
	}
	if uint64(columnarPrimaryHeaderBytes)+uint64(keySecLenU32)+uint64(stripeSecLenU32)+uint64(skipLenU32) != uint64(len(payload)) {
		return corrupt("section bounds")
	}
	rows := int(rowCountU32)
	off := columnarPrimaryHeaderBytes
	keySec := payload[off : off+int(keySecLenU32)]
	off += int(keySecLenU32)
	stripeSec := payload[off : off+int(stripeSecLenU32)]
	off += int(stripeSecLenU32)
	skipSec := payload[off : off+int(skipLenU32)]

	view := ColumnarPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID:    pageHeader.StoreID,
			Generation: pageHeader.Generation,
			Bucket:     bucket,
			PageSize:   pageHeader.PageSize,
		},
		flags:       flags,
		rows:        rows,
		cols:        colCount,
		skipSection: skipSec,
	}

	if flags&columnarFlagKeysOverflow != 0 {
		if len(keySec) < columnarWideOverflowRefBytes+4 {
			return corrupt("key overflow header truncated")
		}
		if !pageRefReservedZero(keySec[:PageRefSize]) {
			return corrupt("key overflow ref reserved bytes")
		}
		kRef := decodePageRef(keySec[:PageRefSize])
		kTotal := binary.LittleEndian.Uint32(keySec[PageRefSize : PageRefSize+4])
		if kRef == (PageRef{}) || kRef.Kind != PageOverflow || kTotal == 0 {
			return corrupt("key overflow ref invalid")
		}
		kpos := columnarWideOverflowRefBytes
		fkLen := int(binary.LittleEndian.Uint16(keySec[kpos : kpos+2]))
		kpos += 2
		if fkLen == 0 || fkLen > CommonPrimaryLeafMaxKeyBytes || kpos+fkLen+2 > len(keySec) {
			return corrupt("key overflow firstKey bounds")
		}
		fk := keySec[kpos : kpos+fkLen]
		kpos += fkLen
		lkLen := int(binary.LittleEndian.Uint16(keySec[kpos : kpos+2]))
		kpos += 2
		if lkLen == 0 || lkLen > CommonPrimaryLeafMaxKeyBytes || kpos+lkLen != len(keySec) {
			return corrupt("key overflow lastKey bounds")
		}
		lk := keySec[kpos : kpos+lkLen]
		if bytes.Compare(fk, lk) > 0 {
			return corrupt("key overflow firstKey > lastKey")
		}
		view.keyOverflowHead = kRef
		view.keyBlockTotal = kTotal
		view.extFirstKey = fk
		view.extLastKey = lk
	} else {
		view.keyBlock = keySec
		if rows == 0 && len(keySec) != 0 {
			return corrupt("non-empty key block for zero rows")
		}
		if rows > 0 {
			numRestarts := (rows + columnarKeyRestartInterval - 1) / columnarKeyRestartInterval
			if uint64(numRestarts)*4 > uint64(len(keySec)) {
				return corrupt("restart table bounds")
			}
		}
		if fullValidate {
			if err := validateColumnarKeyBlock(keySec, rows); err != nil {
				return corrupt(err.Error())
			}
		}
	}

	if flags&columnarFlagStripeOverflow != 0 {
		if len(stripeSec) != columnarWideOverflowRefBytes {
			return corrupt("stripe overflow header length")
		}
		if !pageRefReservedZero(stripeSec[:PageRefSize]) {
			return corrupt("stripe overflow ref reserved bytes")
		}
		sRef := decodePageRef(stripeSec[:PageRefSize])
		sTotal := binary.LittleEndian.Uint32(stripeSec[PageRefSize : PageRefSize+4])
		if sRef == (PageRef{}) || sRef.Kind != PageOverflow || sTotal == 0 || sTotal > ColumnarWideMaxStripeBytes {
			return corrupt("stripe overflow ref invalid")
		}
		view.stripeOverflowHead = sRef
		view.stripeTotal = sTotal
	} else {
		view.stripeData = stripeSec
		if fullValidate {
			sCols, sRows, err := columnbatch.ValidateWideStripe(stripeSec)
			if err != nil {
				return ColumnarPrimaryLeafView{}, fmt.Errorf("%w: wide stripe: %w", ErrCommonPrimaryLeafCorrupt, err)
			}
			if sCols != colCount || sRows != rows {
				return corrupt("stripe header count mismatch")
			}
		}
	}

	if fullValidate {
		if _, err := OpenWideBlockSkipView(skipSec, colCount); err != nil {
			return ColumnarPrimaryLeafView{}, err
		}
	} else if len(skipSec) < columnarWideSkipHeaderBytes || string(skipSec[0:4]) != ColumnarWideSkipMagic {
		return corrupt("skip magic")
	}
	return view, nil
}

// ColumnarWideLeafView is a zero-copy immutable view over a validated wide
// "VCSB" leaf (either inline or backed by chained <= 64 KiB PageOverflow extents).
type ColumnarWideLeafView struct {
	leaf ColumnarPrimaryLeafView
	skip WideBlockSkipView
}

// OpenColumnarWideLeafView validates and opens a wide (or legacy v1) "VCSB"
// primary leaf from raw page bytes with zero heap allocations.
func OpenColumnarWideLeafView(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (ColumnarWideLeafView, error) {
	v, err := OpenColumnarPrimaryLeaf(src, storeID, bucket, expected, selectingGeneration, bounds)
	if err != nil {
		return ColumnarWideLeafView{}, err
	}
	return wideViewFromLeaf(v)
}

// AdmittedCachedColumnarWideLeaf opens an already PageCache-admitted wide
// (or legacy v1) "VCSB" leaf with zero heap allocations.
func AdmittedCachedColumnarWideLeaf(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (ColumnarWideLeafView, bool) {
	v, ok := AdmittedCachedColumnarPrimaryLeaf(pageHeader, payload, storeID, bucket)
	if !ok {
		return ColumnarWideLeafView{}, false
	}
	wv, err := wideViewFromLeaf(v)
	if err != nil {
		return ColumnarWideLeafView{}, false
	}
	return wv, true
}

func wideViewFromLeaf(v ColumnarPrimaryLeafView) (ColumnarWideLeafView, error) {
	wv := ColumnarWideLeafView{leaf: v}
	if v.flags&columnarFlagWideSkip != 0 {
		// Reconstruct zero-copy view without re-hashing CRC when trusted.
		if len(v.skipSection) < columnarWideSkipHeaderBytes || string(v.skipSection[0:4]) != ColumnarWideSkipMagic {
			return ColumnarWideLeafView{}, ErrCommonPrimaryLeafCorrupt
		}
		colCount := int(binary.LittleEndian.Uint16(v.skipSection[6:8]))
		if colCount != v.cols {
			return ColumnarWideLeafView{}, ErrCommonPrimaryLeafCorrupt
		}
		wv.skip = WideBlockSkipView{raw: v.skipSection, colCount: colCount}
	}
	return wv, nil
}

// Leaf returns the underlying ColumnarPrimaryLeafView.
func (w ColumnarWideLeafView) Leaf() ColumnarPrimaryLeafView { return w.leaf }

// Header returns the leaf's CommonPrimaryLeafHeader.
func (w ColumnarWideLeafView) Header() CommonPrimaryLeafHeader { return w.leaf.header }

// Rows returns the number of rows in the block.
func (w ColumnarWideLeafView) Rows() int { return w.leaf.rows }

// Cols returns the number of columns in the block.
func (w ColumnarWideLeafView) Cols() int { return w.leaf.cols }

// IsWide reports whether this leaf carries the wide WSK1 skip trailer.
func (w ColumnarWideLeafView) IsWide() bool { return w.leaf.flags&columnarFlagWideSkip != 0 }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for legacy v1 leaves).
func (w ColumnarWideLeafView) SkipMeta() WideBlockSkipView { return w.skip }

// HasStripeOverflow reports whether the VCSB stripe is stored in PageOverflow extents.
func (w ColumnarWideLeafView) HasStripeOverflow() bool {
	return w.leaf.flags&columnarFlagStripeOverflow != 0
}

// HasKeysOverflow reports whether the keyBlock is stored in PageOverflow extents.
func (w ColumnarWideLeafView) HasKeysOverflow() bool {
	return w.leaf.flags&columnarFlagKeysOverflow != 0
}

// InlineStripe returns the zero-copy raw VCSB stripe slice when stored inline.
func (w ColumnarWideLeafView) InlineStripe() []byte { return w.leaf.stripeData }

// StripeOverflowHead returns the head PageRef of the stripe overflow chain.
func (w ColumnarWideLeafView) StripeOverflowHead() PageRef { return w.leaf.stripeOverflowHead }

// StripeTotalBytes returns the total byte length of the raw VCSB stripe.
func (w ColumnarWideLeafView) StripeTotalBytes() uint32 {
	if w.HasStripeOverflow() {
		return w.leaf.stripeTotal
	}
	return uint32(len(w.leaf.stripeData))
}

// KeyOverflowHead returns the head PageRef of the keyBlock overflow chain.
func (w ColumnarWideLeafView) KeyOverflowHead() PageRef { return w.leaf.keyOverflowHead }

// KeyBlockTotalBytes returns the total byte length of the encoded keyBlock.
func (w ColumnarWideLeafView) KeyBlockTotalBytes() uint32 {
	if w.HasKeysOverflow() {
		return w.leaf.keyBlockTotal
	}
	return uint32(len(w.leaf.keyBlock))
}

// FirstKey returns the block's minimum primary key (zero-copy).
func (w ColumnarWideLeafView) FirstKey() ([]byte, bool) { return w.leaf.FirstKey() }

// LastKey returns the block's maximum primary key (appended to dst when inline).
func (w ColumnarWideLeafView) LastKey(dst []byte) ([]byte, bool) {
	if w.HasKeysOverflow() {
		return append(dst, w.leaf.extLastKey...), len(w.leaf.extLastKey) > 0
	}
	if w.leaf.rows == 0 {
		return dst, false
	}
	return w.leaf.AppendKey(dst, w.leaf.rows-1)
}
