package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math"
	"sync"
	"sync/atomic"
)

const (
	vpt2DSMagic0 = 'V'
	vpt2DSMagic1 = '2'
	vpt2DSMagic2 = 'D'
	vpt2DSMagic3 = 'S'

	vpt2DSVersion          uint8 = 1
	vpt2DSHeaderLen              = 40
	vpt2DSTrailerLen             = 32
	vpt2DSDirEntryLen            = 28
	vpt2DSChunkCRCLen            = 4
	vpt2DSBWV1HdrLen             = 24
	vpt2DSDefaultLeafRows        = 8192
	vpt2DSMaxLeafRows            = 65536
	vpt2DSDefaultMaxMem          = 8 << 20 // 8 MiB
	vpt2DSDefaultRingDepth       = 2
	vpt2DSDefaultWorkers         = 2
	vpt2DSMaxDictBytes           = 64 << 10
	vpt2DSMaxFooterBytes         = 256 << 20

	vpt2DSFlagHasDict uint8 = 1 << 0

	vpt2DSChunkAllValid uint8 = 1 << 0
	vpt2DSChunkBWV1     uint8 = 1 << 1

	vpt2DSRowUndecided uint8 = 0
	vpt2DSRowMatch     uint8 = 1
	vpt2DSRowReject    uint8 = 2
)

var (
	// ErrVPT2DSCorrupt reports any trailer, footer, CRC32C, bounds, or invariant error.
	ErrVPT2DSCorrupt = errors.New("storeio: corrupt VPT2 streaming dataset")
	// ErrVPT2DSSchemaMismatch reports a schema hash mismatch on open.
	ErrVPT2DSSchemaMismatch = errors.New("storeio: VPT2 streaming dataset schema mismatch")
	// ErrVPT2DSInvalidInput reports invalid writer/scanner input arguments.
	ErrVPT2DSInvalidInput = errors.New("storeio: invalid VPT2 streaming dataset input")
	// ErrVPT2DSMemoryBudget reports that MaxMemoryBytes cannot fit a single scan slot.
	ErrVPT2DSMemoryBudget = errors.New("storeio: VPT2 streaming scan memory budget too small")

	vpt2DSCRCTable = crc32c.Table
)

// VPT2DatasetOptions configures a streaming VPT2DatasetWriter.
type VPT2DatasetOptions struct {
	LeafRows   int           // rows per leaf (default 8192, max 65536)
	Epsilon    uint32        // VLI2 PGM-Index error bound (default VLI2DefaultEpsilon)
	PreferBWV1 bool          // encode dense non-null non-PK int64 cols as bank-CRC'd BWV1
	TableDict  *VPKTableDict // optional shared FSST dictionary
	ZoneCols   []bool        // optional per-column zone-map toggle (nil = zone all int64/string cols)
}

// VPT2DatasetMeta summarizes a finalized VPT2Dataset file.
type VPT2DatasetMeta struct {
	TotalRows    uint64
	LeafCount    int
	ColCount     int
	LeafRows     int
	FileBytes    int64
	FooterBytes  int64
	VLI2Bytes    int
	DictBytes    int
	SchemaHash   uint64
	FooterCRC32C uint32
}

// MetadataBytesPerRow returns footer RAM overhead per logical row.
func (m VPT2DatasetMeta) MetadataBytesPerRow() float64 {
	if m.TotalRows == 0 {
		return 0
	}
	return float64(m.FooterBytes) / float64(m.TotalRows)
}

type vpt2DSLeafDir struct {
	minPK    int64
	maxPK    int64
	leafOff  uint64
	rowCount uint32
}

// VPT2DatasetWriter writes a V2DS streaming dataset leaf-by-leaf in bounded RAM.
// Only compact footer metadata (dir + chunk lengths + zone maps) is retained.
type VPT2DatasetWriter struct {
	w          io.Writer
	schema     VPK1Schema
	schemaHash uint64
	colCount   int
	leafRows   int
	epsilon    uint32
	preferBWV1 bool
	dict       *VPKTableDict
	dictBytes  []byte
	dictID     uint64
	zoneCols   []bool

	offset    uint64
	totalRows uint64
	hasPrevPK bool
	prevMaxPK int64
	closed    bool

	dir        []vpt2DSLeafDir
	minPKs     []int64
	chunkLens  []uint32
	chunkEncs  []uint8
	chunkFlags []uint8
	zoneFlags  []uint8
	zones      []byte

	chunkBuf  []byte
	nullBuf   []byte
	fsstBuf   []byte
	strOffBuf []byte
	zoneBuild LeafZoneBuilder
}

// NewVPT2DatasetWriter initializes a streaming VPT2Dataset writer over w.
// Column 0 must be a strictly ascending non-null VPK1Int64 primary key.
func NewVPT2DatasetWriter(w io.Writer, schema VPK1Schema, opts VPT2DatasetOptions) (*VPT2DatasetWriter, error) {
	colCount := len(schema.Cols)
	if w == nil || colCount == 0 || colCount > vpk1MaxCols {
		return nil, ErrVPT2DSInvalidInput
	}
	if schema.Cols[0].Kind != VPK1Int64 {
		return nil, ErrVPT2DSInvalidInput
	}
	leafRows := opts.LeafRows
	if leafRows <= 0 {
		leafRows = vpt2DSDefaultLeafRows
	}
	if leafRows > vpt2DSMaxLeafRows {
		return nil, ErrVPT2DSInvalidInput
	}
	eps := opts.Epsilon
	if eps == 0 {
		eps = VLI2DefaultEpsilon
	}
	if eps > VLI2MaxEpsilon {
		return nil, ErrVLI2InvalidEpsilon
	}
	if opts.ZoneCols != nil && len(opts.ZoneCols) != colCount {
		return nil, ErrVPT2DSInvalidInput
	}

	zoneCols := make([]bool, colCount)
	for i, c := range schema.Cols {
		if opts.ZoneCols != nil {
			zoneCols[i] = opts.ZoneCols[i] && (c.Kind == VPK1Int64 || c.Kind == VPK1String)
		} else {
			zoneCols[i] = c.Kind == VPK1Int64 || c.Kind == VPK1String
		}
	}

	var dictBytes []byte
	var dictID uint64
	if opts.TableDict != nil {
		dictBytes = opts.TableDict.MarshalAppend(nil)
		if len(dictBytes) > vpt2DSMaxDictBytes {
			return nil, ErrVPT2DSInvalidInput
		}
		dictID = opts.TableDict.ID()
	}

	return &VPT2DatasetWriter{
		w:          w,
		schema:     schema,
		schemaHash: schema.Hash(),
		colCount:   colCount,
		leafRows:   leafRows,
		epsilon:    eps,
		preferBWV1: opts.PreferBWV1,
		dict:       opts.TableDict,
		dictBytes:  dictBytes,
		dictID:     dictID,
		zoneCols:   zoneCols,
	}, nil
}

// AppendLeaf encodes and streams one leaf's columns directly to w.
func (dw *VPT2DatasetWriter) AppendLeaf(cols []VPK1ColumnInput) error {
	if dw.closed || len(cols) != dw.colCount {
		return ErrVPT2DSInvalidInput
	}
	rows, err := vpk1ColLen(dw.schema.Cols[0].Kind, &cols[0])
	if err != nil || rows == 0 || rows > dw.leafRows {
		return ErrVPT2DSInvalidInput
	}
	for i := range dw.colCount {
		n, cerr := vpk1ColLen(dw.schema.Cols[i].Kind, &cols[i])
		if cerr != nil || n != rows {
			return ErrVPT2DSInvalidInput
		}
		if cols[i].Valid != nil && len(cols[i].Valid) != rows {
			return ErrVPT2DSInvalidInput
		}
	}
	if cols[0].Valid != nil {
		for r := range rows {
			if !cols[0].Valid[r] {
				return ErrVPT2DSInvalidInput
			}
		}
	}
	if dw.hasPrevPK && cols[0].Ints[0] <= dw.prevMaxPK {
		return ErrVPT2DSInvalidInput
	}
	for r := 1; r < rows; r++ {
		if cols[0].Ints[r] <= cols[0].Ints[r-1] {
			return ErrVPT2DSInvalidInput
		}
	}

	leafOff := dw.offset
	minPK := cols[0].Ints[0]
	maxPK := cols[0].Ints[rows-1]

	for c := range dw.colCount {
		enc, flags, err := dw.encodeColumnChunk(c, &cols[c], rows)
		if err != nil {
			return err
		}
		if _, err := dw.w.Write(dw.chunkBuf); err != nil {
			return err
		}
		dw.offset += uint64(len(dw.chunkBuf))
		dw.chunkLens = append(dw.chunkLens, uint32(len(dw.chunkBuf)))
		dw.chunkEncs = append(dw.chunkEncs, enc)
		dw.chunkFlags = append(dw.chunkFlags, flags)
	}

	dw.dir = append(dw.dir, vpt2DSLeafDir{
		minPK:    minPK,
		maxPK:    maxPK,
		leafOff:  leafOff,
		rowCount: uint32(rows),
	})
	dw.minPKs = append(dw.minPKs, minPK)
	dw.hasPrevPK = true
	dw.prevMaxPK = maxPK
	dw.totalRows += uint64(rows)
	return nil
}

func (dw *VPT2DatasetWriter) encodeColumnChunk(colIdx int, in *VPK1ColumnInput, rows int) (enc, flags uint8, err error) {
	kind := dw.schema.Cols[colIdx].Kind
	allValid := true
	if in.Valid != nil {
		for r := range rows {
			if !in.Valid[r] {
				allValid = false
				break
			}
		}
	}
	if allValid {
		flags |= vpt2DSChunkAllValid
	}
	dw.chunkBuf = dw.chunkBuf[:0]
	dw.nullBuf = dw.nullBuf[:0]
	if !allValid {
		nBytes := (rows + 7) / 8
		dw.nullBuf = growZeroBytes(dw.nullBuf, nBytes)
		for r := range rows {
			if in.Valid[r] {
				dw.nullBuf[r>>3] |= 1 << (uint(r) & 7)
			}
		}
	}

	switch kind {
	case VPK1Int64:
		var zMin, zMax int64
		hasVal := false
		if dw.zoneCols[colIdx] {
			dw.zoneBuild.Reset(LeafZoneInt)
		}
		for r := range rows {
			if !allValid && !in.Valid[r] {
				if dw.zoneCols[colIdx] {
					dw.zoneBuild.AddNull()
				}
				continue
			}
			v := in.Ints[r]
			if dw.zoneCols[colIdx] {
				dw.zoneBuild.AddInt(v)
			}
			if !hasVal {
				hasVal = true
				zMin, zMax = v, v
			} else {
				if v < zMin {
					zMin = v
				}
				if v > zMax {
					zMax = v
				}
			}
		}
		if dw.zoneCols[colIdx] {
			var zf uint8
			dw.zones, zf = dw.zoneBuild.EncodeInto(dw.zones)
			dw.zoneFlags = append(dw.zoneFlags, zf)
		}

		// Constant or all-null int64: zero payload bytes.
		if !hasVal || zMin == zMax {
			enc = VPK1EncIntConst
			dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
			dw.chunkBuf = binary.LittleEndian.AppendUint64(dw.chunkBuf, uint64(zMin))
			if !allValid {
				dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
			}
			crc := crc32.Checksum(dw.chunkBuf, vpt2DSCRCTable)
			dw.chunkBuf = binary.LittleEndian.AppendUint32(dw.chunkBuf, crc)
			return enc, flags, nil
		}

		// BWV1 bank-CRC'd column for non-null non-PK int64 when preferred.
		if dw.preferBWV1 && colIdx != 0 && allValid {
			enc = VPK1EncIntBWV1
			flags |= vpt2DSChunkBWV1
			minKey := uint64(zMin) ^ (1 << 63)
			maxKey := uint64(zMax) ^ (1 << 63)
			firstDiff := bwv1FirstDiffBank(minKey, maxKey)
			stored := 8 - firstDiff
			total := vpt2DSBWV1HdrLen + stored*(rows+vpt2DSChunkCRCLen)
			dw.chunkBuf = growZeroBytes(dw.chunkBuf, total)
			hdr := dw.chunkBuf[:vpt2DSBWV1HdrLen]
			hdr[0] = enc
			hdr[1] = flags
			hdr[2] = uint8(firstDiff)
			hdr[3] = 0
			binary.LittleEndian.PutUint64(hdr[4:12], minKey)
			binary.LittleEndian.PutUint64(hdr[12:20], maxKey)
			binary.LittleEndian.PutUint32(hdr[20:24], uint32(rows))
			off := vpt2DSBWV1HdrLen
			for b := firstDiff; b < 8; b++ {
				shift := uint((7 - b) * 8)
				bank := dw.chunkBuf[off : off+rows]
				for r := range rows {
					k := uint64(in.Ints[r]) ^ (1 << 63)
					bank[r] = byte(k >> shift)
				}
				bcrc := crc32.Checksum(bank, vpt2DSCRCTable)
				binary.LittleEndian.PutUint32(dw.chunkBuf[off+rows:off+rows+vpt2DSChunkCRCLen], bcrc)
				off += rows + vpt2DSChunkCRCLen
			}
			return enc, flags, nil
		}

		// Delta packed int64 relative to zMin.
		span := uint64(zMax) - uint64(zMin)
		var width int
		switch {
		case span <= math.MaxUint8:
			enc, width = VPK1EncIntU8, 1
		case span <= math.MaxUint16:
			enc, width = VPK1EncIntU16, 2
		case span <= math.MaxUint32:
			enc, width = VPK1EncIntU32, 4
		default:
			enc, width = VPK1EncIntU64, 8
		}
		dw.chunkBuf = append(dw.chunkBuf, enc, flags, uint8(width*8), 0)
		dw.chunkBuf = binary.LittleEndian.AppendUint64(dw.chunkBuf, uint64(zMin))
		if !allValid {
			dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
		}
		basePos := len(dw.chunkBuf)
		dw.chunkBuf = appendZeroTail(dw.chunkBuf, rows*width+vpt2DSChunkCRCLen)
		dst := dw.chunkBuf[basePos : basePos+rows*width]
		baseU := uint64(zMin)
		switch width {
		case 1:
			for r := range rows {
				if allValid || in.Valid[r] {
					dst[r] = uint8(uint64(in.Ints[r]) - baseU)
				}
			}
		case 2:
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint16(dst[r*2:], uint16(uint64(in.Ints[r])-baseU))
				}
			}
		case 4:
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint32(dst[r*4:], uint32(uint64(in.Ints[r])-baseU))
				}
			}
		case 8:
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint64(dst[r*8:], uint64(in.Ints[r])-baseU)
				}
			}
		}
		crc := crc32.Checksum(dw.chunkBuf[:basePos+rows*width], vpt2DSCRCTable)
		binary.LittleEndian.PutUint32(dw.chunkBuf[basePos+rows*width:], crc)
		return enc, flags, nil

	case VPK1Float64:
		var firstBits uint64
		hasVal := false
		allEq := true
		for r := range rows {
			if !allValid && !in.Valid[r] {
				continue
			}
			b := math.Float64bits(in.Floats[r])
			if !hasVal {
				hasVal = true
				firstBits = b
			} else if b != firstBits {
				allEq = false
			}
		}
		if !hasVal || allEq {
			enc = VPK1EncFloatConst
			dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
			dw.chunkBuf = binary.LittleEndian.AppendUint64(dw.chunkBuf, firstBits)
			if !allValid {
				dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
			}
			crc := crc32.Checksum(dw.chunkBuf, vpt2DSCRCTable)
			dw.chunkBuf = binary.LittleEndian.AppendUint32(dw.chunkBuf, crc)
			return enc, flags, nil
		}
		enc = VPK1EncFloatRaw
		dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
		if !allValid {
			dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
		}
		basePos := len(dw.chunkBuf)
		dw.chunkBuf = appendZeroTail(dw.chunkBuf, rows*8+vpt2DSChunkCRCLen)
		dst := dw.chunkBuf[basePos : basePos+rows*8]
		for r := range rows {
			if allValid || in.Valid[r] {
				binary.LittleEndian.PutUint64(dst[r*8:], math.Float64bits(in.Floats[r]))
			}
		}
		crc := crc32.Checksum(dw.chunkBuf[:basePos+rows*8], vpt2DSCRCTable)
		binary.LittleEndian.PutUint32(dw.chunkBuf[basePos+rows*8:], crc)
		return enc, flags, nil

	case VPK1Bool:
		enc = VPK1EncBoolBitset
		nBytes := (rows + 7) / 8
		dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
		if !allValid {
			dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
		}
		basePos := len(dw.chunkBuf)
		dw.chunkBuf = appendZeroTail(dw.chunkBuf, nBytes+vpt2DSChunkCRCLen)
		dst := dw.chunkBuf[basePos : basePos+nBytes]
		for r := range rows {
			if (allValid || in.Valid[r]) && in.Bools[r] {
				dst[r>>3] |= 1 << (uint(r) & 7)
			}
		}
		crc := crc32.Checksum(dw.chunkBuf[:basePos+nBytes], vpt2DSCRCTable)
		binary.LittleEndian.PutUint32(dw.chunkBuf[basePos+nBytes:], crc)
		return enc, flags, nil

	case VPK1String:
		rawTotal := 0
		if dw.zoneCols[colIdx] {
			dw.zoneBuild.Reset(LeafZoneBytes)
		}
		for r := range rows {
			if !allValid && !in.Valid[r] {
				if dw.zoneCols[colIdx] {
					dw.zoneBuild.AddNull()
				}
				continue
			}
			s := in.Strings[r]
			rawTotal += len(s)
			if dw.zoneCols[colIdx] {
				dw.zoneBuild.AddBytes(s)
			}
		}
		if dw.zoneCols[colIdx] {
			var zf uint8
			dw.zones, zf = dw.zoneBuild.EncodeInto(dw.zones)
			dw.zoneFlags = append(dw.zoneFlags, zf)
		}

		// Try table-shared FSST if a dictionary is configured.
		useFSST := false
		if dw.dict != nil && rawTotal > 0 {
			dw.fsstBuf = dw.fsstBuf[:0]
			dw.strOffBuf = growZeroBytes(dw.strOffBuf[:0], (rows+1)*4)
			binary.LittleEndian.PutUint32(dw.strOffBuf[0:4], 0)
			for r := range rows {
				if allValid || in.Valid[r] {
					dw.fsstBuf = dw.dict.enc.encodeRow(dw.fsstBuf, in.Strings[r])
				}
				binary.LittleEndian.PutUint32(dw.strOffBuf[(r+1)*4:], uint32(len(dw.fsstBuf)))
			}
			if len(dw.fsstBuf) < rawTotal {
				useFSST = true
			}
		}
		if useFSST {
			enc = VPK1EncStrSharedFSST
			dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
			if !allValid {
				dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
			}
			dw.chunkBuf = binary.LittleEndian.AppendUint32(dw.chunkBuf, uint32(rawTotal))
			dw.chunkBuf = append(dw.chunkBuf, dw.strOffBuf...)
			dw.chunkBuf = append(dw.chunkBuf, dw.fsstBuf...)
			crc := crc32.Checksum(dw.chunkBuf, vpt2DSCRCTable)
			dw.chunkBuf = binary.LittleEndian.AppendUint32(dw.chunkBuf, crc)
			return enc, flags, nil
		}

		enc = VPK1EncStrRaw
		dw.chunkBuf = append(dw.chunkBuf, enc, flags, 0, 0)
		if !allValid {
			dw.chunkBuf = append(dw.chunkBuf, dw.nullBuf...)
		}
		offBase := len(dw.chunkBuf)
		dw.chunkBuf = appendZeroTail(dw.chunkBuf, (rows+1)*4+rawTotal+vpt2DSChunkCRCLen)
		offs := dw.chunkBuf[offBase : offBase+(rows+1)*4]
		data := dw.chunkBuf[offBase+(rows+1)*4 : offBase+(rows+1)*4+rawTotal]
		pos := 0
		binary.LittleEndian.PutUint32(offs[0:4], 0)
		for r := range rows {
			if allValid || in.Valid[r] {
				s := in.Strings[r]
				copy(data[pos:], s)
				pos += len(s)
			}
			binary.LittleEndian.PutUint32(offs[(r+1)*4:], uint32(pos))
		}
		endPos := offBase + (rows+1)*4 + rawTotal
		crc := crc32.Checksum(dw.chunkBuf[:endPos], vpt2DSCRCTable)
		binary.LittleEndian.PutUint32(dw.chunkBuf[endPos:], crc)
		return enc, flags, nil
	default:
		return 0, 0, ErrVPT2DSInvalidInput
	}
}

// Close builds the VLI2 index over leaf minPKs, writes the authenticated footer
// and 32-byte trailer, and returns dataset metadata.
func (dw *VPT2DatasetWriter) Close() (VPT2DatasetMeta, error) {
	if dw.closed {
		return VPT2DatasetMeta{}, ErrVPT2DSInvalidInput
	}
	dw.closed = true
	vli2Bytes, _, err := BuildVLI2Int64Into(nil, dw.minPKs, dw.epsilon)
	if err != nil {
		return VPT2DatasetMeta{}, err
	}
	var flags uint8
	if len(dw.dictBytes) > 0 {
		flags |= vpt2DSFlagHasDict
	}
	leafCount := len(dw.dir)
	zoneColCount := 0
	for _, z := range dw.zoneCols {
		if z {
			zoneColCount++
		}
	}

	footerLen := vpt2DSHeaderLen +
		dw.colCount*2 +
		4 + len(dw.dictBytes) +
		4 + len(vli2Bytes) +
		leafCount*vpt2DSDirEntryLen +
		leafCount*dw.colCount*4 +
		leafCount*dw.colCount*2 +
		leafCount*zoneColCount*(1+LeafZoneSize)
	if footerLen > vpt2DSMaxFooterBytes {
		return VPT2DatasetMeta{}, ErrVPT2DSInvalidInput
	}

	footer := make([]byte, footerLen)
	binary.LittleEndian.PutUint16(footer[0:2], uint16(dw.colCount))
	binary.LittleEndian.PutUint16(footer[2:4], 0)
	binary.LittleEndian.PutUint32(footer[4:8], uint32(leafCount))
	binary.LittleEndian.PutUint32(footer[8:12], uint32(dw.leafRows))
	binary.LittleEndian.PutUint32(footer[12:16], 0)
	binary.LittleEndian.PutUint64(footer[16:24], dw.totalRows)
	binary.LittleEndian.PutUint64(footer[24:32], dw.schemaHash)
	binary.LittleEndian.PutUint64(footer[32:40], dw.dictID)

	pos := vpt2DSHeaderLen
	for i := range dw.colCount {
		footer[pos] = uint8(dw.schema.Cols[i].Kind)
		pos++
	}
	for i := range dw.colCount {
		if dw.zoneCols[i] {
			footer[pos] = 1
		}
		pos++
	}
	binary.LittleEndian.PutUint32(footer[pos:pos+4], uint32(len(dw.dictBytes)))
	pos += 4
	copy(footer[pos:], dw.dictBytes)
	pos += len(dw.dictBytes)
	binary.LittleEndian.PutUint32(footer[pos:pos+4], uint32(len(vli2Bytes)))
	pos += 4
	copy(footer[pos:], vli2Bytes)
	pos += len(vli2Bytes)

	for _, dr := range dw.dir {
		binary.LittleEndian.PutUint64(footer[pos:pos+8], uint64(dr.minPK))
		binary.LittleEndian.PutUint64(footer[pos+8:pos+16], uint64(dr.maxPK))
		binary.LittleEndian.PutUint64(footer[pos+16:pos+24], dr.leafOff)
		binary.LittleEndian.PutUint32(footer[pos+24:pos+28], dr.rowCount)
		pos += vpt2DSDirEntryLen
	}
	for _, cl := range dw.chunkLens {
		binary.LittleEndian.PutUint32(footer[pos:pos+4], cl)
		pos += 4
	}
	copy(footer[pos:], dw.chunkEncs)
	pos += len(dw.chunkEncs)
	copy(footer[pos:], dw.chunkFlags)
	pos += len(dw.chunkFlags)
	copy(footer[pos:], dw.zoneFlags)
	pos += len(dw.zoneFlags)
	copy(footer[pos:], dw.zones)
	pos += len(dw.zones)

	footerOff := dw.offset
	footerCRC := crc32.Checksum(footer, vpt2DSCRCTable)
	if _, err := dw.w.Write(footer); err != nil {
		return VPT2DatasetMeta{}, err
	}
	var trailer [vpt2DSTrailerLen]byte
	binary.LittleEndian.PutUint64(trailer[0:8], footerOff)
	binary.LittleEndian.PutUint64(trailer[8:16], uint64(footerLen))
	binary.LittleEndian.PutUint32(trailer[16:20], footerCRC)
	trailer[20] = vpt2DSVersion
	trailer[21] = flags
	trailer[22], trailer[23] = 0, 0
	trailer[24], trailer[25], trailer[26], trailer[27] = vpt2DSMagic0, vpt2DSMagic1, vpt2DSMagic2, vpt2DSMagic3
	binary.LittleEndian.PutUint32(trailer[28:32], 0)
	if _, err := dw.w.Write(trailer[:]); err != nil {
		return VPT2DatasetMeta{}, err
	}

	fileBytes := int64(footerOff) + int64(footerLen) + vpt2DSTrailerLen
	return VPT2DatasetMeta{
		TotalRows:    dw.totalRows,
		LeafCount:    leafCount,
		ColCount:     dw.colCount,
		LeafRows:     dw.leafRows,
		FileBytes:    fileBytes,
		FooterBytes:  int64(footerLen) + vpt2DSTrailerLen,
		VLI2Bytes:    len(vli2Bytes),
		DictBytes:    len(dw.dictBytes),
		SchemaHash:   dw.schemaHash,
		FooterCRC32C: footerCRC,
	}, nil
}

// VPT2Dataset is an immutable out-of-core reader over io.ReaderAt.
// OpenVPT2Dataset loads ONLY the authenticated footer (VLI2 + leaf directory +
// chunk lengths + zone maps + optional VPKTableDict) in 2 ReadAt calls.
type VPT2Dataset struct {
	r           io.ReaderAt
	fileSize    int64
	footerOff   uint64
	footerBytes int64
	schemaHash  uint64
	colCount    int
	leafCount   int
	leafRows    int
	totalRows   uint64
	colKinds    []VPK1ColKind
	colZoneIdx  []int // -1 if column is not zoned, else 0..zoneColCount-1
	zoneCols    int
	dict        *VPKTableDict
	vli2        VLI2View
	vli2Raw     []byte
	dir         []vpt2DSLeafDir
	minPKs      []int64
	chunkLens   []uint32
	chunkOffs   []uint32 // relative offset within each leaf (derived at open, 0 B/row extra? wait: computed on the fly to save RAM!)
	chunkEncs   []uint8
	chunkFlags  []uint8
	zoneFlags   []uint8
	zones       []byte
}

// TotalRows returns total logical rows across all leaves.
func (d *VPT2Dataset) TotalRows() uint64 { return d.totalRows }

// LeafCount returns the number of leaves in the dataset.
func (d *VPT2Dataset) LeafCount() int { return d.leafCount }

// ColCount returns the column count.
func (d *VPT2Dataset) ColCount() int { return d.colCount }

// LeafRows returns the maximum rows per leaf.
func (d *VPT2Dataset) LeafRows() int { return d.leafRows }

// FileSize returns the dataset size in bytes.
func (d *VPT2Dataset) FileSize() int64 { return d.fileSize }

// MetadataBytes returns the exact footer bytes loaded on open.
func (d *VPT2Dataset) MetadataBytes() int64 { return d.footerBytes }

// MetadataBytesPerRow returns the footer RAM overhead per logical row.
func (d *VPT2Dataset) MetadataBytesPerRow() float64 {
	if d.totalRows == 0 {
		return 0
	}
	return float64(d.footerBytes) / float64(d.totalRows)
}

// SchemaHash returns the authenticated 64-bit schema hash.
func (d *VPT2Dataset) SchemaHash() uint64 { return d.schemaHash }

// VLI2 returns the embedded zero-copy PGM-Index view over leaf minPKs.
func (d *VPT2Dataset) VLI2() *VLI2View { return &d.vli2 }

// OpenVPT2Dataset opens an out-of-core VPT2Dataset from r using exactly 2 ReadAt calls.
func OpenVPT2Dataset(r io.ReaderAt, fileSize int64, expectedSchemaHash uint64) (*VPT2Dataset, error) {
	if r == nil || fileSize < vpt2DSTrailerLen {
		return nil, ErrVPT2DSCorrupt
	}
	var trailer [vpt2DSTrailerLen]byte
	if err := readAtExact(r, trailer[:], fileSize-vpt2DSTrailerLen); err != nil {
		return nil, ErrVPT2DSCorrupt
	}
	if trailer[24] != vpt2DSMagic0 || trailer[25] != vpt2DSMagic1 ||
		trailer[26] != vpt2DSMagic2 || trailer[27] != vpt2DSMagic3 {
		return nil, ErrVPT2DSCorrupt
	}
	if trailer[20] != vpt2DSVersion || trailer[21]&^vpt2DSFlagHasDict != 0 {
		return nil, ErrVPT2DSCorrupt
	}
	if trailer[22] != 0 || trailer[23] != 0 || binary.LittleEndian.Uint32(trailer[28:32]) != 0 {
		return nil, ErrVPT2DSCorrupt
	}
	footerOff := binary.LittleEndian.Uint64(trailer[0:8])
	footerLen := binary.LittleEndian.Uint64(trailer[8:16])
	wantCRC := binary.LittleEndian.Uint32(trailer[16:20])
	if footerLen < vpt2DSHeaderLen || footerLen > vpt2DSMaxFooterBytes {
		return nil, ErrVPT2DSCorrupt
	}
	if footerOff+footerLen+vpt2DSTrailerLen != uint64(fileSize) {
		return nil, ErrVPT2DSCorrupt
	}

	footer := make([]byte, int(footerLen))
	if err := readAtExact(r, footer, int64(footerOff)); err != nil {
		return nil, ErrVPT2DSCorrupt
	}
	if crc32.Checksum(footer, vpt2DSCRCTable) != wantCRC {
		return nil, ErrVPT2DSCorrupt
	}

	colCount := int(binary.LittleEndian.Uint16(footer[0:2]))
	leafCountU := binary.LittleEndian.Uint32(footer[4:8])
	leafRowsU := binary.LittleEndian.Uint32(footer[8:12])
	totalRows := binary.LittleEndian.Uint64(footer[16:24])
	schemaHash := binary.LittleEndian.Uint64(footer[24:32])
	dictID := binary.LittleEndian.Uint64(footer[32:40])
	if colCount <= 0 || colCount > vpk1MaxCols || leafRowsU == 0 || leafRowsU > vpt2DSMaxLeafRows {
		return nil, ErrVPT2DSCorrupt
	}
	if binary.LittleEndian.Uint16(footer[2:4]) != 0 || binary.LittleEndian.Uint32(footer[12:16]) != 0 {
		return nil, ErrVPT2DSCorrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return nil, ErrVPT2DSSchemaMismatch
	}
	leafCount := int(leafCountU)
	if (leafCount == 0 && totalRows != 0) || (leafCount > 0 && totalRows == 0) {
		return nil, ErrVPT2DSCorrupt
	}

	pos := vpt2DSHeaderLen
	if pos+colCount*2+4 > len(footer) {
		return nil, ErrVPT2DSCorrupt
	}
	colKinds := make([]VPK1ColKind, colCount)
	for i := range colCount {
		k := VPK1ColKind(footer[pos])
		if k != VPK1Int64 && k != VPK1Float64 && k != VPK1Bool && k != VPK1String {
			return nil, ErrVPT2DSCorrupt
		}
		colKinds[i] = k
		pos++
	}
	if colKinds[0] != VPK1Int64 {
		return nil, ErrVPT2DSCorrupt
	}
	colZoneIdx := make([]int, colCount)
	zoneColCount := 0
	for i := range colCount {
		z := footer[pos]
		pos++
		if z == 1 {
			if colKinds[i] != VPK1Int64 && colKinds[i] != VPK1String {
				return nil, ErrVPT2DSCorrupt
			}
			colZoneIdx[i] = zoneColCount
			zoneColCount++
		} else if z == 0 {
			colZoneIdx[i] = -1
		} else {
			return nil, ErrVPT2DSCorrupt
		}
	}

	dictLen := int(binary.LittleEndian.Uint32(footer[pos : pos+4]))
	pos += 4
	hasDict := trailer[21]&vpt2DSFlagHasDict != 0
	if (hasDict && (dictLen == 0 || dictLen > vpt2DSMaxDictBytes || dictID == 0)) ||
		(!hasDict && (dictLen != 0 || dictID != 0)) {
		return nil, ErrVPT2DSCorrupt
	}
	if pos+dictLen+4 > len(footer) {
		return nil, ErrVPT2DSCorrupt
	}
	var dict *VPKTableDict
	if hasDict {
		var err error
		dict, err = UnmarshalVPKTableDict(footer[pos : pos+dictLen])
		if err != nil || dict.ID() != dictID {
			return nil, ErrVPT2DSCorrupt
		}
		pos += dictLen
	}

	vli2Len := int(binary.LittleEndian.Uint32(footer[pos : pos+4]))
	pos += 4
	if pos+vli2Len > len(footer) {
		return nil, ErrVPT2DSCorrupt
	}
	vli2Raw := make([]byte, vli2Len)
	copy(vli2Raw, footer[pos:pos+vli2Len])
	pos += vli2Len
	vli2View, err := OpenVLI2View(vli2Raw)
	if err != nil || vli2View.Len() != uint64(leafCount) {
		return nil, ErrVPT2DSCorrupt
	}

	needRest := uint64(leafCount)*uint64(vpt2DSDirEntryLen) +
		uint64(leafCount)*uint64(colCount)*4 +
		uint64(leafCount)*uint64(colCount)*2 +
		uint64(leafCount)*uint64(zoneColCount)*uint64(1+LeafZoneSize)
	if uint64(len(footer)-pos) != needRest {
		return nil, ErrVPT2DSCorrupt
	}

	dir := make([]vpt2DSLeafDir, leafCount)
	minPKs := make([]int64, leafCount)
	var sumRows uint64
	for i := range leafCount {
		mn := int64(binary.LittleEndian.Uint64(footer[pos : pos+8]))
		mx := int64(binary.LittleEndian.Uint64(footer[pos+8 : pos+16]))
		lOff := binary.LittleEndian.Uint64(footer[pos+16 : pos+24])
		rc := binary.LittleEndian.Uint32(footer[pos+24 : pos+28])
		pos += vpt2DSDirEntryLen
		if mn > mx || rc == 0 || rc > leafRowsU || lOff > footerOff {
			return nil, ErrVPT2DSCorrupt
		}
		if i > 0 && mn <= dir[i-1].maxPK {
			return nil, ErrVPT2DSCorrupt
		}
		dir[i] = vpt2DSLeafDir{minPK: mn, maxPK: mx, leafOff: lOff, rowCount: rc}
		minPKs[i] = mn
		sumRows += uint64(rc)
	}
	if sumRows != totalRows {
		return nil, ErrVPT2DSCorrupt
	}

	totalChunks := leafCount * colCount
	chunkLens := make([]uint32, totalChunks)
	for i := range totalChunks {
		chunkLens[i] = binary.LittleEndian.Uint32(footer[pos : pos+4])
		pos += 4
	}
	for l := range leafCount {
		var leafEnd uint64 = dir[l].leafOff
		base := l * colCount
		for c := range colCount {
			cl := uint64(chunkLens[base+c])
			if cl < vpt2DSChunkCRCLen+4 || leafEnd+cl > footerOff {
				return nil, ErrVPT2DSCorrupt
			}
			leafEnd += cl
		}
		if l+1 < leafCount && leafEnd > dir[l+1].leafOff {
			return nil, ErrVPT2DSCorrupt
		}
	}

	chunkEncs := make([]uint8, totalChunks)
	copy(chunkEncs, footer[pos:pos+totalChunks])
	pos += totalChunks
	chunkFlags := make([]uint8, totalChunks)
	copy(chunkFlags, footer[pos:pos+totalChunks])
	pos += totalChunks
	totalZones := leafCount * zoneColCount
	zoneFlags := make([]uint8, totalZones)
	copy(zoneFlags, footer[pos:pos+totalZones])
	pos += totalZones
	zones := make([]byte, totalZones*LeafZoneSize)
	copy(zones, footer[pos:pos+len(zones)])

	// Validate zone maps fail-closed.
	for l := range leafCount {
		for c := range colCount {
			zi := colZoneIdx[c]
			if zi < 0 {
				continue
			}
			idx := l*zoneColCount + zi
			kind := LeafZoneInt
			if colKinds[c] == VPK1String {
				kind = LeafZoneBytes
			}
			if _, ok := DecodeLeafZone(zones[idx*LeafZoneSize:(idx+1)*LeafZoneSize], kind, zoneFlags[idx]); !ok {
				return nil, ErrVPT2DSCorrupt
			}
		}
	}

	return &VPT2Dataset{
		r:           r,
		fileSize:    fileSize,
		footerOff:   footerOff,
		footerBytes: int64(footerLen) + vpt2DSTrailerLen,
		schemaHash:  schemaHash,
		colCount:    colCount,
		leafCount:   leafCount,
		leafRows:    int(leafRowsU),
		totalRows:   totalRows,
		colKinds:    colKinds,
		colZoneIdx:  colZoneIdx,
		zoneCols:    zoneColCount,
		dict:        dict,
		vli2:        vli2View,
		vli2Raw:     vli2Raw,
		dir:         dir,
		minPKs:      minPKs,
		chunkLens:   chunkLens,
		chunkEncs:   chunkEncs,
		chunkFlags:  chunkFlags,
		zoneFlags:   zoneFlags,
		zones:       zones,
	}, nil
}

func readAtExact(r io.ReaderAt, dst []byte, off int64) error {
	if len(dst) == 0 {
		return nil
	}
	n, err := r.ReadAt(dst, off)
	if err != nil && err != io.EOF {
		return err
	}
	if n != len(dst) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// leafZone returns the decoded LeafZone for (leaf, col) if present.
func (d *VPT2Dataset) leafZone(leaf, col int) (LeafZone, bool) {
	zi := d.colZoneIdx[col]
	if zi < 0 {
		return LeafZone{}, false
	}
	idx := leaf*d.zoneCols + zi
	kind := LeafZoneInt
	if d.colKinds[col] == VPK1String {
		kind = LeafZoneBytes
	}
	return DecodeLeafZone(d.zones[idx*LeafZoneSize:(idx+1)*LeafZoneSize], kind, d.zoneFlags[idx])
}

// chunkSpan returns the absolute byte [offset, length) for chunk (leaf, col).
func (d *VPT2Dataset) chunkSpan(leaf, col int) (off uint64, length uint32) {
	base := leaf * d.colCount
	off = d.dir[leaf].leafOff
	for i := range col {
		off += uint64(d.chunkLens[base+i])
	}
	return off, d.chunkLens[base+col]
}

// VPT2PredKind selects a zone-map / BWV1 pushdown predicate for Scan.
type VPT2PredKind uint8

const (
	VPT2PredNone VPT2PredKind = iota
	VPT2PredIntEq
	VPT2PredIntRange
	VPT2PredIntOrder
	VPT2PredBWV1
)

// VPT2Pred describes a single pushdown predicate evaluated before I/O (zone map)
// and/or bank-by-bank via BWV1 early stopping.
type VPT2Pred struct {
	Kind    VPT2PredKind
	Col     int
	Op      BWV1Op
	Lo      int64
	Hi      int64
	OrderOp UnifiedIntegerOrder
}

// VPT2ScanOptions configures bounded out-of-core scanning.
type VPT2ScanOptions struct {
	ProjectedCols   []int            // columns to materialize (nil = all columns)
	Pred            VPT2Pred         // optional zone-map + BWV1 pushdown predicate
	HasPKRange      bool             // enable VLI2 PGM-Index leaf skipping
	MinPK           int64            // inclusive PK lower bound when HasPKRange
	MaxPK           int64            // inclusive PK upper bound when HasPKRange
	MaxMemoryBytes  int              // strict cap on ring buffer memory (default 8 MiB)
	RingDepth       int              // prefetch ring slots (default 2)
	PrefetchWorkers int              // parallel ReadAt workers (default 2; 1 = synchronous)
	Scratch         *VPT2ScanScratch // optional caller-owned scratch for zero-alloc sync scan
}

// VPT2ScanStats records exact I/O, pruning, and memory telemetry for a Scan.
type VPT2ScanStats struct {
	TotalLeaves      int
	LeavesScanned    int
	LeavesPrunedVLI2 int
	LeavesPrunedZone int
	LeavesPrunedBWV1 int
	LogicalRows      uint64
	RowsDecoded      uint64
	RowsMatched      uint64
	TotalFileBytes   int64
	BytesRead        int64
	ReadAtCalls      int64
	BWV1BanksRead    int64
	BWV1BanksSkipped int64
	PeakBufferBytes  int
}

// IOSkipRatio returns the fraction of dataset file bytes NOT read by ReadAt.
func (s VPT2ScanStats) IOSkipRatio() float64 {
	if s.TotalFileBytes <= 0 {
		return 0
	}
	r := 1.0 - float64(s.BytesRead)/float64(s.TotalFileBytes)
	if r < 0 {
		return 0
	}
	return r
}

// VPT2DecodedColumn holds reusable, zero-alloc decoded buffers for one column.
type VPT2DecodedColumn struct {
	Col      int
	Kind     VPK1ColKind
	Valid    []bool
	AllValid bool
	Ints     []int64
	Floats   []float64
	Bools    []bool
	StrOffs  []uint32
	StrData  []byte
}

// StringAt returns the zero-copy string slice for row r inside a decoded string column.
func (c *VPT2DecodedColumn) StringAt(r int) []byte {
	return c.StrData[c.StrOffs[r]:c.StrOffs[r+1]]
}

// VPT2LeafBatch is passed to the Scan callback for each surviving leaf.
// Slices remain valid only until the callback returns.
type VPT2LeafBatch struct {
	LeafIdx     int
	Rows        int
	AllMatch    bool     // true when every row in [0, Rows) matched Pred
	MatchedRows []uint32 // sorted matching row indices when !AllMatch && pred active
	Cols        []VPT2DecodedColumn
}

// VPT2ScanScratch holds reusable pointer-free buffers for one scan slot.
type VPT2ScanScratch struct {
	batch      VPT2LeafBatch
	rawBuf     []byte
	bankBuf    []byte
	bwv1Hdr    [vpt2DSBWV1HdrLen]byte
	rowState   []uint8
	matched    []uint32
	cols       []VPT2DecodedColumn
	colByIndex []int
	projCols   []int
	normProj   []int
	seenCols   []bool
	ranges     []vpt2ReadRange
	allocBytes int
}

type vpt2ReadRange struct {
	startOff uint64
	endOff   uint64
	firstCol int // index into projCols
	lastCol  int // inclusive index into projCols
	bufOff   int
}

func (sc *VPT2ScanScratch) ensureBuf(b []byte, need int) []byte {
	if cap(b) < need {
		sc.allocBytes += need - cap(b)
		return make([]byte, need)
	}
	return b[:need]
}

func (sc *VPT2ScanScratch) prepareCols(d *VPT2Dataset, projCols []int, leafRows int) {
	if len(sc.colByIndex) != d.colCount {
		sc.colByIndex = make([]int, d.colCount)
	}
	for i := range sc.colByIndex {
		sc.colByIndex[i] = -1
	}
	if cap(sc.projCols) < len(projCols) {
		sc.projCols = make([]int, len(projCols))
	} else {
		sc.projCols = sc.projCols[:len(projCols)]
	}
	copy(sc.projCols, projCols)
	if cap(sc.cols) < len(projCols) {
		sc.cols = make([]VPT2DecodedColumn, len(projCols))
	} else {
		sc.cols = sc.cols[:len(projCols)]
	}
	for i, c := range projCols {
		sc.colByIndex[c] = i
		dc := &sc.cols[i]
		dc.Col = c
		dc.Kind = d.colKinds[c]
		if cap(dc.Valid) < leafRows {
			sc.allocBytes += leafRows - cap(dc.Valid)
			dc.Valid = make([]bool, leafRows)
		}
		switch dc.Kind {
		case VPK1Int64:
			if cap(dc.Ints) < leafRows {
				sc.allocBytes += (leafRows - cap(dc.Ints)) * 8
				dc.Ints = make([]int64, leafRows)
			}
		case VPK1Float64:
			if cap(dc.Floats) < leafRows {
				sc.allocBytes += (leafRows - cap(dc.Floats)) * 8
				dc.Floats = make([]float64, leafRows)
			}
		case VPK1Bool:
			if cap(dc.Bools) < leafRows {
				sc.allocBytes += leafRows - cap(dc.Bools)
				dc.Bools = make([]bool, leafRows)
			}
		case VPK1String:
			if cap(dc.StrOffs) < leafRows+1 {
				sc.allocBytes += (leafRows + 1 - cap(dc.StrOffs)) * 4
				dc.StrOffs = make([]uint32, leafRows+1)
			}
		}
	}
	if cap(sc.rowState) < leafRows {
		sc.allocBytes += leafRows - cap(sc.rowState)
		sc.rowState = make([]uint8, leafRows)
	}
	if cap(sc.matched) < leafRows {
		sc.allocBytes += (leafRows - cap(sc.matched)) * 4
		sc.matched = make([]uint32, leafRows)
	}
}

func (sc *VPT2ScanScratch) trackedBytes() int {
	total := cap(sc.rawBuf) + cap(sc.bankBuf) + cap(sc.rowState) + cap(sc.matched)*4
	for i := range sc.cols {
		c := &sc.cols[i]
		total += cap(c.Valid) + cap(c.Ints)*8 + cap(c.Floats)*8 + cap(c.Bools) + cap(c.StrOffs)*4 + cap(c.StrData)
	}
	return total
}

func (d *VPT2Dataset) leafMayMatch(leaf int, pred VPT2Pred) bool {
	if pred.Kind == VPT2PredNone {
		return true
	}
	z, ok := d.leafZone(leaf, pred.Col)
	if !ok {
		return true
	}
	switch pred.Kind {
	case VPT2PredIntEq:
		return z.MayMatchIntEq(pred.Lo)
	case VPT2PredIntRange:
		return z.MayMatchIntRange(pred.Lo, pred.Hi, true, true)
	case VPT2PredIntOrder:
		return z.MayMatchIntOrder(pred.OrderOp, pred.Lo)
	case VPT2PredBWV1:
		switch pred.Op {
		case BWV1OpEq:
			return z.MayMatchIntEq(pred.Lo)
		case BWV1OpGT:
			return z.MayMatchIntOrder(UnifiedIntegerGreater, pred.Lo)
		case BWV1OpGE:
			return z.MayMatchIntOrder(UnifiedIntegerGreaterEqual, pred.Lo)
		case BWV1OpLT:
			return z.MayMatchIntOrder(UnifiedIntegerLess, pred.Lo)
		case BWV1OpLE:
			return z.MayMatchIntOrder(UnifiedIntegerLessEqual, pred.Lo)
		case BWV1OpBetween:
			return z.MayMatchIntRange(pred.Lo, pred.Hi, true, true)
		}
	}
	return true
}

func (d *VPT2Dataset) pkLeafWindow(minPK, maxPK int64) (first, last int) {
	if d.leafCount == 0 || minPK > maxPK {
		return 0, -1
	}
	// Use embedded VLI2 PGM-Index to locate the first leaf whose maxPK >= minPK
	// and last leaf whose minPK <= maxPK.
	lo := d.vli2.LowerBoundInt64(d.minPKs, minPK)
	if lo > 0 && d.dir[lo-1].maxPK >= minPK {
		first = lo - 1
	} else {
		first = lo
	}
	hi := d.vli2.LowerBoundInt64(d.minPKs, maxPK)
	if hi < d.leafCount && d.dir[hi].minPK <= maxPK {
		last = hi
	} else {
		last = hi - 1
	}
	if first < 0 {
		first = 0
	}
	if last >= d.leafCount {
		last = d.leafCount - 1
	}
	return first, last
}

// evalBWV1EarlyStop reads ONLY the 24-byte BWV1 chunk header and then one
// CRC32C-authenticated MSB bank at a time, stopping immediately when all rows
// are decided. Returns (allMatch, matchCount, banksRead, banksSkipped, bytesRead, readCalls, err).
func (d *VPT2Dataset) evalBWV1EarlyStop(
	leaf, col int,
	op BWV1Op,
	lo, hi int64,
	sc *VPT2ScanScratch,
) (allMatch bool, matchCount int, banksRead, banksSkipped, bytesRead, readCalls int64, err error) {
	chunkOff, chunkLen := d.chunkSpan(leaf, col)
	if chunkLen < vpt2DSBWV1HdrLen {
		return false, 0, 0, 0, 0, 0, ErrVPT2DSCorrupt
	}
	if err = readAtExact(d.r, sc.bwv1Hdr[:], int64(chunkOff)); err != nil {
		return false, 0, 0, 0, 0, 0, ErrVPT2DSCorrupt
	}
	bytesRead += vpt2DSBWV1HdrLen
	readCalls++
	hdr := sc.bwv1Hdr[:]
	if hdr[0] != VPK1EncIntBWV1 || hdr[1]&vpt2DSChunkBWV1 == 0 || hdr[3] != 0 {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}
	firstDiff := int(hdr[2])
	minKey := binary.LittleEndian.Uint64(hdr[4:12])
	maxKey := binary.LittleEndian.Uint64(hdr[12:20])
	count := int(binary.LittleEndian.Uint32(hdr[20:24]))
	rows := int(d.dir[leaf].rowCount)
	if firstDiff > 8 || minKey > maxKey || count != rows {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}
	stored := 8 - firstDiff
	if uint64(vpt2DSBWV1HdrLen)+uint64(stored)*uint64(rows+vpt2DSChunkCRCLen) != uint64(chunkLen) {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}

	colView := BWV1Column{count: count, signed: true, firstDiff: firstDiff, minKey: minKey, maxKey: maxKey}
	loK := uint64(lo) ^ (1 << 63)
	hiK := uint64(hi) ^ (1 << 63)
	switch colView.zoneCheck(op, loK, hiK) {
	case -1:
		return false, 0, 0, int64(stored), bytesRead, readCalls, nil
	case 1:
		return true, rows, 0, int64(stored), bytesRead, readCalls, nil
	}

	loB := bwv1KeyBytes(loK)
	hiB := bwv1KeyBytes(hiK)
	state := sc.rowState[:rows]
	clear(state)
	undecided := rows
	matched := 0
	bankNeed := rows + vpt2DSChunkCRCLen
	sc.bankBuf = sc.ensureBuf(sc.bankBuf, bankNeed)

	for b := firstDiff; b < 8 && undecided > 0; b++ {
		bankOff := chunkOff + uint64(vpt2DSBWV1HdrLen) + uint64(b-firstDiff)*uint64(bankNeed)
		if err = readAtExact(d.r, sc.bankBuf[:bankNeed], int64(bankOff)); err != nil {
			return false, 0, banksRead, int64(8 - b), bytesRead, readCalls, ErrVPT2DSCorrupt
		}
		bytesRead += int64(bankNeed)
		readCalls++
		banksRead++
		bank := sc.bankBuf[:rows]
		wantCRC := binary.LittleEndian.Uint32(sc.bankBuf[rows:bankNeed])
		if crc32.Checksum(bank, vpt2DSCRCTable) != wantCRC {
			return false, 0, banksRead, int64(8 - 1 - b), bytesRead, readCalls, ErrVPT2DSCorrupt
		}
		isLast := b == 7
		lb := loB[b]
		hb := hiB[b]
		switch op {
		case BWV1OpEq:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				if bank[r] != lb {
					state[r] = vpt2DSRowReject
					undecided--
				} else if isLast {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				}
			}
		case BWV1OpGT:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v > lb {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v < lb || isLast {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpGE:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v > lb || (isLast && v == lb) {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v < lb {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpLT:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v < lb {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v > lb || isLast {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpLE:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v < lb || (isLast && v == lb) {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v > lb {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpBetween:
			// Exact two-state tracking requires lo/hi equality refinement; fall back
			// cleanly by reading remaining banks and marking exact match.
			if b == firstDiff {
				// Use simple exact check only on full bank slice? Better: track lo/hi
				// directly using compact flags in state (bit2=loTight, bit3=hiTight).
				const (
					undecidedLo = 1 << 2
					undecidedHi = 1 << 3
				)
				for r := range rows {
					v := bank[r]
					if v < lb || v > hb {
						state[r] = vpt2DSRowReject
						undecided--
					} else {
						lt := v == lb
						ht := v == hb
						if (!lt && !ht) || isLast {
							state[r] = vpt2DSRowMatch
							undecided--
							matched++
						} else {
							st := uint8(0)
							if lt {
								st |= undecidedLo
							}
							if ht {
								st |= undecidedHi
							}
							state[r] = st | 0x80 // marker for active between-state
						}
					}
				}
			} else {
				const (
					undecidedLo = 1 << 2
					undecidedHi = 1 << 3
				)
				for r := range rows {
					st := state[r]
					if st&0x80 == 0 {
						continue
					}
					v := bank[r]
					lt := st&undecidedLo != 0
					ht := st&undecidedHi != 0
					if (lt && v < lb) || (ht && v > hb) {
						state[r] = vpt2DSRowReject
						undecided--
						continue
					}
					nlt := lt && v == lb
					nht := ht && v == hb
					if (!nlt && !nht) || isLast {
						state[r] = vpt2DSRowMatch
						undecided--
						matched++
					} else {
						ns := uint8(0x80)
						if nlt {
							ns |= undecidedLo
						}
						if nht {
							ns |= undecidedHi
						}
						state[r] = ns
					}
				}
			}
		}
	}
	banksSkipped = int64(stored) - banksRead
	if banksSkipped < 0 {
		banksSkipped = 0
	}
	if matched > 0 && matched < rows {
		out := sc.matched[:0]
		for r := range rows {
			if state[r] == vpt2DSRowMatch {
				out = append(out, uint32(r))
			}
		}
		sc.matched = out
	}
	return matched == rows, matched, banksRead, banksSkipped, bytesRead, readCalls, nil
}

// ScanLeafInto reads and CRC32C-validates ONLY the projected columns for one
// leaf into sc, evaluating any BWV1 pushdown predicate bank-by-bank first.
// Executes with 0 B/op, 0 allocs/op warm when sc is reused.
func (d *VPT2Dataset) ScanLeafInto(
	leaf int,
	projCols []int,
	pred VPT2Pred,
	sc *VPT2ScanScratch,
) (batch VPT2LeafBatch, prunedBWV1 bool, bytesRead, readCalls, banksRead, banksSkipped int64, err error) {
	if leaf < 0 || leaf >= d.leafCount || sc == nil {
		return batch, false, 0, 0, 0, 0, ErrVPT2DSInvalidInput
	}
	rows := int(d.dir[leaf].rowCount)
	sc.prepareCols(d, projCols, d.leafRows)

	allMatch := true
	hasPred := pred.Kind != VPT2PredNone
	if hasPred && pred.Kind == VPT2PredBWV1 &&
		d.chunkFlags[leaf*d.colCount+pred.Col]&vpt2DSChunkBWV1 != 0 {
		var mc int
		allMatch, mc, banksRead, banksSkipped, bytesRead, readCalls, err = d.evalBWV1EarlyStop(leaf, pred.Col, pred.Op, pred.Lo, pred.Hi, sc)
		if err != nil {
			return batch, false, bytesRead, readCalls, banksRead, banksSkipped, err
		}
		if mc == 0 {
			return batch, true, bytesRead, readCalls, banksRead, banksSkipped, nil
		}
		hasPred = !allMatch
	}

	// Build coalesced contiguous byte ranges for strictly projected columns.
	ranges := sc.ranges[:0]
	totalBuf := 0
	base := leaf * d.colCount
	var curOff uint64 = d.dir[leaf].leafOff
	colCursor := 0
	for i, c := range projCols {
		for colCursor < c {
			curOff += uint64(d.chunkLens[base+colCursor])
			colCursor++
		}
		cLen := uint64(d.chunkLens[base+c])
		if len(ranges) > 0 && curOff == ranges[len(ranges)-1].endOff {
			ranges[len(ranges)-1].endOff = curOff + cLen
			ranges[len(ranges)-1].lastCol = i
		} else {
			ranges = append(ranges, vpt2ReadRange{
				startOff: curOff,
				endOff:   curOff + cLen,
				firstCol: i,
				lastCol:  i,
				bufOff:   totalBuf,
			})
		}
		totalBuf += int(cLen)
		curOff += cLen
		colCursor = c + 1
	}
	sc.ranges = ranges

	if totalBuf > 0 {
		sc.rawBuf = sc.ensureBuf(sc.rawBuf, totalBuf)
		for i := range ranges {
			rg := &ranges[i]
			rLen := int(rg.endOff - rg.startOff)
			if err = readAtExact(d.r, sc.rawBuf[rg.bufOff:rg.bufOff+rLen], int64(rg.startOff)); err != nil {
				return batch, false, bytesRead, readCalls, banksRead, banksSkipped, ErrVPT2DSCorrupt
			}
			bytesRead += int64(rLen)
			readCalls++
		}
		// Decode each projected column directly from its coalesced slice.
		for i := range ranges {
			rg := &ranges[i]
			pos := rg.bufOff
			for pi := rg.firstCol; pi <= rg.lastCol; pi++ {
				c := projCols[pi]
				cLen := int(d.chunkLens[base+c])
				if err = d.decodeColumnChunk(sc.rawBuf[pos:pos+cLen], rows, &sc.cols[pi]); err != nil {
					return batch, false, bytesRead, readCalls, banksRead, banksSkipped, err
				}
				pos += cLen
			}
		}
	}

	// If a non-BWV1 predicate targets a projected column, refine matches in-place.
	if hasPred && pred.Kind != VPT2PredBWV1 {
		if slotIdx := sc.colByIndex[pred.Col]; slotIdx >= 0 && sc.cols[slotIdx].Kind == VPK1Int64 {
			dc := &sc.cols[slotIdx]
			out := sc.matched[:0]
			for r := range rows {
				if !dc.AllValid && !dc.Valid[r] {
					continue
				}
				v := dc.Ints[r]
				ok := false
				switch pred.Kind {
				case VPT2PredIntEq:
					ok = v == pred.Lo
				case VPT2PredIntRange:
					ok = v >= pred.Lo && v <= pred.Hi
				case VPT2PredIntOrder:
					switch pred.OrderOp {
					case UnifiedIntegerGreater:
						ok = v > pred.Lo
					case UnifiedIntegerGreaterEqual:
						ok = v >= pred.Lo
					case UnifiedIntegerLess:
						ok = v < pred.Lo
					case UnifiedIntegerLessEqual:
						ok = v <= pred.Lo
					}
				}
				if ok {
					out = append(out, uint32(r))
				}
			}
			sc.matched = out
			allMatch = len(out) == rows
		}
	}

	batch = VPT2LeafBatch{
		LeafIdx:  leaf,
		Rows:     rows,
		AllMatch: allMatch,
		Cols:     sc.cols,
	}
	if !allMatch {
		batch.MatchedRows = sc.matched
	}
	return batch, false, bytesRead, readCalls, banksRead, banksSkipped, nil
}

func (d *VPT2Dataset) decodeColumnChunk(chunk []byte, rows int, dc *VPT2DecodedColumn) error {
	if len(chunk) < 4 {
		return ErrVPT2DSCorrupt
	}
	enc := chunk[0]
	flags := chunk[1]
	allValid := flags&vpt2DSChunkAllValid != 0
	dc.AllValid = allValid
	nullBytes := 0
	if !allValid {
		nullBytes = (rows + 7) / 8
	}

	// BWV1 chunks have independent per-bank CRC32C trailers.
	if enc == VPK1EncIntBWV1 {
		if dc.Kind != VPK1Int64 || !allValid || len(chunk) < vpt2DSBWV1HdrLen || chunk[3] != 0 {
			return ErrVPT2DSCorrupt
		}
		firstDiff := int(chunk[2])
		minKey := binary.LittleEndian.Uint64(chunk[4:12])
		maxKey := binary.LittleEndian.Uint64(chunk[12:20])
		count := int(binary.LittleEndian.Uint32(chunk[20:24]))
		if firstDiff > 8 || minKey > maxKey || count != rows {
			return ErrVPT2DSCorrupt
		}
		stored := 8 - firstDiff
		bankStride := rows + vpt2DSChunkCRCLen
		if vpt2DSBWV1HdrLen+stored*bankStride != len(chunk) {
			return ErrVPT2DSCorrupt
		}
		ints := dc.Ints[:rows]
		for r := range rows {
			ints[r] = int64(minKey)
		}
		off := vpt2DSBWV1HdrLen
		for b := firstDiff; b < 8; b++ {
			bank := chunk[off : off+rows]
			wantCRC := binary.LittleEndian.Uint32(chunk[off+rows : off+bankStride])
			if crc32.Checksum(bank, vpt2DSCRCTable) != wantCRC {
				return ErrVPT2DSCorrupt
			}
			shift := uint((7 - b) * 8)
			mask := ^(uint64(0xff) << shift)
			for r := range rows {
				k := (uint64(ints[r]) & mask) | (uint64(bank[r]) << shift)
				ints[r] = int64(k)
			}
			off += bankStride
		}
		for r := range rows {
			ints[r] = int64(uint64(ints[r]) ^ (1 << 63))
		}
		dc.Ints = ints
		return nil
	}

	// All other chunk encodings end with a single chunk Castagnoli CRC32C trailer.
	if len(chunk) < 4+vpt2DSChunkCRCLen {
		return ErrVPT2DSCorrupt
	}
	body := chunk[:len(chunk)-vpt2DSChunkCRCLen]
	wantCRC := binary.LittleEndian.Uint32(chunk[len(body):])
	if crc32.Checksum(body, vpt2DSCRCTable) != wantCRC {
		return ErrVPT2DSCorrupt
	}

	readNulls := func(pos int) (int, error) {
		if allValid {
			return pos, nil
		}
		if pos+nullBytes > len(body) {
			return 0, ErrVPT2DSCorrupt
		}
		bmp := body[pos : pos+nullBytes]
		valid := dc.Valid[:rows]
		for r := range rows {
			valid[r] = bmp[r>>3]&(1<<(uint(r)&7)) != 0
		}
		dc.Valid = valid
		return pos + nullBytes, nil
	}

	switch dc.Kind {
	case VPK1Int64:
		if len(body) < 12 {
			return ErrVPT2DSCorrupt
		}
		baseU := binary.LittleEndian.Uint64(body[4:12])
		pos, err := readNulls(12)
		if err != nil {
			return err
		}
		ints := dc.Ints[:rows]
		pay := body[pos:]
		switch enc {
		case VPK1EncIntConst:
			if len(pay) != 0 {
				return ErrVPT2DSCorrupt
			}
			bv := int64(baseU)
			for r := range rows {
				ints[r] = bv
			}
		case VPK1EncIntU8:
			if len(pay) != rows {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(pay[r]))
			}
		case VPK1EncIntU16:
			if len(pay) != rows*2 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(binary.LittleEndian.Uint16(pay[r*2:])))
			}
		case VPK1EncIntU32:
			if len(pay) != rows*4 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(binary.LittleEndian.Uint32(pay[r*4:])))
			}
		case VPK1EncIntU64:
			if len(pay) != rows*8 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + binary.LittleEndian.Uint64(pay[r*8:]))
			}
		default:
			return ErrVPT2DSCorrupt
		}
		dc.Ints = ints
		return nil

	case VPK1Float64:
		if enc == VPK1EncFloatConst {
			if len(body) < 12 {
				return ErrVPT2DSCorrupt
			}
			bits := binary.LittleEndian.Uint64(body[4:12])
			pos, err := readNulls(12)
			if err != nil || pos != len(body) {
				return ErrVPT2DSCorrupt
			}
			fv := math.Float64frombits(bits)
			floats := dc.Floats[:rows]
			for r := range rows {
				floats[r] = fv
			}
			dc.Floats = floats
			return nil
		}
		if enc != VPK1EncFloatRaw {
			return ErrVPT2DSCorrupt
		}
		pos, err := readNulls(4)
		if err != nil || len(body)-pos != rows*8 {
			return ErrVPT2DSCorrupt
		}
		pay := body[pos:]
		floats := dc.Floats[:rows]
		for r := range rows {
			floats[r] = math.Float64frombits(binary.LittleEndian.Uint64(pay[r*8:]))
		}
		dc.Floats = floats
		return nil

	case VPK1Bool:
		if enc != VPK1EncBoolBitset {
			return ErrVPT2DSCorrupt
		}
		pos, err := readNulls(4)
		nBytes := (rows + 7) / 8
		if err != nil || len(body)-pos != nBytes {
			return ErrVPT2DSCorrupt
		}
		bmp := body[pos : pos+nBytes]
		bools := dc.Bools[:rows]
		for r := range rows {
			bools[r] = bmp[r>>3]&(1<<(uint(r)&7)) != 0
		}
		dc.Bools = bools
		return nil

	case VPK1String:
		pos, err := readNulls(4)
		if err != nil {
			return err
		}
		switch enc {
		case VPK1EncStrRaw:
			offBytes := (rows + 1) * 4
			if len(body)-pos < offBytes {
				return ErrVPT2DSCorrupt
			}
			offsRaw := body[pos : pos+offBytes]
			data := body[pos+offBytes:]
			offs := dc.StrOffs[:rows+1]
			prev := binary.LittleEndian.Uint32(offsRaw[0:4])
			if prev != 0 {
				return ErrVPT2DSCorrupt
			}
			offs[0] = 0
			for r := 1; r <= rows; r++ {
				cur := binary.LittleEndian.Uint32(offsRaw[r*4:])
				if cur < prev || int(cur) > len(data) {
					return ErrVPT2DSCorrupt
				}
				offs[r] = cur
				prev = cur
			}
			dc.StrOffs = offs
			dc.StrData = data
			return nil

		case VPK1EncStrSharedFSST:
			if d.dict == nil || len(body)-pos < 4+(rows+1)*4 {
				return ErrVPT2DSCorrupt
			}
			rawTotal := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
			pos += 4
			offBytes := (rows + 1) * 4
			offsRaw := body[pos : pos+offBytes]
			comp := body[pos+offBytes:]
			if rawTotal < 0 {
				return ErrVPT2DSCorrupt
			}
			if cap(dc.StrData) < rawTotal {
				dc.StrData = make([]byte, rawTotal)
			}
			out := dc.StrData[:0]
			offs := dc.StrOffs[:rows+1]
			prev := binary.LittleEndian.Uint32(offsRaw[0:4])
			if prev != 0 {
				return ErrVPT2DSCorrupt
			}
			offs[0] = 0
			for r := 1; r <= rows; r++ {
				cur := binary.LittleEndian.Uint32(offsRaw[r*4:])
				if cur < prev || int(cur) > len(comp) {
					return ErrVPT2DSCorrupt
				}
				out = d.dict.dec.decode(out, comp[prev:cur])
				if len(out) > rawTotal {
					return ErrVPT2DSCorrupt
				}
				offs[r] = uint32(len(out))
				prev = cur
			}
			dc.StrOffs = offs
			dc.StrData = out
			return nil
		default:
			return ErrVPT2DSCorrupt
		}
	default:
		return ErrVPT2DSCorrupt
	}
}

func (d *VPT2Dataset) normalizeProjectedColsInto(proj []int, sc *VPT2ScanScratch) ([]int, error) {
	if sc == nil {
		return d.normalizeProjectedCols(proj)
	}
	if len(proj) == 0 {
		out := sc.normProj[:0]
		if cap(out) < d.colCount {
			out = make([]int, d.colCount)
		} else {
			out = out[:d.colCount]
		}
		for i := range d.colCount {
			out[i] = i
		}
		sc.normProj = out
		return out, nil
	}
	seen := sc.seenCols
	if cap(seen) < d.colCount {
		seen = make([]bool, d.colCount)
	} else {
		seen = seen[:d.colCount]
		clear(seen)
	}
	sc.seenCols = seen
	out := sc.normProj[:0]
	for _, c := range proj {
		if c < 0 || c >= d.colCount {
			return nil, ErrVPT2DSInvalidInput
		}
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	for i := 1; i < len(out); i++ {
		v := out[i]
		j := i - 1
		for j >= 0 && out[j] > v {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = v
	}
	sc.normProj = out
	return out, nil
}

func (d *VPT2Dataset) normalizeProjectedCols(proj []int) ([]int, error) {
	if len(proj) == 0 {
		out := make([]int, d.colCount)
		for i := range d.colCount {
			out[i] = i
		}
		return out, nil
	}
	seen := make([]bool, d.colCount)
	out := make([]int, 0, len(proj))
	for _, c := range proj {
		if c < 0 || c >= d.colCount {
			return nil, ErrVPT2DSInvalidInput
		}
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	// Keep projected columns sorted for single-pass coalesced ReadAt ranges.
	for i := 1; i < len(out); i++ {
		v := out[i]
		j := i - 1
		for j >= 0 && out[j] > v {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = v
	}
	return out, nil
}

// estimateSlotBytes returns a conservative upper bound on buffer RAM for one
// ring slot given the dataset schema and projected columns.
func (d *VPT2Dataset) estimateSlotBytes(projCols []int) int {
	// Per-row decoded buffer + worst-case raw chunk read buffer (excluding huge arbitrary strings).
	perRow := d.leafRows * (1 + 4) // rowState + matched
	for _, c := range projCols {
		switch d.colKinds[c] {
		case VPK1Int64:
			perRow += d.leafRows * (1 + 8 + 8)
		case VPK1Float64:
			perRow += d.leafRows * (1 + 8 + 8)
		case VPK1Bool:
			perRow += d.leafRows * (1 + 1 + 1)
		case VPK1String:
			perRow += d.leafRows * (1 + 4 + 16)
		}
	}
	return perRow + vpt2DSBWV1HdrLen + d.leafRows + vpt2DSChunkCRCLen
}

// Scan streams surviving leaves in ascending leaf order using a bounded
// double-buffered parallel prefetch ring strictly capped by MaxMemoryBytes.
// Callback fn returns false to stop scanning early cleanly.
func (d *VPT2Dataset) Scan(opts VPT2ScanOptions, fn func(batch *VPT2LeafBatch) bool) (VPT2ScanStats, error) {
	stats := VPT2ScanStats{
		TotalLeaves:    d.leafCount,
		LogicalRows:    d.totalRows,
		TotalFileBytes: d.fileSize,
	}
	if d.leafCount == 0 || fn == nil {
		return stats, nil
	}
	if opts.Pred.Kind != VPT2PredNone && (opts.Pred.Col < 0 || opts.Pred.Col >= d.colCount) {
		return stats, ErrVPT2DSInvalidInput
	}
	projCols, err := d.normalizeProjectedColsInto(opts.ProjectedCols, opts.Scratch)
	if err != nil {
		return stats, err
	}
	// If a non-BWV1 predicate references an unprojected int64 column, include it.
	if opts.Pred.Kind != VPT2PredNone && opts.Pred.Kind != VPT2PredBWV1 {
		found := false
		for _, c := range projCols {
			if c == opts.Pred.Col {
				found = true
				break
			}
		}
		if !found {
			projCols = append(projCols, opts.Pred.Col)
			for i := len(projCols) - 1; i > 0 && projCols[i] < projCols[i-1]; i-- {
				projCols[i], projCols[i-1] = projCols[i-1], projCols[i]
			}
		}
	}

	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = vpt2DSDefaultMaxMem
	}
	ringDepth := opts.RingDepth
	if ringDepth <= 0 {
		ringDepth = vpt2DSDefaultRingDepth
	}
	workers := opts.PrefetchWorkers
	if workers <= 0 {
		workers = vpt2DSDefaultWorkers
	}

	slotEst := d.estimateSlotBytes(projCols)
	if slotEst > maxMem {
		return stats, ErrVPT2DSMemoryBudget
	}
	if ringDepth*slotEst > maxMem {
		ringDepth = max(1, maxMem/slotEst)
	}
	if workers > ringDepth {
		workers = ringDepth
	}

	firstLeaf, lastLeaf := 0, d.leafCount-1
	if opts.HasPKRange {
		firstLeaf, lastLeaf = d.pkLeafWindow(opts.MinPK, opts.MaxPK)
		if firstLeaf > lastLeaf {
			stats.LeavesPrunedVLI2 = d.leafCount
			return stats, nil
		}
		stats.LeavesPrunedVLI2 = d.leafCount - (lastLeaf - firstLeaf + 1)
	}

	// Synchronous zero-goroutine fast path (also used when Scratch is provided).
	if workers == 1 || ringDepth == 1 || opts.Scratch != nil {
		sc := opts.Scratch
		if sc == nil {
			sc = &VPT2ScanScratch{}
		}
		for leaf := firstLeaf; leaf <= lastLeaf; leaf++ {
			if !d.leafMayMatch(leaf, opts.Pred) {
				stats.LeavesPrunedZone++
				continue
			}
			var prunedBWV1 bool
			var br, rc, bkr, bks int64
			var serr error
			sc.batch, prunedBWV1, br, rc, bkr, bks, serr = d.ScanLeafInto(leaf, projCols, opts.Pred, sc)
			stats.BytesRead += br
			stats.ReadAtCalls += rc
			stats.BWV1BanksRead += bkr
			stats.BWV1BanksSkipped += bks
			if pk := sc.trackedBytes(); pk > stats.PeakBufferBytes {
				stats.PeakBufferBytes = pk
			}
			if serr != nil {
				return stats, serr
			}
			if stats.PeakBufferBytes > maxMem {
				return stats, ErrVPT2DSMemoryBudget
			}
			if prunedBWV1 {
				stats.LeavesPrunedBWV1++
				continue
			}
			stats.LeavesScanned++
			stats.RowsDecoded += uint64(sc.batch.Rows)
			if sc.batch.AllMatch {
				stats.RowsMatched += uint64(sc.batch.Rows)
			} else {
				stats.RowsMatched += uint64(len(sc.batch.MatchedRows))
			}
			if !fn(&sc.batch) {
				break
			}
		}
		return stats, nil
	}

	// Double-buffered / bounded parallel prefetch ring preserving strict leaf order.
	type slotJob struct {
		slot         *VPT2ScanScratch
		leaf         int
		batch        VPT2LeafBatch
		prunedBWV1   bool
		bytesRead    int64
		readCalls    int64
		banksRead    int64
		banksSkipped int64
		err          error
		done         chan struct{}
	}

	jobs := make(chan *slotJob, ringDepth)
	free := make(chan *slotJob, ringDepth)
	for range ringDepth {
		free <- &slotJob{
			slot: &VPT2ScanScratch{},
			done: make(chan struct{}, 1),
		}
	}

	var peakBuf atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				j.batch, j.prunedBWV1, j.bytesRead, j.readCalls, j.banksRead, j.banksSkipped, j.err =
					d.ScanLeafInto(j.leaf, projCols, opts.Pred, j.slot)
				j.done <- struct{}{}
			}
		}()
	}

	// Submit surviving leaves ahead in strict order; consume oldest completed job.
	ring := make([]*slotJob, 0, ringDepth)
	var firstErr error
	stop := false

	consumeOne := func() {
		j := ring[0]
		copy(ring, ring[1:])
		ring = ring[:len(ring)-1]
		<-j.done

		stats.BytesRead += j.bytesRead
		stats.ReadAtCalls += j.readCalls
		stats.BWV1BanksRead += j.banksRead
		stats.BWV1BanksSkipped += j.banksSkipped
		curPeak := 0
		if tb := j.slot.trackedBytes(); tb > 0 {
			curPeak = tb * ringDepth
		}
		for {
			old := peakBuf.Load()
			if int64(curPeak) <= old || peakBuf.CompareAndSwap(old, int64(curPeak)) {
				break
			}
		}
		if j.err != nil && firstErr == nil {
			firstErr = j.err
			stop = true
		} else if !stop {
			if j.prunedBWV1 {
				stats.LeavesPrunedBWV1++
			} else {
				stats.LeavesScanned++
				stats.RowsDecoded += uint64(j.batch.Rows)
				if j.batch.AllMatch {
					stats.RowsMatched += uint64(j.batch.Rows)
				} else {
					stats.RowsMatched += uint64(len(j.batch.MatchedRows))
				}
				if !fn(&j.batch) {
					stop = true
				}
			}
		}
		j.err = nil
		free <- j
	}

	for leaf := firstLeaf; leaf <= lastLeaf && !stop; leaf++ {
		if !d.leafMayMatch(leaf, opts.Pred) {
			stats.LeavesPrunedZone++
			continue
		}
		if len(ring) == ringDepth {
			consumeOne()
			if stop {
				break
			}
		}
		j := <-free
		j.leaf = leaf
		ring = append(ring, j)
		jobs <- j
	}
	for len(ring) > 0 {
		consumeOne()
	}
	close(jobs)
	wg.Wait()

	// Report actual exact sum of allocated slot capacities across the ring.
	totalSlotBytes := 0
	for range ringDepth {
		j := <-free
		totalSlotBytes += j.slot.trackedBytes()
	}
	stats.PeakBufferBytes = totalSlotBytes
	if firstErr == nil && stats.PeakBufferBytes > maxMem {
		firstErr = ErrVPT2DSMemoryBudget
	}
	return stats, firstErr
}
