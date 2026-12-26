package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math"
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
	fileSizeU := uint64(fileSize)
	if footerOff > fileSizeU-vpt2DSTrailerLen || footerLen != fileSizeU-vpt2DSTrailerLen-footerOff {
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
