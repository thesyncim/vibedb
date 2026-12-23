package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	vpt2Magic0       = 'V'
	vpt2Magic1       = 'P'
	vpt2Magic2       = 'T'
	vpt2Magic3       = '2'
	vpt2Version      = 1
	vpt2HeaderLen    = 64
	vpt2DirEntryLen  = 32
	vpt2TrailerLen   = 4
	vpt2DefaultRows  = 1024
	vpt2MaxDictBytes = 64 << 10

	vpt2FlagHasTableDict uint8 = 1 << 0
)

var (
	// ErrVPK2TableCorrupt is returned on any magic, version, bounds, CRC32C,
	// overlap, gap, or cross-leaf invariant violation in a VPT2 table.
	ErrVPK2TableCorrupt = errors.New("storeio: corrupt VPK2+VLI2 table")
	// ErrVPK2TableInvalidInput is returned when BuildVPK2Table inputs violate
	// schema, column lengths, or strictly ascending non-null PK order.
	ErrVPK2TableInvalidInput = errors.New("storeio: invalid VPK2+VLI2 table input")
)

// VPK2TableOptions controls leaf sizing, VLI2 error bound, BWV1 column mode,
// and table-shared FSST dictionary handling when building a VPK2Table.
type VPK2TableOptions struct {
	LeafRows   int           // rows per VPK2 leaf (default 1024 when <= 0)
	Epsilon    uint32        // VLI2 PGM-Index error bound (default VLI2DefaultEpsilon)
	PreferBWV1 bool          // encode dense non-PK int64 columns using inline BWV1
	TableDict  *VPKTableDict // optional caller-supplied shared FSST dictionary
	TrainDict  bool          // auto-train a shared VPKTableDict when TableDict == nil
	DictCol    int           // optional string column index to sample for TrainDict (<= 0 picks first string col)
}

// VPK2Table owns the immutable CRC32C-authenticated binary buffer and a ready
// zero-copy VPK2TableView over it.
type VPK2Table struct {
	raw  []byte
	view VPK2TableView
}

// View returns the zero-copy reader over this table.
func (t *VPK2Table) View() *VPK2TableView { return &t.view }

// Bytes returns the immutable serialized VPT2 bytes.
func (t *VPK2Table) Bytes() []byte { return t.raw }

// MarshalAppend appends the self-contained VPT2 binary image into dst.
func (t *VPK2Table) MarshalAppend(dst []byte) []byte { return append(dst, t.raw...) }

// VPK2TableView is a zero-copy, zero-unsafe, fail-closed reader unifying a
// VLI2 PGM-Index cross-leaf PK router with VPK2 multi-leaf columnar storage
// (ALP float64, table-shared VPKTableDict FSST, inline BWV1, RawColumnChunk).
type VPK2TableView struct {
	raw        []byte
	dict       *VPKTableDict
	vli2       VLI2View
	schemaHash uint64
	totalRows  uint64
	leafCount  int
	colCount   int
	maxLeaf    int
	dirOff     int
	leavesOff  int
	hasDict    bool
}

// Rows returns the total number of rows across all leaves.
func (v *VPK2TableView) Rows() uint64 { return v.totalRows }

// LeafCount returns the number of VPK2 leaves in the table.
func (v *VPK2TableView) LeafCount() int { return v.leafCount }

// ColCount returns the column count in every leaf.
func (v *VPK2TableView) ColCount() int { return v.colCount }

// SchemaHash returns the authenticated 64-bit FNV-1a schema hash.
func (v *VPK2TableView) SchemaHash() uint64 { return v.schemaHash }

// Dict returns the optional table-shared FSST dictionary (nil if absent).
func (v *VPK2TableView) Dict() *VPKTableDict { return v.dict }

// VLI2 returns the embedded zero-copy PGM-Index view routing across leaves.
func (v *VPK2TableView) VLI2() *VLI2View { return &v.vli2 }

// ByteSize returns the exact serialized size of the table in bytes.
func (v *VPK2TableView) ByteSize() int { return len(v.raw) }

// BytesPerRow returns the total serialized table footprint in bytes per row.
func (v *VPK2TableView) BytesPerRow() float64 {
	if v.totalRows == 0 {
		return 0
	}
	return float64(len(v.raw)) / float64(v.totalRows)
}

// RoutingBytes returns the exact byte size of the VLI2 PGM-Index plus the leaf
// routing directory.
func (v *VPK2TableView) RoutingBytes() int {
	return v.vli2.ByteSize() + v.leafCount*vpt2DirEntryLen
}

// RoutingBytesPerRow returns the cross-leaf routing overhead (VLI2 + dir) in
// bytes per logical row.
func (v *VPK2TableView) RoutingBytesPerRow() float64 {
	if v.totalRows == 0 {
		return 0
	}
	return float64(v.RoutingBytes()) / float64(v.totalRows)
}

// MarshalAppend appends the underlying serialized VPT2 bytes into dst.
func (v *VPK2TableView) MarshalAppend(dst []byte) []byte { return append(dst, v.raw...) }

func (v *VPK2TableView) dirMinPK(i int) int64 {
	off := v.dirOff + i*vpt2DirEntryLen
	return int64(binary.LittleEndian.Uint64(v.raw[off : off+8]))
}

func (v *VPK2TableView) dirMaxPK(i int) int64 {
	off := v.dirOff + i*vpt2DirEntryLen
	return int64(binary.LittleEndian.Uint64(v.raw[off+8 : off+16]))
}

func (v *VPK2TableView) dirLeafSpan(i int) (start, end int) {
	off := v.dirOff + i*vpt2DirEntryLen
	rel := int(binary.LittleEndian.Uint32(v.raw[off+16 : off+20]))
	ln := int(binary.LittleEndian.Uint32(v.raw[off+20 : off+24]))
	s := v.leavesOff + rel
	return s, s + ln
}

func (v *VPK2TableView) dirRowStart(i int) uint64 {
	off := v.dirOff + i*vpt2DirEntryLen
	return binary.LittleEndian.Uint64(v.raw[off+24 : off+32])
}

func (v *VPK2TableView) leafBytes(i int) []byte {
	s, e := v.dirLeafSpan(i)
	return v.raw[s:e]
}

// BuildVPK2Table encodes sorted-PK columnar inputs into a multi-leaf VPK2
// table indexed by a VLI2 PGM-Index and protected by Castagnoli CRC32C.
// Column 0 must be a strictly ascending non-null VPK1Int64 primary key.
func BuildVPK2Table(schema VPK1Schema, cols []VPK1ColumnInput, opts VPK2TableOptions) (*VPK2Table, error) {
	colCount := len(schema.Cols)
	if colCount == 0 || colCount > vpk1MaxCols || len(cols) != colCount {
		return nil, ErrVPK2TableInvalidInput
	}
	if schema.Cols[0].Kind != VPK1Int64 {
		return nil, ErrVPK2TableInvalidInput
	}
	rows, err := vpk1ColLen(schema.Cols[0].Kind, &cols[0])
	if err != nil {
		return nil, ErrVPK2TableInvalidInput
	}
	for i := range colCount {
		n, err := vpk1ColLen(schema.Cols[i].Kind, &cols[i])
		if err != nil || n != rows {
			return nil, ErrVPK2TableInvalidInput
		}
		if cols[i].Valid != nil && len(cols[i].Valid) != rows {
			return nil, ErrVPK2TableInvalidInput
		}
	}
	if cols[0].Valid != nil {
		for r := range rows {
			if !cols[0].Valid[r] {
				return nil, ErrVPK2TableInvalidInput
			}
		}
	}
	for r := 1; r < rows; r++ {
		if cols[0].Ints[r] <= cols[0].Ints[r-1] {
			return nil, ErrVPK2TableInvalidInput
		}
	}

	leafRows := opts.LeafRows
	if leafRows <= 0 {
		leafRows = vpt2DefaultRows
	}
	if leafRows > vpk1MaxRows {
		leafRows = vpk1MaxRows
	}
	epsilon := opts.Epsilon
	if epsilon == 0 {
		epsilon = VLI2DefaultEpsilon
	}
	if epsilon > VLI2MaxEpsilon {
		return nil, ErrVLI2InvalidEpsilon
	}

	var sc VPK1EncodeScratch
	dict := opts.TableDict
	if dict == nil && opts.TrainDict && rows > 0 {
		dictCol := opts.DictCol
		if dictCol <= 0 {
			dictCol = -1
			for i, c := range schema.Cols {
				if c.Kind == VPK1String {
					dictCol = i
					break
				}
			}
		}
		if dictCol >= 0 && dictCol < colCount && schema.Cols[dictCol].Kind == VPK1String {
			sample := sampleStringColumn(cols[dictCol].Strings, cols[dictCol].Valid, fsstSampleCap)
			if len(sample) > 0 {
				if d, derr := BuildVPKTableDict(sample, &sc); derr == nil {
					dict = d
				}
			}
		}
	}
	sc.TableDict = dict
	sc.PreferBWV1 = opts.PreferBWV1

	var dictBytes []byte
	var dictID uint64
	var flags uint8
	if dict != nil {
		dictBytes = dict.MarshalAppend(nil)
		dictID = dict.ID()
		flags |= vpt2FlagHasTableDict
	}

	leafCount := 0
	if rows > 0 {
		leafCount = (rows + leafRows - 1) / leafRows
	}
	type dirRec struct {
		minPK    int64
		maxPK    int64
		off      uint32
		length   uint32
		rowStart uint64
	}
	dir := make([]dirRec, 0, leafCount)
	minPKs := make([]int64, 0, leafCount)
	var leavesBuf []byte
	leafCols := make([]VPK1ColumnInput, colCount)

	for start := 0; start < rows; start += leafRows {
		end := min(rows, start+leafRows)
		for i := range colCount {
			src := &cols[i]
			var dst VPK1ColumnInput
			switch schema.Cols[i].Kind {
			case VPK1Int64:
				dst.Ints = src.Ints[start:end]
			case VPK1Float64:
				dst.Floats = src.Floats[start:end]
			case VPK1Bool:
				dst.Bools = src.Bools[start:end]
			case VPK1String:
				dst.Strings = src.Strings[start:end]
			}
			if src.Valid != nil {
				dst.Valid = src.Valid[start:end]
			}
			leafCols[i] = dst
		}
		lStart := len(leavesBuf)
		leavesBuf, err = EncodeVPK1Into(leavesBuf, schema, true, leafCols, &sc)
		if err != nil {
			return nil, err
		}
		lLen := len(leavesBuf) - lStart
		if uint64(lStart)+uint64(lLen) > math.MaxUint32 {
			return nil, ErrVPK2TableInvalidInput
		}
		mn := cols[0].Ints[start]
		mx := cols[0].Ints[end-1]
		dir = append(dir, dirRec{
			minPK:    mn,
			maxPK:    mx,
			off:      uint32(lStart),
			length:   uint32(lLen),
			rowStart: uint64(start),
		})
		minPKs = append(minPKs, mn)
	}

	vli2Bytes, _, err := BuildVLI2Int64Into(nil, minPKs, epsilon)
	if err != nil {
		return nil, err
	}

	dirOff := uint64(vpt2HeaderLen) + uint64(len(dictBytes)) + uint64(len(vli2Bytes))
	dirBytesLen := uint64(len(dir)) * vpt2DirEntryLen
	leavesOff := dirOff + dirBytesLen
	totalLen := leavesOff + uint64(len(leavesBuf)) + vpt2TrailerLen
	if leavesOff > math.MaxUint32 || totalLen > math.MaxInt {
		return nil, ErrVPK2TableInvalidInput
	}

	raw := make([]byte, int(totalLen))
	raw[0], raw[1], raw[2], raw[3] = vpt2Magic0, vpt2Magic1, vpt2Magic2, vpt2Magic3
	raw[4] = vpt2Version
	raw[5] = flags
	binary.LittleEndian.PutUint16(raw[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(raw[8:12], uint32(len(dir)))
	binary.LittleEndian.PutUint32(raw[12:16], uint32(leafRows))
	binary.LittleEndian.PutUint64(raw[16:24], uint64(rows))
	binary.LittleEndian.PutUint64(raw[24:32], schema.Hash())
	binary.LittleEndian.PutUint64(raw[32:40], dictID)
	binary.LittleEndian.PutUint32(raw[40:44], uint32(len(dictBytes)))
	binary.LittleEndian.PutUint32(raw[44:48], uint32(len(vli2Bytes)))
	binary.LittleEndian.PutUint32(raw[48:52], uint32(dirOff))
	binary.LittleEndian.PutUint32(raw[52:56], uint32(leavesOff))
	binary.LittleEndian.PutUint64(raw[56:64], 0)

	pos := vpt2HeaderLen
	copy(raw[pos:], dictBytes)
	pos += len(dictBytes)
	copy(raw[pos:], vli2Bytes)
	pos += len(vli2Bytes)
	for _, dr := range dir {
		binary.LittleEndian.PutUint64(raw[pos:pos+8], uint64(dr.minPK))
		binary.LittleEndian.PutUint64(raw[pos+8:pos+16], uint64(dr.maxPK))
		binary.LittleEndian.PutUint32(raw[pos+16:pos+20], dr.off)
		binary.LittleEndian.PutUint32(raw[pos+20:pos+24], dr.length)
		binary.LittleEndian.PutUint64(raw[pos+24:pos+32], dr.rowStart)
		pos += vpt2DirEntryLen
	}
	copy(raw[pos:], leavesBuf)
	pos += len(leavesBuf)
	crc := crc32.Checksum(raw[:pos], vpk1CRCTable)
	binary.LittleEndian.PutUint32(raw[pos:pos+vpt2TrailerLen], crc)

	view, err := OpenVPK2TableView(raw, schema.Hash())
	if err != nil {
		return nil, err
	}
	return &VPK2Table{raw: raw, view: view}, nil
}

func sampleStringColumn(strs [][]byte, valid []bool, budget int) [][]byte {
	n := len(strs)
	if n == 0 {
		return nil
	}
	step := max(1, n/512)
	if step > 1 && step&1 == 0 {
		step--
	}
	var sample [][]byte
	used := 0
	for i := 0; i < n && used < budget; i += step {
		if valid != nil && !valid[i] {
			continue
		}
		s := strs[i]
		if len(s) == 0 {
			continue
		}
		if len(s) > 512 {
			s = s[:512]
		}
		sample = append(sample, s)
		used += len(s)
	}
	return sample
}

// OpenVPK2TableView strictly validates the VPT2 container, full Castagnoli
// CRC32C, optional embedded VPKTableDict, VLI2 PGM-Index, contiguous leaf
// directory invariants (no overlap/gap), and every VPK2 leaf.
func OpenVPK2TableView(raw []byte, expectedSchemaHash uint64) (VPK2TableView, error) {
	return OpenVPK2TableViewWithDict(raw, expectedSchemaHash, nil)
}

// OpenVPK2TableViewWithDict is like OpenVPK2TableView and also accepts an
// external immutable VPKTableDict. If the table embeds a dictionary whose ID
// differs from externalDict, ErrVPK1DictMismatch is returned fail-closed.
func OpenVPK2TableViewWithDict(raw []byte, expectedSchemaHash uint64, externalDict *VPKTableDict) (VPK2TableView, error) {
	if len(raw) < vpt2HeaderLen+vpt2TrailerLen {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if raw[0] != vpt2Magic0 || raw[1] != vpt2Magic1 || raw[2] != vpt2Magic2 || raw[3] != vpt2Magic3 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if raw[4] != vpt2Version {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	flags := raw[5]
	if flags&^vpt2FlagHasTableDict != 0 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	colCount := int(binary.LittleEndian.Uint16(raw[6:8]))
	leafCountU := binary.LittleEndian.Uint32(raw[8:12])
	maxLeafU := binary.LittleEndian.Uint32(raw[12:16])
	totalRows := binary.LittleEndian.Uint64(raw[16:24])
	schemaHash := binary.LittleEndian.Uint64(raw[24:32])
	dictID := binary.LittleEndian.Uint64(raw[32:40])
	dictLen := binary.LittleEndian.Uint32(raw[40:44])
	vli2Len := binary.LittleEndian.Uint32(raw[44:48])
	dirOff := binary.LittleEndian.Uint32(raw[48:52])
	leavesOff := binary.LittleEndian.Uint32(raw[52:56])
	reserved := binary.LittleEndian.Uint64(raw[56:64])

	if colCount <= 0 || colCount > vpk1MaxCols || maxLeafU == 0 || maxLeafU > vpk1MaxRows || reserved != 0 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	hasDict := flags&vpt2FlagHasTableDict != 0
	if hasDict {
		if dictLen == 0 || dictLen > vpt2MaxDictBytes || dictID == 0 {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
	} else if dictLen != 0 || dictID != 0 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if leafCountU == 0 && totalRows != 0 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if leafCountU > 0 && totalRows == 0 {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if uint64(dirOff) != uint64(vpt2HeaderLen)+uint64(dictLen)+uint64(vli2Len) {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	dirBytesLen := uint64(leafCountU) * vpt2DirEntryLen
	if uint64(leavesOff) != uint64(dirOff)+dirBytesLen {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if uint64(leavesOff)+vpt2TrailerLen > uint64(len(raw)) {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}

	// Authenticate the entire table buffer before trusting any offset or payload.
	crcAt := len(raw) - vpt2TrailerLen
	wantCRC := binary.LittleEndian.Uint32(raw[crcAt:])
	if crc32.Checksum(raw[:crcAt], vpk1CRCTable) != wantCRC {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return VPK2TableView{}, ErrVPK1SchemaMismatch
	}

	// Optional embedded dictionary validation.
	pos := vpt2HeaderLen
	var dict *VPKTableDict
	if hasDict {
		d, err := UnmarshalVPKTableDict(raw[pos : pos+int(dictLen)])
		if err != nil {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if d.ID() != dictID {
			return VPK2TableView{}, ErrVPK1DictMismatch
		}
		if externalDict != nil && externalDict.ID() != d.ID() {
			return VPK2TableView{}, ErrVPK1DictMismatch
		}
		dict = d
		pos += int(dictLen)
	} else {
		dict = externalDict
	}

	// VLI2 PGM-Index validation.
	vli2View, err := OpenVLI2View(raw[pos : pos+int(vli2Len)])
	if err != nil {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	if vli2View.keyKind != vli2KeyKindInt64 || vli2View.Len() != uint64(leafCountU) {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}
	pos += int(vli2Len)

	// Leaf directory & contiguous leaf-blob validation (no overlaps, no gaps).
	leafCount := int(leafCountU)
	leavesBlobLen := uint64(crcAt) - uint64(leavesOff)
	var prevMaxPK int64
	var expectedRowStart uint64
	var leafCursor uint64
	var tmpLeaf VPK1View

	for i := range leafCount {
		doff := pos + i*vpt2DirEntryLen
		minPK := int64(binary.LittleEndian.Uint64(raw[doff : doff+8]))
		maxPK := int64(binary.LittleEndian.Uint64(raw[doff+8 : doff+16]))
		lRel := uint64(binary.LittleEndian.Uint32(raw[doff+16 : doff+20]))
		lLen := uint64(binary.LittleEndian.Uint32(raw[doff+20 : doff+24]))
		rStart := binary.LittleEndian.Uint64(raw[doff+24 : doff+32])

		if minPK > maxPK {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if i > 0 && minPK <= prevMaxPK {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if lRel != leafCursor || lLen == 0 || lRel+lLen > leavesBlobLen {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if rStart != expectedRowStart {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if i == 0 && int64ToOrderedUint64(minPK) != vli2View.minKey {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if i == leafCount-1 && int64ToOrderedUint64(minPK) != vli2View.maxKey {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}

		// Authenticate and cross-check every VPK2 leaf against the directory.
		lAbs := int(uint64(leavesOff) + lRel)
		lSlice := raw[lAbs : lAbs+int(lLen)]
		if err := OpenVPK1WithDictInto(lSlice, schemaHash, dict, &tmpLeaf); err != nil {
			if errors.Is(err, ErrVPK1DictMismatch) {
				return VPK2TableView{}, ErrVPK1DictMismatch
			}
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if !tmpLeaf.hasPK || tmpLeaf.ColCount() != colCount || tmpLeaf.Rows() == 0 {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		if tmpLeaf.cols[0].minInt != minPK || tmpLeaf.cols[0].maxInt != maxPK {
			return VPK2TableView{}, ErrVPK2TableCorrupt
		}
		prevMaxPK = maxPK
		expectedRowStart += uint64(tmpLeaf.Rows())
		leafCursor += lLen
	}

	if expectedRowStart != totalRows || leafCursor != leavesBlobLen {
		return VPK2TableView{}, ErrVPK2TableCorrupt
	}

	return VPK2TableView{
		raw:        raw,
		dict:       dict,
		vli2:       vli2View,
		schemaHash: schemaHash,
		totalRows:  totalRows,
		leafCount:  leafCount,
		colCount:   colCount,
		maxLeaf:    int(maxLeafU),
		dirOff:     int(dirOff),
		leavesOff:  int(leavesOff),
		hasDict:    hasDict,
	}, nil
}

// RoutePK uses the VLI2 PGM-Index to locate the unique candidate leaf that can
// hold pk in O(1) learned prediction + bounded ±ε search. Zero allocations.
func (v *VPK2TableView) RoutePK(pk int64) (leafIdx int, ok bool) {
	if v.leafCount == 0 {
		return 0, false
	}
	if pk < v.dirMinPK(0) || pk > v.dirMaxPK(v.leafCount-1) {
		return 0, false
	}
	lo, hi := v.vli2.PredictInt64(pk)
	if hi > v.leafCount {
		hi = v.leafCount
	}
	if lo > hi {
		lo = hi
	}
	// lower_bound over dir[lo..hi).minPK directly inside v.raw (0 allocs).
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if v.dirMinPK(mid) < pk {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < v.leafCount && v.dirMinPK(lo) == pk {
		return lo, true
	}
	if lo > 0 && pk <= v.dirMaxPK(lo-1) {
		return lo - 1, true
	}
	return 0, false
}

// LookupPK routes pk via VLI2 and searches the pre-verified target leaf's VKL1
// anchors directly with zero CRC re-computation and 0 B/op, 0 allocs/op.
func (v *VPK2TableView) LookupPK(pk int64) (globalRow uint64, leafIdx int, localRow int, ok bool) {
	leafIdx, ok = v.RoutePK(pk)
	if !ok {
		return 0, 0, 0, false
	}
	localRow, ok = lookupPKInVerifiedLeaf(v.leafBytes(leafIdx), pk)
	if !ok {
		return 0, 0, 0, false
	}
	return v.dirRowStart(leafIdx) + uint64(localRow), leafIdx, localRow, true
}

// lookupPKInVerifiedLeaf performs zero-alloc VKL1 anchor + binary lookup on a
// leaf already fully validated during OpenVPK2TableView.
func lookupPKInVerifiedLeaf(leaf []byte, pk int64) (int, bool) {
	rows := int(binary.LittleEndian.Uint32(leaf[8:12]))
	if rows == 0 {
		return 0, false
	}
	payloadLen := int(binary.LittleEndian.Uint32(leaf[24:28]))
	anchorCount := int(binary.LittleEndian.Uint16(leaf[28:30]))
	payload := leaf[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
	anchorOff := payloadLen - anchorCount*vpk1AnchorBytes

	// Column 0 directory entry (always non-null sorted VPK1Int64).
	enc := payload[1]
	colOff := int(binary.LittleEndian.Uint32(payload[4:8]))
	minInt := int64(binary.LittleEndian.Uint64(payload[colOff : colOff+8]))
	maxInt := int64(binary.LittleEndian.Uint64(payload[colOff+8 : colOff+16]))
	if pk < minInt || pk > maxInt {
		return 0, false
	}
	if enc == vpk1IntConst {
		if pk == minInt {
			return 0, true
		}
		return 0, false
	}
	bodyOff := colOff + 24 + 8
	base := int64(binary.LittleEndian.Uint64(payload[colOff+24 : colOff+32]))
	p := payload[bodyOff:]

	lo, hi := 0, rows-1
	if anchorCount > 1 {
		span := uint64(maxInt) - uint64(minInt)
		if span > 0 {
			rel := uint64(pk) - uint64(minInt)
			hiP, _ := bits.Mul64(rel, uint64(anchorCount-1))
			_ = hiP
			aGuess := int(float64(rel) / float64(span) * float64(anchorCount-1))
			if aGuess < 0 {
				aGuess = 0
			} else if aGuess >= anchorCount {
				aGuess = anchorCount - 1
			}
			aPos := anchorOff + aGuess*vpk1AnchorBytes
			aKey := int64(binary.LittleEndian.Uint64(payload[aPos : aPos+8]))
			aRow := int(binary.LittleEndian.Uint32(payload[aPos+8 : aPos+12]))
			if aKey == pk {
				return aRow, true
			}
			if aKey < pk {
				lo = aRow + 1
				if aGuess+1 < anchorCount {
					hi = int(binary.LittleEndian.Uint32(payload[aPos+vpk1AnchorBytes+8:aPos+vpk1AnchorBytes+12])) - 1
				}
			} else {
				hi = aRow - 1
				if aGuess > 0 {
					lo = int(binary.LittleEndian.Uint32(payload[aPos-vpk1AnchorBytes+8:aPos-vpk1AnchorBytes+12])) + 1
				}
			}
		}
	}
	if lo <= hi && lo >= 0 && hi < rows {
		if r, ok := binarySearchPKSlice(p, enc, base, pk, lo, hi); ok {
			return r, true
		}
		loV, _ := pkValAt(p, enc, base, lo)
		hiV, _ := pkValAt(p, enc, base, hi)
		if pk >= loV && pk <= hiV {
			return 0, false
		}
	}
	return binarySearchPKSlice(p, enc, base, pk, 0, rows-1)
}

func pkValAt(p []byte, enc uint8, base int64, row int) (int64, bool) {
	switch enc {
	case vpk1IntU8:
		return base + int64(p[row]), true
	case vpk1IntU16:
		return base + int64(binary.LittleEndian.Uint16(p[row*2:])), true
	case vpk1IntU32:
		return base + int64(binary.LittleEndian.Uint32(p[row*4:])), true
	case vpk1IntU64:
		return base + int64(binary.LittleEndian.Uint64(p[row*8:])), true
	default:
		return base, enc == vpk1IntConst
	}
}

func binarySearchPKSlice(p []byte, enc uint8, base, pk int64, lo, hi int) (int, bool) {
	switch enc {
	case vpk1IntU8:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(p[mid])
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU16:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint16(p[mid*2:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU32:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint32(p[mid*4:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	default:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint64(p[mid*8:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	}
	return 0, false
}

// OpenLeafInto fully validates (including leaf CRC32C) and opens leaf leafIdx
// into caller-owned dst.
func (v *VPK2TableView) OpenLeafInto(leafIdx int, dst *VPK1View) error {
	if leafIdx < 0 || leafIdx >= v.leafCount || dst == nil {
		return ErrVPK2TableCorrupt
	}
	return OpenVPK1WithDictInto(v.leafBytes(leafIdx), v.schemaHash, v.dict, dst)
}

// LeafRawColumnChunk returns read-only metadata and zero-copy encoded column
// bytes for (leafIdx, col) directly from the pre-verified table buffer with
// 0 B/op, 0 allocs/op.
func (v *VPK2TableView) LeafRawColumnChunk(leafIdx, col int) (VPK1RawChunk, bool) {
	if leafIdx < 0 || leafIdx >= v.leafCount || col < 0 || col >= v.colCount {
		return VPK1RawChunk{}, false
	}
	leaf := v.leafBytes(leafIdx)
	rows := int(binary.LittleEndian.Uint32(leaf[8:12]))
	payloadLen := int(binary.LittleEndian.Uint32(leaf[24:28]))
	payload := leaf[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
	de := payload[col*vpk1DirEntryLen : (col+1)*vpk1DirEntryLen]
	kind := VPK1ColKind(de[0])
	enc := de[1]
	flags := de[2]
	bw := de[3]
	off := int(binary.LittleEndian.Uint32(de[4:8]))
	dLen := int(binary.LittleEndian.Uint32(de[8:12]))
	nonNull := binary.LittleEndian.Uint32(de[12:16])
	end := off + dLen
	cur := off
	var nullBmp []byte
	if flags&vpk1ColFlagAllValid == 0 {
		nb := (rows + 7) / 8
		nullBmp = payload[cur : cur+nb]
		cur += nb
	}
	var dictID uint64
	switch kind {
	case VPK1Int64:
		cur += 24
		if nonNull > 0 && enc != vpk1IntBWV1 {
			cur += 8
		}
	case VPK1Float64:
		cur += 24
	case VPK1String:
		if enc == vpk1StrSharedFSST {
			dictID = binary.LittleEndian.Uint64(payload[cur : cur+8])
		}
	}
	return VPK1RawChunk{
		Kind:         kind,
		Encoding:     enc,
		Flags:        flags,
		BitWidth:     bw,
		Rows:         rows,
		NonNullCount: nonNull,
		DictID:       dictID,
		NullBitmap:   nullBmp,
		Data:         payload[cur:end],
		Raw:          payload[off:end],
	}, true
}

// openVerifiedBWV1 builds a zero-copy BWV1Column view over an already
// table-authenticated leaf chunk without recomputing CRC32C.
func openVerifiedBWV1(data []byte) (BWV1Column, bool) {
	if len(data) < bwv1HeaderBytes+bwv1TrailerBytes {
		return BWV1Column{}, false
	}
	firstDiff := int(data[6])
	count := int(binary.LittleEndian.Uint32(data[8:12]))
	minKey := binary.LittleEndian.Uint64(data[12:20])
	maxKey := binary.LittleEndian.Uint64(data[20:28])
	col := BWV1Column{
		count:     count,
		signed:    data[5]&bwv1FlagSigned != 0,
		firstDiff: firstDiff,
		minKey:    minKey,
		maxKey:    maxKey,
	}
	if count > 0 && firstDiff < 8 {
		stored := 8 - firstDiff
		body := data[bwv1HeaderBytes : bwv1HeaderBytes+count*stored]
		for b := firstDiff; b < 8; b++ {
			off := (b - firstDiff) * count
			col.banks[b] = body[off : off+count]
		}
	}
	return col, true
}

// ScanBWV1Count counts rows matching (op, lo, hi) across all leaves using
// per-leaf zone maps to skip disjoint leaves and inline BWV1 MSB-first SIMD
// early-stop on overlapping leaves. Zero allocations warm.
func (v *VPK2TableView) ScanBWV1Count(col int, op BWV1Op, lo, hi int64) (matches uint64, bytesRead uint64, leavesScanned int, leavesPruned int, ok bool) {
	if col < 0 || col >= v.colCount || v.leafCount == 0 {
		return 0, 0, 0, 0, col >= 0 && col < v.colCount
	}
	loK := int64ToOrderedUint64(lo)
	hiK := int64ToOrderedUint64(hi)
	for i := range v.leafCount {
		leaf := v.leafBytes(i)
		rows := int(binary.LittleEndian.Uint32(leaf[8:12]))
		payloadLen := int(binary.LittleEndian.Uint32(leaf[24:28]))
		payload := leaf[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
		de := payload[col*vpk1DirEntryLen : (col+1)*vpk1DirEntryLen]
		if VPK1ColKind(de[0]) != VPK1Int64 {
			return 0, 0, 0, 0, false
		}
		enc := de[1]
		flags := de[2]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		nonNull := binary.LittleEndian.Uint32(de[12:16])
		if nonNull == 0 {
			leavesPruned++
			continue
		}
		cur := off
		if flags&vpk1ColFlagAllValid == 0 {
			cur += (rows + 7) / 8
		}
		minV := int64(binary.LittleEndian.Uint64(payload[cur : cur+8]))
		maxV := int64(binary.LittleEndian.Uint64(payload[cur+8 : cur+16]))
		cur += 24
		// Zone-map prune/bulk-accept before touching column payload.
		z := bwv1ZoneEval(int64ToOrderedUint64(minV), int64ToOrderedUint64(maxV), op, loK, hiK)
		if z < 0 {
			leavesPruned++
			continue
		}
		if z > 0 && flags&vpk1ColFlagAllValid != 0 {
			matches += uint64(rows)
			leavesPruned++
			continue
		}
		if enc == vpk1IntBWV1 {
			bw, valid := openVerifiedBWV1(payload[cur : off+dLen])
			if !valid {
				return 0, 0, 0, 0, false
			}
			m, br := bw.CountInt64(op, lo, hi)
			matches += uint64(m)
			bytesRead += uint64(br)
			leavesScanned++
			continue
		}
		// Fallback for non-BWV1 int64 leaves (e.g. Const/U8/U16/U32/U64).
		var lv VPK1View
		if err := OpenVPK1WithDictInto(leaf, v.schemaHash, v.dict, &lv); err != nil {
			return 0, 0, 0, 0, false
		}
		for r := range rows {
			val, valid := lv.GetInt64(col, r)
			if valid && int64MatchOp(val, op, lo, hi) {
				matches++
			}
		}
		bytesRead += uint64(off + dLen - cur)
		leavesScanned++
	}
	return matches, bytesRead, leavesScanned, leavesPruned, true
}

func bwv1ZoneEval(minKey, maxKey uint64, op BWV1Op, lo, hi uint64) int {
	switch op {
	case BWV1OpEq:
		if lo < minKey || lo > maxKey {
			return -1
		}
		if minKey == maxKey {
			return 1
		}
	case BWV1OpGT:
		if maxKey <= lo {
			return -1
		}
		if minKey > lo {
			return 1
		}
	case BWV1OpGE:
		if maxKey < lo {
			return -1
		}
		if minKey >= lo {
			return 1
		}
	case BWV1OpLT:
		if minKey >= lo {
			return -1
		}
		if maxKey < lo {
			return 1
		}
	case BWV1OpLE:
		if minKey > lo {
			return -1
		}
		if maxKey <= lo {
			return 1
		}
	case BWV1OpBetween:
		if lo > hi || maxKey < lo || minKey > hi {
			return -1
		}
		if minKey >= lo && maxKey <= hi {
			return 1
		}
	}
	return 0
}

func int64MatchOp(v int64, op BWV1Op, lo, hi int64) bool {
	switch op {
	case BWV1OpEq:
		return v == lo
	case BWV1OpGT:
		return v > lo
	case BWV1OpGE:
		return v >= lo
	case BWV1OpLT:
		return v < lo
	case BWV1OpLE:
		return v <= lo
	case BWV1OpBetween:
		return v >= lo && v <= hi
	default:
		return false
	}
}

// ScanALPFloat64Count counts float64 values in [lo, hi] across all leaves using
// per-leaf zone maps and ALP compressed-integer range counting (zero float
// multiplies, zero heap allocations warm).
func (v *VPK2TableView) ScanALPFloat64Count(col int, lo, hi float64, loIncl, hiIncl bool) (matches uint64, leavesScanned int, leavesPruned int, ok bool) {
	if col < 0 || col >= v.colCount {
		return 0, 0, 0, false
	}
	if v.leafCount == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, 0, v.leafCount, true
	}
	var av ALPView
	for i := range v.leafCount {
		leaf := v.leafBytes(i)
		rows := int(binary.LittleEndian.Uint32(leaf[8:12]))
		payloadLen := int(binary.LittleEndian.Uint32(leaf[24:28]))
		payload := leaf[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
		de := payload[col*vpk1DirEntryLen : (col+1)*vpk1DirEntryLen]
		if VPK1ColKind(de[0]) != VPK1Float64 {
			return 0, 0, 0, false
		}
		enc := de[1]
		flags := de[2]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		nonNull := binary.LittleEndian.Uint32(de[12:16])
		if nonNull == 0 {
			leavesPruned++
			continue
		}
		cur := off
		allValid := flags&vpk1ColFlagAllValid != 0
		if !allValid {
			cur += (rows + 7) / 8
		}
		minV := math.Float64frombits(binary.LittleEndian.Uint64(payload[cur : cur+8]))
		maxV := math.Float64frombits(binary.LittleEndian.Uint64(payload[cur+8 : cur+16]))
		cur += 24
		// Zone-map skip when bounds are non-NaN and disjoint from [lo, hi].
		if !math.IsNaN(minV) && !math.IsNaN(maxV) {
			if (maxV < lo || (maxV == lo && !loIncl)) || (minV > hi || (minV == hi && !hiIncl)) {
				leavesPruned++
				continue
			}
		}
		if enc == vpk1FloatALP {
			rest, err := OpenALP(payload[cur:off+dLen], &av)
			if err != nil || len(rest) != 0 {
				return 0, 0, 0, false
			}
			m, err := av.CountALPFloat64Range(lo, hi, loIncl, hiIncl)
			if err != nil {
				return 0, 0, 0, false
			}
			matches += uint64(m)
			leavesScanned++
			continue
		}
		if enc == vpk1FloatConst {
			val := math.Float64frombits(binary.LittleEndian.Uint64(payload[cur : cur+8]))
			if alpInFloatRange(val, lo, hi, loIncl, hiIncl) {
				matches += uint64(nonNull)
			}
			leavesPruned++
			continue
		}
		// Raw float64 fallback.
		var nullBmp []byte
		if !allValid {
			nullBmp = payload[off : off+(rows+7)/8]
		}
		body := payload[cur : off+dLen]
		for r := range rows {
			if !allValid && nullBmp[r>>3]&(byte(1)<<uint(r&7)) == 0 {
				continue
			}
			val := math.Float64frombits(binary.LittleEndian.Uint64(body[r*8 : r*8+8]))
			if alpInFloatRange(val, lo, hi, loIncl, hiIncl) {
				matches++
			}
		}
		leavesScanned++
	}
	return matches, leavesScanned, leavesPruned, true
}

// LookupFloat64 fetches a single float64 value by global PK lookup with zero
// allocations warm.
func (v *VPK2TableView) LookupFloat64(pk int64, col int) (float64, bool) {
	_, leafIdx, localRow, ok := v.LookupPK(pk)
	if !ok {
		return 0, false
	}
	ch, ok := v.LeafRawColumnChunk(leafIdx, col)
	if !ok || ch.Kind != VPK1Float64 {
		return 0, false
	}
	if ch.NullBitmap != nil && ch.NullBitmap[localRow>>3]&(byte(1)<<uint(localRow&7)) == 0 {
		return 0, false
	}
	switch ch.Encoding {
	case vpk1FloatConst:
		return math.Float64frombits(binary.LittleEndian.Uint64(ch.Data[:8])), true
	case vpk1FloatALP:
		var av ALPView
		if _, err := OpenALP(ch.Data, &av); err != nil {
			return 0, false
		}
		return decodeALPFloat64At(&av, localRow), true
	default:
		return math.Float64frombits(binary.LittleEndian.Uint64(ch.Data[localRow*8 : localRow*8+8])), true
	}
}

func decodeALPFloat64At(av *ALPView, row int) float64 {
	if av.mode == ALPModeFloat64Raw {
		return math.Float64frombits(binary.LittleEndian.Uint64(av.raw[row*8:]))
	}
	if excIdx := av.findExcIndex(uint32(row)); excIdx >= 0 {
		return math.Float64frombits(binary.LittleEndian.Uint64(av.excBits[excIdx*8:]))
	}
	w := int(av.width)
	if av.mode == ALPModeFloat64FOR {
		grp := row &^ 7
		lane := row & 7
		var buf [8]int64
		n := min(8, av.rows-grp)
		at := (grp >> 3) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], av.packed[at:at+bn], av.base, w)
		return alpDecodeScalar(buf[lane], av.exp, av.fac)
	}
	val := av.base
	var buf [64]int64
	for start := 0; start < row; start += len(buf) {
		n := min(len(buf), row-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], av.packed[at:at+bn], av.dBase, w)
		for i := range n {
			val += buf[i]
		}
	}
	return alpDecodeScalar(val, av.exp, av.fac)
}

// LookupStringInto appends a string cell for pk directly into dst with zero
// allocations warm when backed by the table-shared VPKTableDict.
func (v *VPK2TableView) LookupStringInto(pk int64, col int, dst []byte) ([]byte, bool) {
	_, leafIdx, localRow, ok := v.LookupPK(pk)
	if !ok {
		return dst, false
	}
	ch, ok := v.LeafRawColumnChunk(leafIdx, col)
	if !ok || ch.Kind != VPK1String {
		return dst, false
	}
	if ch.NullBitmap != nil && ch.NullBitmap[localRow>>3]&(byte(1)<<uint(localRow&7)) == 0 {
		return dst, false
	}
	switch ch.Encoding {
	case vpk1StrSharedFSST:
		if v.dict == nil || v.dict.ID() != ch.DictID {
			return dst, false
		}
		idx, data, err := parseRawOffsets(ch.Data[8:], ch.Rows)
		if err != nil {
			return dst, false
		}
		s, e, err := idx.rowSpan(localRow, len(data))
		if err != nil {
			return dst, false
		}
		return fsstDecodeWithTables(dst, data[s:e], &v.dict.dec.syms, &v.dict.dec.lens), true
	case vpk1StrFSST:
		dec, offsets, data, cachedOK, err := lookupOrCacheFSSTDecoder(ch.Data[structuralHdrLen:], ch.Rows)
		if cachedOK && err == nil {
			s, e, err2 := offsets.rowSpan(localRow, len(data))
			if err2 == nil {
				return fsstDecodeWithTables(dst, data[s:e], &dec.syms, &dec.lens), true
			}
		}
		var sc StructuralColumn
		if err := openStructuralColumnInto(&sc, ch.Data, false); err != nil {
			return dst, false
		}
		out, err := sc.DecodeRow(dst, localRow)
		if err != nil {
			return dst, false
		}
		return out, true
	case vpk1StrDict8, vpk1StrDict16:
		dictCount := int(binary.LittleEndian.Uint16(ch.Data[:2]))
		offStart := 2
		bytesOff := offStart + (dictCount+1)*4
		bytesLen := int(binary.LittleEndian.Uint32(ch.Data[offStart+dictCount*4:]))
		codesOff := bytesOff + bytesLen
		var code int
		if ch.Encoding == vpk1StrDict8 {
			code = int(ch.Data[codesOff+localRow])
		} else {
			code = int(binary.LittleEndian.Uint16(ch.Data[codesOff+localRow*2:]))
		}
		if code >= dictCount {
			return dst, false
		}
		s := binary.LittleEndian.Uint32(ch.Data[offStart+code*4:])
		e := binary.LittleEndian.Uint32(ch.Data[offStart+(code+1)*4:])
		return append(dst, ch.Data[bytesOff+int(s):bytesOff+int(e)]...), true
	case vpk1StrRaw:
		offBytes := (ch.Rows + 1) * 4
		s := binary.LittleEndian.Uint32(ch.Data[localRow*4:])
		e := binary.LittleEndian.Uint32(ch.Data[(localRow+1)*4:])
		return append(dst, ch.Data[offBytes+int(s):offBytes+int(e)]...), true
	default:
		return dst, false
	}
}

// LookupInt64 fetches a single int64 cell by PK using zero-alloc BWV1 or
// fixed-width decode.
func (v *VPK2TableView) LookupInt64(pk int64, col int) (int64, bool) {
	_, leafIdx, localRow, ok := v.LookupPK(pk)
	if !ok {
		return 0, false
	}
	ch, ok := v.LeafRawColumnChunk(leafIdx, col)
	if !ok || ch.Kind != VPK1Int64 {
		return 0, false
	}
	if ch.NullBitmap != nil && ch.NullBitmap[localRow>>3]&(byte(1)<<uint(localRow&7)) == 0 {
		return 0, false
	}
	if ch.Encoding == vpk1IntBWV1 {
		bw, valid := openVerifiedBWV1(ch.Data)
		if !valid {
			return 0, false
		}
		return bw.DecodeInt64At(localRow), true
	}
	if ch.Encoding == vpk1IntConst {
		return int64(binary.LittleEndian.Uint64(ch.Raw[len(ch.Raw)-8:])), true
	}
	// baseInt is the 8 bytes immediately preceding ch.Data inside ch.Raw.
	baseOff := len(ch.Raw) - len(ch.Data) - 8
	base := int64(binary.LittleEndian.Uint64(ch.Raw[baseOff : baseOff+8]))
	return pkValAt(ch.Data, ch.Encoding, base, localRow)
}
