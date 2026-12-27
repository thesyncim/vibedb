package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	vpk1Magic0       = 'V'
	vpk1Magic1       = 'P'
	vpk1Magic2       = 'K'
	vpk1Magic3       = '1'
	vpk1Version      = 1
	vpk1HeaderLen    = 32
	vpk1DirEntryLen  = 16
	vpk1TrailerLen   = 4
	vpk1AnchorStride = 64
	vpk1AnchorBytes  = 16
	vpk1MaxCols      = 64
	vpk1MaxRows      = 1 << 20 // 1M rows per leaf safety bound

	vpk1FlagHasPK uint8 = 1 << 0

	vpk1ColFlagAllValid   uint8 = 1 << 0
	vpk1ColFlagHasZoneMap uint8 = 1 << 1

	vpk1IntConst       uint8 = 0
	vpk1IntU8          uint8 = 1
	vpk1IntU16         uint8 = 2
	vpk1IntU32         uint8 = 3
	vpk1IntU64         uint8 = 4
	vpk1IntBitpack     uint8 = 5
	vpk1IntBWV1        uint8 = 6
	vpk1IntDoubleDelta uint8 = 7

	vpk1FloatRaw     uint8 = 0
	vpk1FloatConst   uint8 = 1
	vpk1FloatALP     uint8 = 2
	vpk1FloatGorilla uint8 = 3

	vpk1BoolBitset uint8 = 0

	vpk1StrRaw        uint8 = 0
	vpk1StrDict8      uint8 = 1
	vpk1StrDict16     uint8 = 2
	vpk1StrFSST       uint8 = 3
	vpk1StrSharedFSST uint8 = 4

	vpkTableDictMagic0  = 'V'
	vpkTableDictMagic1  = 'P'
	vpkTableDictMagic2  = 'T'
	vpkTableDictMagic3  = 'D'
	vpkTableDictVersion = 1
	vpkTableDictHdrLen  = 20
	vpkTableDictCRCLen  = 4
)

// Public encoding tags exposed via RawColumnChunk for zero-transcode consumers.
const (
	VPK1EncIntConst       = vpk1IntConst
	VPK1EncIntU8          = vpk1IntU8
	VPK1EncIntU16         = vpk1IntU16
	VPK1EncIntU32         = vpk1IntU32
	VPK1EncIntU64         = vpk1IntU64
	VPK1EncIntBWV1        = vpk1IntBWV1
	VPK1EncIntDoubleDelta = vpk1IntDoubleDelta

	VPK1EncFloatRaw     = vpk1FloatRaw
	VPK1EncFloatConst   = vpk1FloatConst
	VPK1EncFloatALP     = vpk1FloatALP
	VPK1EncFloatGorilla = vpk1FloatGorilla

	VPK1EncBoolBitset = vpk1BoolBitset

	VPK1EncStrRaw        = vpk1StrRaw
	VPK1EncStrFSST       = vpk1StrFSST
	VPK1EncStrSharedFSST = vpk1StrSharedFSST
)

var (
	vpk1CRCTable = crc32c.Table

	// ErrVPK1Corrupt is returned on any magic, version, bounds, CRC32C, or encoding mismatch.
	ErrVPK1Corrupt = errors.New("storeio: corrupt VPK1 binary leaf")
	// ErrVPK1SchemaMismatch is returned when a leaf's schema hash differs from the caller's.
	ErrVPK1SchemaMismatch = errors.New("storeio: VPK1 schema hash mismatch")
	// ErrVPK1InvalidInput is returned when encoding inputs violate schema or PK ordering.
	ErrVPK1InvalidInput = errors.New("storeio: invalid VPK1 encode input")
	// ErrVPK1DictMismatch is returned when a shared-FSST column requires a missing or different VPKTableDict.
	ErrVPK1DictMismatch = errors.New("storeio: VPK1 shared dictionary mismatch")
)

// VPKTableDict is an immutable, CRC32C-authenticated table-shared FSST string
// dictionary that leaves can reference by 64-bit ID instead of embedding a
// per-leaf symbol table.
type VPKTableDict struct {
	id  uint64
	enc fsstTable
	dec fsstDecoder
}

// ID returns the deterministic 64-bit FNV-1a identifier for this dictionary.
func (d *VPKTableDict) ID() uint64 {
	if d == nil {
		return 0
	}
	return d.id
}

// SymCount returns the number of FSST symbols stored in this dictionary.
func (d *VPKTableDict) SymCount() int {
	if d == nil {
		return 0
	}
	return d.dec.symCnt
}

func vpkTableDictID(t *fsstTable) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	mixB := func(b byte) {
		h ^= uint64(b)
		h *= prime64
	}
	mixB(byte(t.count))
	for i := range t.count {
		mixB(t.lens[i])
	}
	for i := range t.count {
		v := t.vals[i]
		for b := range int(t.lens[i]) {
			mixB(byte(v >> (b * 8)))
		}
	}
	return h
}

func vpkPopulateDictDecoder(d *VPKTableDict) {
	d.dec.symCnt = d.enc.count
	for i := range d.enc.count {
		d.dec.syms[i] = d.enc.vals[i]
		d.dec.lens[i] = d.enc.lens[i]
	}
	clear(d.dec.syms[d.enc.count:])
	clear(d.dec.lens[d.enc.count:])
}

// BuildVPKTableDict trains an immutable table-shared FSST dictionary from a
// representative sample of string rows using the reusable scratch inside sc.
func BuildVPKTableDict(rows [][]byte, sc *VPK1EncodeScratch) (*VPKTableDict, error) {
	if len(rows) == 0 {
		return nil, ErrVPK1InvalidInput
	}
	if sc == nil {
		sc = &VPK1EncodeScratch{}
	}
	sample := buildFSSTSampleInto(sc.fsst.sample[:0], rows)
	sc.fsst.sample = sample
	if len(sample) == 0 {
		return nil, ErrVPK1InvalidInput
	}
	table := trainFSSTInto(sample, &sc.fsst)
	if table.count == 0 {
		return nil, ErrVPK1InvalidInput
	}
	d := &VPKTableDict{
		id:  vpkTableDictID(table),
		enc: *table,
	}
	vpkPopulateDictDecoder(d)
	return d, nil
}

// MarshalAppend appends the self-contained, CRC32C-authenticated binary
// representation of d into dst.
func (d *VPKTableDict) MarshalAppend(dst []byte) []byte {
	if d == nil {
		return dst
	}
	symCnt := d.enc.count
	symBytes := 0
	for i := range symCnt {
		symBytes += int(d.enc.lens[i])
	}
	total := vpkTableDictHdrLen + symCnt + symBytes + vpkTableDictCRCLen
	start := len(dst)
	if cap(dst)-start < total {
		nd := make([]byte, start, max(cap(dst)*2, start+total))
		copy(nd, dst)
		dst = nd
	}
	dst = dst[:start+total]
	dst[start] = vpkTableDictMagic0
	dst[start+1] = vpkTableDictMagic1
	dst[start+2] = vpkTableDictMagic2
	dst[start+3] = vpkTableDictMagic3
	dst[start+4] = vpkTableDictVersion
	dst[start+5] = uint8(symCnt)
	dst[start+6] = 0
	dst[start+7] = 0
	binary.LittleEndian.PutUint64(dst[start+8:start+16], d.id)
	binary.LittleEndian.PutUint32(dst[start+16:start+20], uint32(symBytes))
	pos := start + vpkTableDictHdrLen
	for i := range symCnt {
		dst[pos] = d.enc.lens[i]
		pos++
	}
	for i := range symCnt {
		v := d.enc.vals[i]
		for b := range int(d.enc.lens[i]) {
			dst[pos] = byte(v >> (b * 8))
			pos++
		}
	}
	crc := crc32.Checksum(dst[start:pos], vpk1CRCTable)
	binary.LittleEndian.PutUint32(dst[pos:pos+vpkTableDictCRCLen], crc)
	return dst
}

// UnmarshalVPKTableDict strictly validates magic, version, reserved bytes,
// symbol bounds, trailing bytes, Castagnoli CRC32C, and dictionary ID.
func UnmarshalVPKTableDict(src []byte) (*VPKTableDict, error) {
	if len(src) < vpkTableDictHdrLen+vpkTableDictCRCLen {
		return nil, ErrVPK1Corrupt
	}
	if src[0] != vpkTableDictMagic0 || src[1] != vpkTableDictMagic1 ||
		src[2] != vpkTableDictMagic2 || src[3] != vpkTableDictMagic3 {
		return nil, ErrVPK1Corrupt
	}
	if src[4] != vpkTableDictVersion || src[6] != 0 || src[7] != 0 {
		return nil, ErrVPK1Corrupt
	}
	symCnt := int(src[5])
	if symCnt == 0 || symCnt > fsstMaxSymbols {
		return nil, ErrVPK1Corrupt
	}
	storedID := binary.LittleEndian.Uint64(src[8:16])
	symBytesLen := int(binary.LittleEndian.Uint32(src[16:20]))
	wantLen := uint64(vpkTableDictHdrLen) + uint64(symCnt) + uint64(symBytesLen) + uint64(vpkTableDictCRCLen)
	if wantLen != uint64(len(src)) {
		return nil, ErrVPK1Corrupt
	}
	crcOff := len(src) - vpkTableDictCRCLen
	wantCRC := binary.LittleEndian.Uint32(src[crcOff:])
	if crc32.Checksum(src[:crcOff], vpk1CRCTable) != wantCRC {
		return nil, ErrVPK1Corrupt
	}
	lens := src[vpkTableDictHdrLen : vpkTableDictHdrLen+symCnt]
	symBytes := src[vpkTableDictHdrLen+symCnt : crcOff]
	totalBytes := 0
	for _, l := range lens {
		if l == 0 || l > fsstMaxSymLen {
			return nil, ErrVPK1Corrupt
		}
		totalBytes += int(l)
	}
	if totalBytes != symBytesLen {
		return nil, ErrVPK1Corrupt
	}
	d := &VPKTableDict{}
	d.enc.reset()
	pos := 0
	for _, l := range lens {
		v := loadUpTo8(symBytes[pos : pos+int(l)])
		if !d.enc.add(fsstSymbol{val: v, len: l}) {
			return nil, ErrVPK1Corrupt
		}
		pos += int(l)
	}
	d.id = vpkTableDictID(&d.enc)
	if d.id != storedID {
		return nil, ErrVPK1Corrupt
	}
	vpkPopulateDictDecoder(d)
	return d, nil
}

// VPK1ColKind identifies one typed column inside a VPK1 binary relational leaf.
type VPK1ColKind uint8

const (
	VPK1Int64 VPK1ColKind = iota + 1
	VPK1Float64
	VPK1Bool
	VPK1String
)

// VPK1ColSchema describes one column's name and physical type.
type VPK1ColSchema struct {
	Name string
	Kind VPK1ColKind
}

// VPK1Schema is the fixed schema header authenticated via 64-bit FNV-1a hash.
type VPK1Schema struct {
	Cols []VPK1ColSchema
}

// Hash computes a deterministic 64-bit FNV-1a hash over column count, kinds, and names.
func (s VPK1Schema) Hash() uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	mixB := func(b byte) {
		h ^= uint64(b)
		h *= prime64
	}
	mixU32 := func(v uint32) {
		mixB(byte(v))
		mixB(byte(v >> 8))
		mixB(byte(v >> 16))
		mixB(byte(v >> 24))
	}
	mixU32(uint32(len(s.Cols)))
	for _, c := range s.Cols {
		mixB(byte(c.Kind))
		mixU32(uint32(len(c.Name)))
		for i := range len(c.Name) {
			mixB(c.Name[i])
		}
	}
	return h
}

// --- Zero-Copy Fail-Closed Reader --------------------------------------------

type vpk1ColMeta struct {
	kind         VPK1ColKind
	enc          uint8
	flags        uint8
	bitWidth     uint8
	nonNullCount uint32
	nullOff      uint32
	bodyOff      uint32
	dataEnd      uint32
	minInt       int64
	maxInt       int64
	sumInt       int64
	baseInt      int64
	minFloat     float64
	maxFloat     float64
	sumFloat     float64
	dictCount    uint32
	dictOffStart uint32
	dictBytesOff uint32
	dictBytesLen uint32
	codesOff     uint32
	rawOffStart  uint32
	rawBytesOff  uint32
	rawBytesLen  uint32
	dictID       uint64
	sharedOff    rawOffsetIndex
	sharedData   []byte
	alp          ALPView
	bwv1         BWV1Column
}

// VPK1RawChunk exposes zero-copy, zero-transcode read-only metadata and raw
// encoded bytes for one column inside an authenticated VPK1/VPK2 leaf.
type VPK1RawChunk struct {
	Kind         VPK1ColKind
	Encoding     uint8
	Flags        uint8
	BitWidth     uint8
	Rows         int
	NonNullCount uint32
	DictID       uint64
	NullBitmap   []byte // nil when all rows are non-null
	Data         []byte // encoded column body (after optional null bitmap and zone map)
	Raw          []byte // full column slice from the leaf payload
}

// VPK1View is a zero-copy, fail-closed, pointer-free (except borrowed raw
// slices and optional immutable table dictionary) reader over an authenticated
// VPK1/VPK2 binary relational leaf.
type VPK1View struct {
	raw         []byte
	payload     []byte
	tableDict   *VPKTableDict
	schemaHash  uint64
	rows        int
	colCount    int
	hasPK       bool
	anchorOff   int
	anchorCount int
	cols        [vpk1MaxCols]vpk1ColMeta
}

// RawColumnChunk returns read-only metadata and zero-copy encoded column bytes
// for col without transcoding or allocating.
func (v *VPK1View) RawColumnChunk(col int) (VPK1RawChunk, bool) {
	if col < 0 || col >= v.colCount {
		return VPK1RawChunk{}, false
	}
	cm := &v.cols[col]
	var nullBmp []byte
	if cm.flags&vpk1ColFlagAllValid == 0 {
		nullBytes := (v.rows + 7) / 8
		nullBmp = v.payload[int(cm.nullOff) : int(cm.nullOff)+nullBytes]
	}
	return VPK1RawChunk{
		Kind:         cm.kind,
		Encoding:     cm.enc,
		Flags:        cm.flags,
		BitWidth:     cm.bitWidth,
		Rows:         v.rows,
		NonNullCount: cm.nonNullCount,
		DictID:       cm.dictID,
		NullBitmap:   nullBmp,
		Data:         v.payload[cm.bodyOff:cm.dataEnd],
		Raw:          v.payload[cm.nullOff:cm.dataEnd],
	}, true
}

// Rows returns the leaf's row count.
func (v *VPK1View) Rows() int { return v.rows }

// ColCount returns the leaf's column count.
func (v *VPK1View) ColCount() int { return v.colCount }

// SchemaHash returns the authenticated 64-bit FNV-1a schema hash.
func (v *VPK1View) SchemaHash() uint64 { return v.schemaHash }

// OpenVPK1Into strictly validates magic, version, bounds, trailing bytes,
// Castagnoli CRC32C, schema hash (when expectedSchemaHash != 0), every column
// directory entry, and every encoding sub-section before populating dst.
func OpenVPK1Into(src []byte, expectedSchemaHash uint64, dst *VPK1View) error {
	return OpenVPK1WithDictInto(src, expectedSchemaHash, nil, dst)
}

// OpenVPK1WithDictInto is like OpenVPK1Into and supplies an immutable
// table-shared FSST dictionary used to validate and decode shared-FSST string
// columns. Returns ErrVPK1DictMismatch if a leaf references a missing or
// different dictionary ID.
func OpenVPK1WithDictInto(src []byte, expectedSchemaHash uint64, dict *VPKTableDict, dst *VPK1View) error {
	if dst == nil {
		return ErrVPK1Corrupt
	}
	*dst = VPK1View{}
	if len(src) < vpk1HeaderLen+vpk1TrailerLen {
		return ErrVPK1Corrupt
	}
	if src[0] != vpk1Magic0 || src[1] != vpk1Magic1 || src[2] != vpk1Magic2 || src[3] != vpk1Magic3 {
		return ErrVPK1Corrupt
	}
	if src[4] != vpk1Version {
		return ErrVPK1Corrupt
	}
	hFlags := src[5]
	if hFlags&^vpk1FlagHasPK != 0 {
		return ErrVPK1Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	schemaHash := binary.LittleEndian.Uint64(src[12:20])
	reserved := binary.LittleEndian.Uint32(src[20:24])
	payloadLen := int(binary.LittleEndian.Uint32(src[24:28]))
	anchorCount := int(binary.LittleEndian.Uint16(src[28:30]))
	anchorRes := binary.LittleEndian.Uint16(src[30:32])
	if colCount <= 0 || colCount > vpk1MaxCols || rowsU > vpk1MaxRows || reserved != 0 || anchorRes != 0 {
		return ErrVPK1Corrupt
	}
	if uint64(vpk1HeaderLen)+uint64(payloadLen)+uint64(vpk1TrailerLen) != uint64(len(src)) {
		return ErrVPK1Corrupt // catches truncation AND trailing bytes
	}
	wantCRC := binary.LittleEndian.Uint32(src[vpk1HeaderLen+payloadLen:])
	gotCRC := crc32.Checksum(src[:vpk1HeaderLen+payloadLen], vpk1CRCTable)
	if gotCRC != wantCRC {
		return ErrVPK1Corrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return ErrVPK1SchemaMismatch
	}
	rows := int(rowsU)
	payload := src[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
	dirBytes := colCount * vpk1DirEntryLen
	if payloadLen < dirBytes {
		return ErrVPK1Corrupt
	}
	anchorBytes := anchorCount * vpk1AnchorBytes
	if anchorBytes > payloadLen-dirBytes {
		return ErrVPK1Corrupt
	}
	hasPK := hFlags&vpk1FlagHasPK != 0
	if hasPK && rows > 0 {
		wantAnchors := (rows + vpk1AnchorStride - 1) / vpk1AnchorStride
		if anchorCount != wantAnchors {
			return ErrVPK1Corrupt
		}
	} else if anchorCount != 0 {
		return ErrVPK1Corrupt
	}
	dataLimit := payloadLen - anchorBytes
	nullBmpBytes := (rows + 7) / 8

	for i := range colCount {
		de := payload[i*vpk1DirEntryLen : (i+1)*vpk1DirEntryLen]
		kind := VPK1ColKind(de[0])
		enc := de[1]
		flags := de[2]
		bw := de[3]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		nonNull := binary.LittleEndian.Uint32(de[12:16])
		if flags&^(vpk1ColFlagAllValid|vpk1ColFlagHasZoneMap) != 0 {
			return ErrVPK1Corrupt
		}
		if off < dirBytes || dLen < 0 || uint64(off)+uint64(dLen) > uint64(dataLimit) || int(nonNull) > rows {
			return ErrVPK1Corrupt
		}
		end := off + dLen
		cur := off
		cm := vpk1ColMeta{
			kind:         kind,
			enc:          enc,
			flags:        flags,
			bitWidth:     bw,
			nonNullCount: nonNull,
			nullOff:      uint32(off),
			dataEnd:      uint32(end),
		}
		if flags&vpk1ColFlagAllValid == 0 {
			if cur+nullBmpBytes > end {
				return ErrVPK1Corrupt
			}
			bmp := payload[cur : cur+nullBmpBytes]
			if rows > 0 && rows&7 != 0 {
				tailMask := byte((1 << uint(rows&7)) - 1)
				if bmp[nullBmpBytes-1]&^tailMask != 0 {
					return ErrVPK1Corrupt
				}
			}
			if popcountBytesSIMD(bmp) != uint64(nonNull) {
				return ErrVPK1Corrupt
			}
			cur += nullBmpBytes
		} else if int(nonNull) != rows {
			return ErrVPK1Corrupt
		}
		cm.bodyOff = uint32(cur)
		switch kind {
		case VPK1Int64:
			if flags&vpk1ColFlagHasZoneMap == 0 || cur+24 > end {
				return ErrVPK1Corrupt
			}
			cm.minInt = int64(binary.LittleEndian.Uint64(payload[cur:]))
			cm.maxInt = int64(binary.LittleEndian.Uint64(payload[cur+8:]))
			cm.sumInt = int64(binary.LittleEndian.Uint64(payload[cur+16:]))
			cur += 24
			if nonNull == 0 {
				if enc != vpk1IntConst || cur != end {
					return ErrVPK1Corrupt
				}
				break
			}
			if cm.minInt > cm.maxInt {
				return ErrVPK1Corrupt
			}
			if enc == vpk1IntBWV1 {
				if flags&vpk1ColFlagAllValid == 0 {
					return ErrVPK1Corrupt
				}
				bwv1, err := OpenBWV1View(payload[cur:end])
				if err != nil || !bwv1.Signed() || bwv1.Count() != rows {
					return ErrVPK1Corrupt
				}
				wantMinKey := uint64(cm.minInt) ^ (1 << 63)
				wantMaxKey := uint64(cm.maxInt) ^ (1 << 63)
				gotMinKey, gotMaxKey := bwv1.MinMaxKeys()
				if gotMinKey != wantMinKey || gotMaxKey != wantMaxKey || bw != uint8(bwv1.StoredBanks()) {
					return ErrVPK1Corrupt
				}
				cm.bwv1 = bwv1
				cm.bodyOff = uint32(cur)
				break
			}
			if enc == vpk1IntDoubleDelta {
				if flags&vpk1ColFlagAllValid == 0 || rows < 3 || cur+25 > end {
					return ErrVPK1Corrupt
				}
				w := int(payload[cur+24])
				if w > 64 || w != int(bw) || cur+25+cascadePackedBytes(rows-2, w) != end {
					return ErrVPK1Corrupt
				}
				cm.bodyOff = uint32(cur)
				break
			}
			if cur+8 > end {
				return ErrVPK1Corrupt
			}
			cm.baseInt = int64(binary.LittleEndian.Uint64(payload[cur:]))
			cur += 8
			cm.bodyOff = uint32(cur)
			var need int
			switch enc {
			case vpk1IntConst:
				need = 0
			case vpk1IntU8:
				need = rows
			case vpk1IntU16:
				need = rows * 2
			case vpk1IntU32:
				need = rows * 4
			case vpk1IntU64:
				need = rows * 8
			default:
				return ErrVPK1Corrupt
			}
			if cur+need != end {
				return ErrVPK1Corrupt
			}

		case VPK1Float64:
			if flags&vpk1ColFlagHasZoneMap == 0 || cur+24 > end {
				return ErrVPK1Corrupt
			}
			cm.minFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur:]))
			cm.maxFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur+8:]))
			cm.sumFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur+16:]))
			cur += 24
			cm.bodyOff = uint32(cur)
			if nonNull == 0 {
				if enc != vpk1FloatConst || cur != end {
					return ErrVPK1Corrupt
				}
				break
			}
			switch enc {
			case vpk1FloatConst:
				if cur+8 != end {
					return ErrVPK1Corrupt
				}
			case vpk1FloatRaw:
				if cur+rows*8 != end {
					return ErrVPK1Corrupt
				}
			case vpk1FloatALP:
				if flags&vpk1ColFlagAllValid == 0 {
					return ErrVPK1Corrupt
				}
				rest, err := OpenALP(payload[cur:end], &cm.alp)
				if err != nil || len(rest) != 0 || cm.alp.Rows() != rows || cm.alp.Mode() >= ALPModeDecimalRaw {
					return ErrVPK1Corrupt
				}
			case vpk1FloatGorilla:
				if flags&vpk1ColFlagAllValid == 0 || validateGorillaStream(payload[cur:end], rows) != nil {
					return ErrVPK1Corrupt
				}
			default:
				return ErrVPK1Corrupt
			}

		case VPK1Bool:
			if enc != vpk1BoolBitset || cur+nullBmpBytes != end {
				return ErrVPK1Corrupt
			}

		case VPK1String:
			switch enc {
			case vpk1StrFSST:
				if flags&vpk1ColFlagAllValid == 0 {
					return ErrVPK1Corrupt
				}
				var sc StructuralColumn
				if err := DecodeStructuralColumnInto(&sc, payload[cur:end]); err != nil || sc.Kind() != StructuralFSST || sc.Len() != rows {
					return ErrVPK1Corrupt
				}
			case vpk1StrSharedFSST:
				if flags&vpk1ColFlagAllValid == 0 || cur+8 > end {
					return ErrVPK1Corrupt
				}
				dictID := binary.LittleEndian.Uint64(payload[cur:])
				if dict == nil || dict.id != dictID {
					return ErrVPK1DictMismatch
				}
				idx, data, err := parseRawOffsets(payload[cur+8:end], rows)
				if err != nil || idx.validate(len(data)) != nil {
					return ErrVPK1Corrupt
				}
				symCnt := dict.dec.symCnt
				for row := range rows {
					s, e, err := idx.rowSpan(row, len(data))
					if err != nil {
						return ErrVPK1Corrupt
					}
					p := s
					for p < e {
						code := data[p]
						if code == fsstEscapeCode {
							if p+1 >= e {
								return ErrVPK1Corrupt
							}
							p += 2
							continue
						}
						if int(code) >= symCnt {
							return ErrVPK1Corrupt
						}
						p++
					}
				}
				cm.dictID = dictID
				cm.sharedOff = idx
				cm.sharedData = data
			case vpk1StrDict8, vpk1StrDict16:
				if cur+2 > end {
					return ErrVPK1Corrupt
				}
				dictCount := int(binary.LittleEndian.Uint16(payload[cur:]))
				if enc == vpk1StrDict8 && dictCount > 256 {
					return ErrVPK1Corrupt
				}
				cur += 2
				offBytes := (dictCount + 1) * 4
				if cur+offBytes > end {
					return ErrVPK1Corrupt
				}
				offStart := cur
				prev := uint32(0)
				for d := range dictCount + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+d*4:])
					if d == 0 && v != 0 {
						return ErrVPK1Corrupt
					}
					if v < prev {
						return ErrVPK1Corrupt
					}
					prev = v
				}
				cur += offBytes
				bytesLen := int(prev)
				codeBytes := rows
				if enc == vpk1StrDict16 {
					codeBytes = rows * 2
				}
				if uint64(cur)+uint64(bytesLen)+uint64(codeBytes) != uint64(end) {
					return ErrVPK1Corrupt
				}
				codesOff := cur + bytesLen
				if dictCount == 0 && nonNull > 0 {
					return ErrVPK1Corrupt
				}
				if dictCount > 0 {
					if enc == vpk1StrDict8 {
						for r := range rows {
							if flags&vpk1ColFlagAllValid == 0 && payload[off+(r>>3)]&(byte(1)<<uint(r&7)) == 0 {
								continue
							}
							if int(payload[codesOff+r]) >= dictCount {
								return ErrVPK1Corrupt
							}
						}
					} else {
						for r := range rows {
							if flags&vpk1ColFlagAllValid == 0 && payload[off+(r>>3)]&(byte(1)<<uint(r&7)) == 0 {
								continue
							}
							if int(binary.LittleEndian.Uint16(payload[codesOff+r*2:])) >= dictCount {
								return ErrVPK1Corrupt
							}
						}
					}
				}
				cm.dictCount = uint32(dictCount)
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(cur)
				cm.dictBytesLen = prev
				cm.codesOff = uint32(codesOff)
			case vpk1StrRaw:
				offBytes := (rows + 1) * 4
				if cur+offBytes > end {
					return ErrVPK1Corrupt
				}
				offStart := cur
				prev := uint32(0)
				for r := range rows + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+r*4:])
					if r == 0 && v != 0 {
						return ErrVPK1Corrupt
					}
					if v < prev {
						return ErrVPK1Corrupt
					}
					prev = v
				}
				cur += offBytes
				if uint64(cur)+uint64(prev) != uint64(end) {
					return ErrVPK1Corrupt
				}
				cm.rawOffStart = uint32(offStart)
				cm.rawBytesOff = uint32(cur)
				cm.rawBytesLen = prev
			default:
				return ErrVPK1Corrupt
			}
		default:
			return ErrVPK1Corrupt
		}
		dst.cols[i] = cm
	}

	if hasPK && (dst.cols[0].kind != VPK1Int64 || dst.cols[0].flags&vpk1ColFlagAllValid == 0) {
		return ErrVPK1Corrupt
	}
	if anchorCount > 0 {
		var prevRow uint32
		var prevKey int64
		for a := range anchorCount {
			ap := payload[dataLimit+a*vpk1AnchorBytes : dataLimit+(a+1)*vpk1AnchorBytes]
			aKey := int64(binary.LittleEndian.Uint64(ap[0:8]))
			aRow := binary.LittleEndian.Uint32(ap[8:12])
			aRes := binary.LittleEndian.Uint32(ap[12:16])
			if aRes != 0 || int(aRow) >= rows || (a > 0 && (aRow <= prevRow || aKey <= prevKey)) {
				return ErrVPK1Corrupt
			}
			prevRow = aRow
			prevKey = aKey
		}
	}
	dst.raw = src
	dst.payload = payload
	dst.tableDict = dict
	dst.schemaHash = schemaHash
	dst.rows = rows
	dst.colCount = colCount
	dst.hasPK = hasPK
	dst.anchorOff = dataLimit
	dst.anchorCount = anchorCount
	return nil
}
