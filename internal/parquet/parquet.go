package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Apache Parquet physical types.
const (
	TypeBoolean int32 = 0
	TypeInt32   int32 = 1
	TypeInt64   int32 = 2
	TypeInt96   int32 = 3
	TypeFloat   int32 = 4
	TypeDouble  int32 = 5
	TypeByteArr int32 = 6
)

// Apache Parquet repetition types.
const (
	RepRequired int32 = 0
	RepOptional int32 = 1
	RepRepeated int32 = 2
)

// Apache Parquet encodings.
const (
	EncodingPlain             int32 = 0
	EncodingPlainDictionary   int32 = 2
	EncodingRLE               int32 = 3
	EncodingBitPacked         int32 = 4
	EncodingDeltaBinaryPacked int32 = 5
	EncodingRLEDictionary     int32 = 8
)

// Apache Parquet compression codecs.
const (
	CodecUncompressed int32 = 0
	CodecSnappy       int32 = 1
	CodecLZ4Raw       int32 = 7
)

// Apache Parquet page types.
const (
	pageTypeData       int32 = 0
	pageTypeDictionary int32 = 2
)

// Thrift Compact Protocol wire types.
const (
	ctStop   uint8 = 0
	ctTrue   uint8 = 1
	ctFalse  uint8 = 2
	ctByte   uint8 = 3
	ctI16    uint8 = 4
	ctI32    uint8 = 5
	ctI64    uint8 = 6
	ctDouble uint8 = 7
	ctBinary uint8 = 8
	ctList   uint8 = 9
	ctSet    uint8 = 10
	ctMap    uint8 = 11
	ctStruct uint8 = 12
)

const (
	parquetMagic       = "PAR1"
	maxThriftDepth     = 32
	maxPageBytes       = 256 << 20 // 256 MiB safety cap per page
	maxFooterBytes     = 64 << 20  // 64 MiB safety cap for footer metadata
	maxRowGroupColumns = 1024
	maxParquetRows     = 1 << 28
	deltaBlockSize     = 128
	deltaNumMiniblocks = 4
	deltaValsPerMini   = deltaBlockSize / deltaNumMiniblocks
	snappyMaxLen       = maxPageBytes
	lz4HashBits        = 12
	lz4HashSize        = 1 << lz4HashBits
	lz4MinMatch        = 4
)

var (
	// ErrCorrupt is returned on any magic, footer, Thrift, CRC, truncation,
	// bounds, or encoding corruption inside a Parquet stream.
	ErrCorrupt = errors.New("parquet: corrupt parquet data")
	// ErrUnsupportedEncoding is returned when a page or column uses an unsupported
	// physical type, compression codec, or encoding.
	ErrUnsupportedEncoding = errors.New("parquet: unsupported parquet encoding or codec")
	// ErrInvalidInput is returned when writer or bridge inputs are inconsistent.
	ErrInvalidInput = errors.New("parquet: invalid input")
	// ErrUnknownColumn is returned when projecting or filtering on a missing column.
	ErrUnknownColumn = errors.New("parquet: unknown column")

	encodingsRLEDict = []int32{EncodingRLEDictionary, EncodingPlain, EncodingRLE}
	encodingsDelta   = []int32{EncodingDeltaBinaryPacked, EncodingRLE}
	encodingsPlain   = []int32{EncodingPlain, EncodingRLE}
)

// --- Public Schema & Metadata Types ------------------------------------------

// ColumnSchema defines one flat column in a Parquet table.
type ColumnSchema struct {
	Name       string
	Type       int32
	Optional   bool
	Encoding   int32 // 0 = auto (RLE_DICTIONARY / DELTA_BINARY_PACKED / PLAIN)
	Codec      int32 // 0 = UNCOMPRESSED, 1 = SNAPPY, 7 = LZ4_RAW
	DictEncode bool  // hint to try RLE_DICTIONARY for low/medium cardinality columns
}

// Schema is the flat root schema of a Parquet file.
type Schema struct {
	Columns []ColumnSchema
}

// Statistics holds optional typed min/max/null_count metadata for a column chunk or page.
type Statistics struct {
	HasNullCount bool
	NullCount    int64
	HasMinMax    bool
	MinValue     []byte
	MaxValue     []byte
}

// ColumnChunkMeta describes one column chunk inside a row group.
type ColumnChunkMeta struct {
	Type                 int32
	Encodings            []int32
	Path                 string
	Codec                int32
	NumValues            int64
	TotalUncompressedLen int64
	TotalCompressedLen   int64
	DataPageOffset       int64
	HasDictOffset        bool
	DictPageOffset       int64
	FileOffset           int64
	Stats                Statistics
}

// RowGroupMeta describes one Parquet row group.
type RowGroupMeta struct {
	Columns       []ColumnChunkMeta
	TotalByteSize int64
	NumRows       int64
}

// FileMetaData holds parsed Apache Parquet footer metadata.
type FileMetaData struct {
	Version   int32
	Schema    Schema
	NumRows   int64
	RowGroups []RowGroupMeta
	CreatedBy string
}

// PageHeader describes one Parquet page header decoded from Thrift Compact Protocol.
type PageHeader struct {
	Type                 int32
	UncompressedPageSize int32
	CompressedPageSize   int32
	HasCRC               bool
	CRC                  uint32
	NumValues            int32
	Encoding             int32
	DefLevelEncoding     int32
	RepLevelEncoding     int32
	IsSorted             bool
	Stats                Statistics
}

// ColumnInput supplies typed columnar values for writing a Parquet row group.
type ColumnInput struct {
	Bools   []bool
	Int32s  []int32
	Int64s  []int64
	Floats  []float32
	Doubles []float64
	Bytes   [][]byte
	Valid   []bool // optional; nil means every row is non-null
}

// ColumnBatch holds decoded columnar values for one scanned batch.
// Reuse across ScanParquetColumnsInto calls for 0 B/op, 0 allocs/op warm scans.
type ColumnBatch struct {
	Type    int32
	Len     int
	HasNull bool
	Bools   []bool
	Int32s  []int32
	Int64s  []int64
	Floats  []float32
	Doubles []float64
	Bytes   [][]byte
	Valid   []bool // populated (length Len) only when HasNull is true
	Arena   []byte // backing arena for decoded page bytes (zero-copy slices in Bytes)
}

// ParquetBatch holds reusable decoded columns for ScanParquetColumnsInto.
type ParquetBatch struct {
	NumRows int
	Cols    []ColumnBatch
	Names   []string
}

// Reset clears lengths while retaining all slice capacities for zero-alloc reuse.
func (b *ParquetBatch) Reset(numCols int) {
	b.NumRows = 0
	if cap(b.Cols) < numCols {
		b.Cols = make([]ColumnBatch, numCols)
	} else {
		b.Cols = b.Cols[:numCols]
	}
	if cap(b.Names) < numCols {
		b.Names = make([]string, numCols)
	} else {
		b.Names = b.Names[:numCols]
	}
	for i := range b.Cols {
		c := &b.Cols[i]
		c.Len = 0
		c.HasNull = false
		c.Bools = c.Bools[:0]
		c.Int32s = c.Int32s[:0]
		c.Int64s = c.Int64s[:0]
		c.Floats = c.Floats[:0]
		c.Doubles = c.Doubles[:0]
		c.Bytes = c.Bytes[:0]
		c.Valid = c.Valid[:0]
		c.Arena = c.Arena[:0]
	}
}

// ParquetScratch holds reusable compression, decompression, and RLE workspace
// buffers so repeated warm scans allocate 0 B/op, 0 allocs/op.
type ParquetScratch struct {
	rawChunk  []byte
	pageBuf   []byte
	defBuf    []byte
	idxBuf    []uint32
	rleCodes  []uint32
	dictI32   []int32
	dictI64   []int64
	dictF32   []float32
	dictF64   []float64
	dictArena []byte
	encBuf    []byte
	compBuf   []byte
	lz4HT     [lz4HashSize]int
	dictMap   bytemap.Table[uint32]
	dictOff   []uint32
	dictLen   []uint32
	dictRaw   []byte
	deltaBuf  []int64
	// Pre-resolved projection and predicate indices (reused across scans).
	projIdx []int
	predIdx []int
}

// ParquetPredicate expresses a closed range filter [Min, Max] pushed down to
// row-group min/max Statistics before issuing any ReadAt calls.
type ParquetPredicate struct {
	ColName string
	HasMin  bool
	HasMax  bool
	MinInt  int64
	MaxInt  int64
	MinF64  float64
	MaxF64  float64
	MinStr  []byte
	MaxStr  []byte
}

// ParquetScanStats reports exact I/O and pruning counters for a scan.
type ParquetScanStats struct {
	RowGroupsTotal  int
	RowGroupsRead   int
	RowGroupsPruned int
	ColumnsTotal    int
	ColumnsRead     int
	RowsScanned     int64
	BytesRead       int64
	FileBytes       int64
}

// --- Thrift Compact Protocol Writer ------------------------------------------

type thriftWriter struct {
	buf      []byte
	lastID   int16
	idStack  [maxThriftDepth]int16
	stackTop int
}

func (w *thriftWriter) reset(dst []byte) {
	w.buf = dst
	w.lastID = 0
	w.stackTop = 0
}

func (w *thriftWriter) writeByte(b byte) { w.buf = append(w.buf, b) }

func (w *thriftWriter) writeUvarint(v uint64) {
	var tmp [10]byte
	n := binary.PutUvarint(tmp[:], v)
	w.buf = append(w.buf, tmp[:n]...)
}

func (w *thriftWriter) writeZigzag64(v int64) {
	u := uint64((v << 1) ^ (v >> 63))
	w.writeUvarint(u)
}

func (w *thriftWriter) writeZigzag32(v int32) {
	u := uint64(uint32((v << 1) ^ (v >> 31)))
	w.writeUvarint(u)
}

func (w *thriftWriter) writeFieldHeader(id int16, wireType uint8) {
	delta := id - w.lastID
	if delta > 0 && delta <= 15 {
		w.writeByte((uint8(delta) << 4) | wireType)
	} else {
		w.writeByte(wireType)
		w.writeZigzag32(int32(id))
	}
	w.lastID = id
}

func (w *thriftWriter) writeStructBegin(id int16) {
	w.writeFieldHeader(id, ctStruct)
	w.idStack[w.stackTop] = w.lastID
	w.stackTop++
	w.lastID = 0
}

func (w *thriftWriter) writeStructEnd() {
	w.writeByte(ctStop)
	w.stackTop--
	w.lastID = w.idStack[w.stackTop]
}

func (w *thriftWriter) writeNestedStructBegin() {
	w.idStack[w.stackTop] = w.lastID
	w.stackTop++
	w.lastID = 0
}

func (w *thriftWriter) writeNestedStructEnd() {
	w.writeByte(ctStop)
	w.stackTop--
	w.lastID = w.idStack[w.stackTop]
}

func (w *thriftWriter) writeBool(id int16, v bool) {
	if v {
		w.writeFieldHeader(id, ctTrue)
	} else {
		w.writeFieldHeader(id, ctFalse)
	}
}

func (w *thriftWriter) writeI32(id int16, v int32) {
	w.writeFieldHeader(id, ctI32)
	w.writeZigzag32(v)
}

func (w *thriftWriter) writeI64(id int16, v int64) {
	w.writeFieldHeader(id, ctI64)
	w.writeZigzag64(v)
}

func (w *thriftWriter) writeBinary(id int16, b []byte) {
	w.writeFieldHeader(id, ctBinary)
	w.writeUvarint(uint64(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *thriftWriter) writeString(id int16, s string) {
	w.writeFieldHeader(id, ctBinary)
	w.writeUvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *thriftWriter) writeListBegin(id int16, elemType uint8, size int) {
	w.writeFieldHeader(id, ctList)
	if size < 15 {
		w.writeByte((uint8(size) << 4) | elemType)
	} else {
		w.writeByte(0xF0 | elemType)
		w.writeUvarint(uint64(size))
	}
}

func (w *thriftWriter) writeStatistics(id int16, st *Statistics) {
	if !st.HasNullCount && !st.HasMinMax {
		return
	}
	w.writeStructBegin(id)
	if st.HasNullCount {
		w.writeI64(3, st.NullCount)
	}
	if st.HasMinMax {
		w.writeBinary(5, st.MaxValue)
		w.writeBinary(6, st.MinValue)
	}
	w.writeStructEnd()
}

func (w *thriftWriter) writePageHeader(h *PageHeader) {
	w.lastID = 0
	w.writeI32(1, h.Type)
	w.writeI32(2, h.UncompressedPageSize)
	w.writeI32(3, h.CompressedPageSize)
	if h.HasCRC {
		w.writeI32(4, int32(h.CRC))
	}
	if h.Type == pageTypeData {
		w.writeStructBegin(5)
		w.writeI32(1, h.NumValues)
		w.writeI32(2, h.Encoding)
		w.writeI32(3, h.DefLevelEncoding)
		w.writeI32(4, h.RepLevelEncoding)
		w.writeStatistics(5, &h.Stats)
		w.writeStructEnd()
	} else if h.Type == pageTypeDictionary {
		w.writeStructBegin(7)
		w.writeI32(1, h.NumValues)
		w.writeI32(2, h.Encoding)
		if h.IsSorted {
			w.writeBool(3, true)
		}
		w.writeStructEnd()
	}
	w.writeByte(ctStop)
}

func (w *thriftWriter) writeFileMetaData(m *FileMetaData) {
	w.lastID = 0
	w.writeI32(1, m.Version)
	// Schema list: root group element + flat column leaf elements.
	w.writeListBegin(2, ctStruct, 1+len(m.Schema.Columns))
	w.writeNestedStructBegin()
	w.writeString(4, "schema")
	w.writeI32(5, int32(len(m.Schema.Columns)))
	w.writeNestedStructEnd()
	for _, col := range m.Schema.Columns {
		w.writeNestedStructBegin()
		w.writeI32(1, col.Type)
		rep := RepRequired
		if col.Optional {
			rep = RepOptional
		}
		w.writeI32(3, rep)
		w.writeString(4, col.Name)
		w.writeNestedStructEnd()
	}
	w.writeI64(3, m.NumRows)
	// Row groups.
	w.writeListBegin(4, ctStruct, len(m.RowGroups))
	for i := range m.RowGroups {
		rg := &m.RowGroups[i]
		w.writeNestedStructBegin()
		w.writeListBegin(1, ctStruct, len(rg.Columns))
		for j := range rg.Columns {
			cc := &rg.Columns[j]
			w.writeNestedStructBegin()
			w.writeI64(2, cc.FileOffset)
			w.writeStructBegin(3)
			w.writeI32(1, cc.Type)
			w.writeListBegin(2, ctI32, len(cc.Encodings))
			for _, enc := range cc.Encodings {
				w.writeZigzag32(enc)
			}
			w.writeListBegin(3, ctBinary, 1)
			w.writeUvarint(uint64(len(cc.Path)))
			w.buf = append(w.buf, cc.Path...)
			w.writeI32(4, cc.Codec)
			w.writeI64(5, cc.NumValues)
			w.writeI64(6, cc.TotalUncompressedLen)
			w.writeI64(7, cc.TotalCompressedLen)
			w.writeI64(9, cc.DataPageOffset)
			if cc.HasDictOffset {
				w.writeI64(11, cc.DictPageOffset)
			}
			w.writeStatistics(12, &cc.Stats)
			w.writeStructEnd()
			w.writeNestedStructEnd()
		}
		w.writeI64(2, rg.TotalByteSize)
		w.writeI64(3, rg.NumRows)
		w.writeNestedStructEnd()
	}
	if m.CreatedBy != "" {
		w.writeString(6, m.CreatedBy)
	}
	w.writeByte(ctStop)
}

// --- Thrift Compact Protocol Reader ------------------------------------------

type thriftReader struct {
	src []byte
	pos int
}

func (r *thriftReader) readByte() (byte, error) {
	if r.pos >= len(r.src) {
		return 0, ErrCorrupt
	}
	b := r.src[r.pos]
	r.pos++
	return b, nil
}

func (r *thriftReader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.src[r.pos:])
	if n <= 0 {
		return 0, ErrCorrupt
	}
	r.pos += n
	return v, nil
}

func (r *thriftReader) readZigzag64() (int64, error) {
	u, err := r.readUvarint()
	if err != nil {
		return 0, err
	}
	return int64((u >> 1) ^ -(u & 1)), nil
}

func (r *thriftReader) readZigzag32() (int32, error) {
	v, err := r.readZigzag64()
	if err != nil || v < math.MinInt32 || v > math.MaxInt32 {
		return 0, ErrCorrupt
	}
	return int32(v), nil
}

func (r *thriftReader) readBinary() ([]byte, error) {
	n, err := r.readUvarint()
	if err != nil || n > uint64(len(r.src)-r.pos) {
		return nil, ErrCorrupt
	}
	b := r.src[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return b, nil
}

func (r *thriftReader) readFieldHeader(lastID int16) (id int16, wireType uint8, done bool, err error) {
	b, err := r.readByte()
	if err != nil {
		return 0, 0, false, err
	}
	if b == ctStop {
		return 0, 0, true, nil
	}
	wt := b & 0x0F
	delta := int16(b >> 4)
	if delta == 0 {
		var fid int32
		fid, err = r.readZigzag32()
		if err != nil || fid < math.MinInt16 || fid > math.MaxInt16 {
			return 0, 0, false, ErrCorrupt
		}
		return int16(fid), wt, false, nil
	}
	return lastID + delta, wt, false, nil
}

func (r *thriftReader) readListHeader() (elemType uint8, size int, err error) {
	b, err := r.readByte()
	if err != nil {
		return 0, 0, err
	}
	elemType = b & 0x0F
	sz := int(b >> 4)
	if sz == 15 {
		u, err := r.readUvarint()
		if err != nil || u > math.MaxInt32 {
			return 0, 0, ErrCorrupt
		}
		sz = int(u)
	}
	return elemType, sz, nil
}

func (r *thriftReader) skipValue(wt uint8, depth int) error {
	if depth > maxThriftDepth {
		return ErrCorrupt
	}
	switch wt {
	case ctTrue, ctFalse:
		return nil
	case ctByte:
		_, err := r.readByte()
		return err
	case ctI16, ctI32, ctI64:
		_, err := r.readUvarint()
		return err
	case ctDouble:
		if len(r.src)-r.pos < 8 {
			return ErrCorrupt
		}
		r.pos += 8
		return nil
	case ctBinary:
		_, err := r.readBinary()
		return err
	case ctList, ctSet:
		et, sz, err := r.readListHeader()
		if err != nil || sz > len(r.src)-r.pos {
			return ErrCorrupt
		}
		for range sz {
			if err := r.skipValue(et, depth+1); err != nil {
				return err
			}
		}
		return nil
	case ctMap:
		sz, err := r.readUvarint()
		if err != nil || sz > uint64(len(r.src)-r.pos) {
			return ErrCorrupt
		}
		if sz == 0 {
			return nil
		}
		kv, err := r.readByte()
		if err != nil {
			return err
		}
		kt, vt := kv>>4, kv&0x0F
		for range int(sz) {
			if err := r.skipValue(kt, depth+1); err != nil {
				return err
			}
			if err := r.skipValue(vt, depth+1); err != nil {
				return err
			}
		}
		return nil
	case ctStruct:
		var last int16
		for {
			id, fwt, done, err := r.readFieldHeader(last)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
			last = id
			if err := r.skipValue(fwt, depth+1); err != nil {
				return err
			}
		}
	default:
		return ErrCorrupt
	}
}

func (r *thriftReader) readStatistics(depth int) (Statistics, error) {
	if depth > maxThriftDepth {
		return Statistics{}, ErrCorrupt
	}
	var st Statistics
	var last int16
	var depMin, depMax []byte
	for {
		id, wt, done, err := r.readFieldHeader(last)
		if err != nil {
			return Statistics{}, err
		}
		if done {
			break
		}
		last = id
		switch id {
		case 1:
			if wt != ctBinary {
				return Statistics{}, ErrCorrupt
			}
			depMax, err = r.readBinary()
		case 2:
			if wt != ctBinary {
				return Statistics{}, ErrCorrupt
			}
			depMin, err = r.readBinary()
		case 3:
			if wt != ctI64 {
				return Statistics{}, ErrCorrupt
			}
			st.NullCount, err = r.readZigzag64()
			st.HasNullCount = true
		case 5:
			if wt != ctBinary {
				return Statistics{}, ErrCorrupt
			}
			b, e := r.readBinary()
			err = e
			st.MaxValue = bytes.Clone(b)
		case 6:
			if wt != ctBinary {
				return Statistics{}, ErrCorrupt
			}
			b, e := r.readBinary()
			err = e
			st.MinValue = bytes.Clone(b)
		default:
			err = r.skipValue(wt, depth+1)
		}
		if err != nil {
			return Statistics{}, err
		}
	}
	if len(st.MinValue) == 0 && len(depMin) > 0 {
		st.MinValue = bytes.Clone(depMin)
	}
	if len(st.MaxValue) == 0 && len(depMax) > 0 {
		st.MaxValue = bytes.Clone(depMax)
	}
	if len(st.MinValue) > 0 && len(st.MaxValue) > 0 {
		st.HasMinMax = true
	}
	return st, nil
}

// readPageHeader decodes a Thrift Compact Protocol PageHeader directly from src,
// returning the header and the exact header byte length. Zero allocations warm.
func readPageHeader(src []byte) (PageHeader, int, error) {
	r := thriftReader{src: src}
	var h PageHeader
	var last int16
	for {
		id, wt, done, err := r.readFieldHeader(last)
		if err != nil {
			return PageHeader{}, 0, err
		}
		if done {
			break
		}
		last = id
		switch id {
		case 1:
			if wt != ctI32 {
				return PageHeader{}, 0, ErrCorrupt
			}
			h.Type, err = r.readZigzag32()
		case 2:
			if wt != ctI32 {
				return PageHeader{}, 0, ErrCorrupt
			}
			h.UncompressedPageSize, err = r.readZigzag32()
		case 3:
			if wt != ctI32 {
				return PageHeader{}, 0, ErrCorrupt
			}
			h.CompressedPageSize, err = r.readZigzag32()
		case 4:
			if wt != ctI32 {
				return PageHeader{}, 0, ErrCorrupt
			}
			c, e := r.readZigzag32()
			err = e
			h.CRC = uint32(c)
			h.HasCRC = true
		case 5:
			if wt != ctStruct {
				return PageHeader{}, 0, ErrCorrupt
			}
			var dl int16
			for {
				did, dwt, ddone, derr := r.readFieldHeader(dl)
				if derr != nil {
					return PageHeader{}, 0, derr
				}
				if ddone {
					break
				}
				dl = did
				switch did {
				case 1:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.NumValues, err = r.readZigzag32()
				case 2:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.Encoding, err = r.readZigzag32()
				case 3:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.DefLevelEncoding, err = r.readZigzag32()
				case 4:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.RepLevelEncoding, err = r.readZigzag32()
				case 5:
					if dwt != ctStruct {
						return PageHeader{}, 0, ErrCorrupt
					}
					// Skip statistics inside page header for 0-alloc warm scan.
					err = r.skipValue(ctStruct, 2)
				default:
					err = r.skipValue(dwt, 2)
				}
				if err != nil {
					return PageHeader{}, 0, err
				}
			}
		case 7:
			if wt != ctStruct {
				return PageHeader{}, 0, ErrCorrupt
			}
			var dl int16
			for {
				did, dwt, ddone, derr := r.readFieldHeader(dl)
				if derr != nil {
					return PageHeader{}, 0, derr
				}
				if ddone {
					break
				}
				dl = did
				switch did {
				case 1:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.NumValues, err = r.readZigzag32()
				case 2:
					if dwt != ctI32 {
						return PageHeader{}, 0, ErrCorrupt
					}
					h.Encoding, err = r.readZigzag32()
				case 3:
					if dwt == ctTrue {
						h.IsSorted = true
					} else if dwt == ctFalse {
						h.IsSorted = false
					} else {
						return PageHeader{}, 0, ErrCorrupt
					}
				default:
					err = r.skipValue(dwt, 2)
				}
				if err != nil {
					return PageHeader{}, 0, err
				}
			}
		default:
			err = r.skipValue(wt, 1)
		}
		if err != nil {
			return PageHeader{}, 0, err
		}
	}
	if h.UncompressedPageSize < 0 || h.CompressedPageSize < 0 ||
		h.UncompressedPageSize > maxPageBytes || h.CompressedPageSize > maxPageBytes ||
		h.NumValues < 0 {
		return PageHeader{}, 0, ErrCorrupt
	}
	return h, r.pos, nil
}

func readFileMetaData(src []byte) (FileMetaData, error) {
	r := thriftReader{src: src}
	var m FileMetaData
	var last int16
	for {
		id, wt, done, err := r.readFieldHeader(last)
		if err != nil {
			return FileMetaData{}, err
		}
		if done {
			break
		}
		last = id
		switch id {
		case 1:
			if wt != ctI32 {
				return FileMetaData{}, ErrCorrupt
			}
			m.Version, err = r.readZigzag32()
		case 2:
			if wt != ctList {
				return FileMetaData{}, ErrCorrupt
			}
			et, sz, e := r.readListHeader()
			if e != nil || et != ctStruct || sz == 0 || sz > maxRowGroupColumns+1 {
				return FileMetaData{}, ErrCorrupt
			}
			cols := make([]ColumnSchema, 0, sz-1)
			for i := range sz {
				var col ColumnSchema
				var sl int16
				hasType := false
				for {
					sid, swt, sdone, serr := r.readFieldHeader(sl)
					if serr != nil {
						return FileMetaData{}, serr
					}
					if sdone {
						break
					}
					sl = sid
					switch sid {
					case 1:
						if swt != ctI32 {
							return FileMetaData{}, ErrCorrupt
						}
						col.Type, err = r.readZigzag32()
						hasType = true
					case 3:
						if swt != ctI32 {
							return FileMetaData{}, ErrCorrupt
						}
						rep, re := r.readZigzag32()
						err = re
						if rep == RepOptional {
							col.Optional = true
						} else if rep != RepRequired {
							return FileMetaData{}, ErrUnsupportedEncoding
						}
					case 4:
						if swt != ctBinary {
							return FileMetaData{}, ErrCorrupt
						}
						nb, be := r.readBinary()
						err = be
						col.Name = string(nb)
					default:
						err = r.skipValue(swt, 2)
					}
					if err != nil {
						return FileMetaData{}, err
					}
				}
				if i == 0 {
					continue // root group element
				}
				if !hasType || col.Name == "" {
					return FileMetaData{}, ErrCorrupt
				}
				cols = append(cols, col)
			}
			m.Schema.Columns = cols
		case 3:
			if wt != ctI64 {
				return FileMetaData{}, ErrCorrupt
			}
			m.NumRows, err = r.readZigzag64()
		case 4:
			if wt != ctList {
				return FileMetaData{}, ErrCorrupt
			}
			et, sz, e := r.readListHeader()
			if e != nil || et != ctStruct || sz > len(r.src)-r.pos {
				return FileMetaData{}, ErrCorrupt
			}
			m.RowGroups = make([]RowGroupMeta, sz)
			for i := range sz {
				rg, rerr := r.readRowGroup()
				if rerr != nil {
					return FileMetaData{}, rerr
				}
				m.RowGroups[i] = rg
			}
		case 6:
			if wt != ctBinary {
				return FileMetaData{}, ErrCorrupt
			}
			nb, be := r.readBinary()
			err = be
			m.CreatedBy = string(nb)
		default:
			err = r.skipValue(wt, 1)
		}
		if err != nil {
			return FileMetaData{}, err
		}
	}
	if m.NumRows < 0 || m.NumRows > maxParquetRows || len(m.Schema.Columns) == 0 {
		return FileMetaData{}, ErrCorrupt
	}
	var sumRows int64
	for i := range m.RowGroups {
		rg := &m.RowGroups[i]
		if rg.NumRows < 0 || rg.NumRows > m.NumRows-sumRows || len(rg.Columns) != len(m.Schema.Columns) {
			return FileMetaData{}, ErrCorrupt
		}
		sumRows += rg.NumRows
	}
	if sumRows != m.NumRows {
		return FileMetaData{}, ErrCorrupt
	}
	return m, nil
}

func (r *thriftReader) readRowGroup() (RowGroupMeta, error) {
	var rg RowGroupMeta
	var last int16
	for {
		id, wt, done, err := r.readFieldHeader(last)
		if err != nil {
			return RowGroupMeta{}, err
		}
		if done {
			break
		}
		last = id
		switch id {
		case 1:
			if wt != ctList {
				return RowGroupMeta{}, ErrCorrupt
			}
			et, sz, e := r.readListHeader()
			if e != nil || et != ctStruct || sz > maxRowGroupColumns {
				return RowGroupMeta{}, ErrCorrupt
			}
			rg.Columns = make([]ColumnChunkMeta, sz)
			for i := range sz {
				cc, cerr := r.readColumnChunk()
				if cerr != nil {
					return RowGroupMeta{}, cerr
				}
				rg.Columns[i] = cc
			}
		case 2:
			if wt != ctI64 {
				return RowGroupMeta{}, ErrCorrupt
			}
			rg.TotalByteSize, err = r.readZigzag64()
		case 3:
			if wt != ctI64 {
				return RowGroupMeta{}, ErrCorrupt
			}
			rg.NumRows, err = r.readZigzag64()
		default:
			err = r.skipValue(wt, 2)
		}
		if err != nil {
			return RowGroupMeta{}, err
		}
	}
	return rg, nil
}

func (r *thriftReader) readColumnChunk() (ColumnChunkMeta, error) {
	var cc ColumnChunkMeta
	var last int16
	for {
		id, wt, done, err := r.readFieldHeader(last)
		if err != nil {
			return ColumnChunkMeta{}, err
		}
		if done {
			break
		}
		last = id
		switch id {
		case 2:
			if wt != ctI64 {
				return ColumnChunkMeta{}, ErrCorrupt
			}
			cc.FileOffset, err = r.readZigzag64()
		case 3:
			if wt != ctStruct {
				return ColumnChunkMeta{}, ErrCorrupt
			}
			var ml int16
			for {
				mid, mwt, mdone, merr := r.readFieldHeader(ml)
				if merr != nil {
					return ColumnChunkMeta{}, merr
				}
				if mdone {
					break
				}
				ml = mid
				switch mid {
				case 1:
					if mwt != ctI32 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.Type, err = r.readZigzag32()
				case 2:
					if mwt != ctList {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					et, sz, e := r.readListHeader()
					if e != nil || et != ctI32 || sz > 32 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.Encodings = make([]int32, sz)
					for k := range sz {
						cc.Encodings[k], err = r.readZigzag32()
						if err != nil {
							return ColumnChunkMeta{}, err
						}
					}
				case 3:
					if mwt != ctList {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					et, sz, e := r.readListHeader()
					if e != nil || et != ctBinary || sz == 0 || sz > 16 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					for k := range sz {
						nb, be := r.readBinary()
						if be != nil {
							return ColumnChunkMeta{}, be
						}
						if k == 0 {
							cc.Path = string(nb)
						}
					}
				case 4:
					if mwt != ctI32 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.Codec, err = r.readZigzag32()
				case 5:
					if mwt != ctI64 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.NumValues, err = r.readZigzag64()
				case 6:
					if mwt != ctI64 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.TotalUncompressedLen, err = r.readZigzag64()
				case 7:
					if mwt != ctI64 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.TotalCompressedLen, err = r.readZigzag64()
				case 9:
					if mwt != ctI64 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.DataPageOffset, err = r.readZigzag64()
				case 11:
					if mwt != ctI64 {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.DictPageOffset, err = r.readZigzag64()
					cc.HasDictOffset = true
				case 12:
					if mwt != ctStruct {
						return ColumnChunkMeta{}, ErrCorrupt
					}
					cc.Stats, err = r.readStatistics(3)
				default:
					err = r.skipValue(mwt, 3)
				}
				if err != nil {
					return ColumnChunkMeta{}, err
				}
			}
		default:
			err = r.skipValue(wt, 2)
		}
		if err != nil {
			return ColumnChunkMeta{}, err
		}
	}
	return cc, nil
}

// --- Pure-Go Snappy Block Codec (0 external deps, 0 unsafe, 0 allocs warm) ---

func snappyCompressInto(dst, src []byte) []byte {
	dst = dst[:0]
	var lenBuf [10]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(src)))
	dst = append(dst, lenBuf[:n]...)
	if len(src) == 0 {
		return dst
	}
	var table [1 << 12]int
	for i := range table {
		table[i] = -1
	}
	nextEmit := 0
	i := 0
	limit := len(src) - 4
	for i <= limit {
		v := binary.LittleEndian.Uint32(src[i : i+4])
		h := (v * 0x1e35a7bd) >> 20
		cand := table[h]
		table[h] = i
		if cand >= 0 && i-cand <= 65535 && binary.LittleEndian.Uint32(src[cand:cand+4]) == v {
			// Emit pending literal bytes.
			if nextEmit < i {
				dst = snappyEmitLiteral(dst, src[nextEmit:i])
			}
			// Extend match.
			ml := 4
			for i+ml < len(src) && src[cand+ml] == src[i+ml] {
				ml++
			}
			off := i - cand
			dst = snappyEmitCopy(dst, off, ml)
			i += ml
			nextEmit = i
			continue
		}
		i++
	}
	if nextEmit < len(src) {
		dst = snappyEmitLiteral(dst, src[nextEmit:])
	}
	return dst
}

func snappyEmitLiteral(dst, lit []byte) []byte {
	n := len(lit) - 1
	switch {
	case n < 60:
		dst = append(dst, uint8(n<<2))
	case n < 256:
		dst = append(dst, 60<<2, byte(n))
	case n < 65536:
		dst = append(dst, 61<<2, byte(n), byte(n>>8))
	case n < 1<<24:
		dst = append(dst, 62<<2, byte(n), byte(n>>8), byte(n>>16))
	default:
		dst = append(dst, 63<<2, byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
	}
	return append(dst, lit...)
}

func snappyEmitCopy(dst []byte, offset, length int) []byte {
	for length > 0 {
		if length >= 4 && length <= 11 && offset < 2048 {
			dst = append(dst, byte(1|((length-4)<<2)|(((offset>>8)&7)<<5)), byte(offset))
			return dst
		}
		chunk := min(length, 64)
		if offset < 65536 {
			dst = append(dst, byte(2|((chunk-1)<<2)), byte(offset), byte(offset>>8))
		} else {
			dst = append(dst, byte(3|((chunk-1)<<2)), byte(offset), byte(offset>>8), byte(offset>>16), byte(offset>>24))
		}
		length -= chunk
	}
	return dst
}

func snappyDecompressInto(dst, src []byte, expectLen int) ([]byte, error) {
	uLen, n := binary.Uvarint(src)
	if n <= 0 || uLen > snappyMaxLen || (expectLen >= 0 && uLen != uint64(expectLen)) {
		return dst[:0], ErrCorrupt
	}
	target := int(uLen)
	if cap(dst) < target {
		dst = make([]byte, 0, target)
	} else {
		dst = dst[:0]
	}
	pos := n
	for pos < len(src) {
		tag := src[pos]
		pos++
		switch tag & 0x03 {
		case 0: // literal
			ln := int(tag>>2) + 1
			if ln > 60 {
				extra := ln - 60
				if extra > 4 || len(src)-pos < extra {
					return dst[:0], ErrCorrupt
				}
				var v uint32
				for k := range extra {
					v |= uint32(src[pos+k]) << (k * 8)
				}
				pos += extra
				if uint64(v) >= uint64(target-len(dst)) {
					return dst[:0], ErrCorrupt
				}
				ln = int(v) + 1
			}
			if ln <= 0 || len(src)-pos < ln || ln > target-len(dst) {
				return dst[:0], ErrCorrupt
			}
			dst = append(dst, src[pos:pos+ln]...)
			pos += ln
		case 1: // copy with 1-byte offset
			if pos >= len(src) {
				return dst[:0], ErrCorrupt
			}
			ln := int((tag>>2)&7) + 4
			off := int(tag>>5)<<8 | int(src[pos])
			pos++
			if off <= 0 || off > len(dst) || len(dst)+ln > target {
				return dst[:0], ErrCorrupt
			}
			dst = snappyCopyBack(dst, off, ln)
		case 2: // copy with 2-byte offset
			if len(src)-pos < 2 {
				return dst[:0], ErrCorrupt
			}
			ln := int(tag>>2) + 1
			off := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
			pos += 2
			if off <= 0 || off > len(dst) || len(dst)+ln > target {
				return dst[:0], ErrCorrupt
			}
			dst = snappyCopyBack(dst, off, ln)
		case 3: // copy with 4-byte offset
			if len(src)-pos < 4 {
				return dst[:0], ErrCorrupt
			}
			ln := int(tag>>2) + 1
			off := int(binary.LittleEndian.Uint32(src[pos : pos+4]))
			pos += 4
			if off <= 0 || off > len(dst) || len(dst)+ln > target {
				return dst[:0], ErrCorrupt
			}
			dst = snappyCopyBack(dst, off, ln)
		}
	}
	if len(dst) != target {
		return dst[:0], ErrCorrupt
	}
	return dst, nil
}

func snappyCopyBack(dst []byte, off, ln int) []byte {
	start := len(dst) - off
	if off >= ln {
		return append(dst, dst[start:start+ln]...)
	}
	end := len(dst) + ln
	if cap(dst) >= end {
		cur := len(dst)
		dst = dst[:end]
		if off == 1 {
			b := dst[start]
			for i := cur; i < end; i++ {
				dst[i] = b
			}
			return dst
		}
		for i := cur; i < end; i++ {
			dst[i] = dst[i-off]
		}
		return dst
	}
	for range ln {
		dst = append(dst, dst[start])
		start++
	}
	return dst
}

// --- Pure-Go LZ4_RAW Block Codec (0 external deps, 0 unsafe, 0 allocs warm) --

func lz4RawCompressInto(dst, src []byte, ht *[lz4HashSize]int) []byte {
	dst = dst[:0]
	n := len(src)
	if n == 0 {
		return dst
	}
	if n < 13 {
		dst = lz4WriteLen(dst, n)
		return append(dst, src...)
	}
	for i := range ht {
		ht[i] = -1
	}
	anchor := 0
	i := 0
	mflimit := n - 12
	matchLimit := n - 5
	for i <= mflimit {
		v := binary.LittleEndian.Uint32(src[i : i+4])
		h := (v * 2654435761) >> (32 - lz4HashBits)
		cand := ht[h]
		ht[h] = i
		if cand < 0 || i-cand > 65535 || binary.LittleEndian.Uint32(src[cand:cand+4]) != v {
			i++
			continue
		}
		ml := lz4MinMatch
		for i+ml < matchLimit && src[cand+ml] == src[i+ml] {
			ml++
		}
		litLen := i - anchor
		tokLit := min(litLen, 15)
		tokMatch := min(ml-lz4MinMatch, 15)
		dst = append(dst, byte((tokLit<<4)|tokMatch))
		if litLen >= 15 {
			dst = lz4WriteExtLen(dst, litLen-15)
		}
		dst = append(dst, src[anchor:i]...)
		off := i - cand
		dst = append(dst, byte(off), byte(off>>8))
		if ml-lz4MinMatch >= 15 {
			dst = lz4WriteExtLen(dst, ml-lz4MinMatch-15)
		}
		i += ml
		anchor = i
	}
	dst = lz4WriteLen(dst, n-anchor)
	return append(dst, src[anchor:]...)
}

func lz4WriteLen(dst []byte, litLen int) []byte {
	tokLit := min(litLen, 15)
	dst = append(dst, byte(tokLit<<4))
	if litLen >= 15 {
		dst = lz4WriteExtLen(dst, litLen-15)
	}
	return dst
}

func lz4WriteExtLen(dst []byte, rem int) []byte {
	for rem >= 255 {
		dst = append(dst, 255)
		rem -= 255
	}
	return append(dst, byte(rem))
}

func lz4RawDecompressInto(dst, src []byte, target int) ([]byte, error) {
	if target < 0 || target > maxPageBytes {
		return dst[:0], ErrCorrupt
	}
	if cap(dst) < target {
		dst = make([]byte, 0, target)
	} else {
		dst = dst[:0]
	}
	if target == 0 {
		if len(src) != 0 {
			return dst[:0], ErrCorrupt
		}
		return dst, nil
	}
	pos := 0
	for pos < len(src) {
		tok := src[pos]
		pos++
		litLen := int(tok >> 4)
		if litLen == 15 {
			for {
				if pos >= len(src) {
					return dst[:0], ErrCorrupt
				}
				b := int(src[pos])
				pos++
				litLen += b
				if litLen > target-len(dst) {
					return dst[:0], ErrCorrupt
				}
				if b != 255 {
					break
				}
			}
		}
		if len(src)-pos < litLen || target-len(dst) < litLen {
			return dst[:0], ErrCorrupt
		}
		dst = append(dst, src[pos:pos+litLen]...)
		pos += litLen
		if pos == len(src) {
			break
		}
		if len(src)-pos < 2 {
			return dst[:0], ErrCorrupt
		}
		off := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if off <= 0 || off > len(dst) {
			return dst[:0], ErrCorrupt
		}
		matchLen := int(tok&0x0F) + lz4MinMatch
		if matchLen == 15+lz4MinMatch {
			for {
				if pos >= len(src) {
					return dst[:0], ErrCorrupt
				}
				b := int(src[pos])
				pos++
				matchLen += b
				if matchLen > target-len(dst) {
					return dst[:0], ErrCorrupt
				}
				if b != 255 {
					break
				}
			}
		}
		if target-len(dst) < matchLen {
			return dst[:0], ErrCorrupt
		}
		dst = snappyCopyBack(dst, off, matchLen)
	}
	if len(dst) != target {
		return dst[:0], ErrCorrupt
	}
	return dst, nil
}

// --- Hybrid RLE / Bit-Packed Codec -------------------------------------------

func rleEncodeHybridInto(dst []byte, vals []uint32, bitWidth int) []byte {
	byteW := (bitWidth + 7) / 8
	if len(vals) == 0 {
		return dst
	}
	i := 0
	for i < len(vals) {
		v := vals[i]
		run := 1
		for i+run < len(vals) && vals[i+run] == v {
			run++
		}
		// Write RLE run header: (run << 1).
		var hdr [10]byte
		hn := binary.PutUvarint(hdr[:], uint64(run)<<1)
		dst = append(dst, hdr[:hn]...)
		for b := range byteW {
			dst = append(dst, byte(v>>(b*8)))
		}
		i += run
	}
	return dst
}

func rleDecodeHybridInto(dst []uint32, src []byte, bitWidth int, count int) ([]uint32, error) {
	if bitWidth < 0 || bitWidth > 32 || count < 0 {
		return dst[:0], ErrCorrupt
	}
	if cap(dst) < count {
		dst = make([]uint32, count)
	} else {
		dst = dst[:count]
	}
	if count == 0 {
		return dst, nil
	}
	if bitWidth == 0 {
		clear(dst)
		return dst, nil
	}
	byteW := (bitWidth + 7) / 8
	mask := (uint64(1) << uint(bitWidth)) - 1
	if bitWidth == 32 {
		mask = 0xFFFFFFFF
	}
	pos := 0
	outIdx := 0
	for outIdx < count {
		h, n := binary.Uvarint(src[pos:])
		if n <= 0 {
			return dst[:0], ErrCorrupt
		}
		pos += n
		if h&1 == 0 {
			run := h >> 1
			if run == 0 || run > uint64(count-outIdx) || len(src)-pos < byteW {
				return dst[:0], ErrCorrupt
			}
			var v uint32
			for b := range byteW {
				v |= uint32(src[pos+b]) << (b * 8)
			}
			pos += byteW
			end := outIdx + int(run)
			for j := outIdx; j < end; j++ {
				dst[j] = v
			}
			outIdx = end
		} else {
			groups := h >> 1
			if groups == 0 || groups > uint64(len(src)-pos)/uint64(bitWidth) {
				return dst[:0], ErrCorrupt
			}
			byteLen := int(groups * uint64(bitWidth))
			rem := count - outIdx
			need := rem
			if groups <= uint64(rem/8) {
				need = int(groups * 8)
			}
			if bitWidth == 1 {
				bi := pos
				for need >= 8 {
					b := src[bi]
					bi++
					dst[outIdx] = uint32(b & 1)
					dst[outIdx+1] = uint32((b >> 1) & 1)
					dst[outIdx+2] = uint32((b >> 2) & 1)
					dst[outIdx+3] = uint32((b >> 3) & 1)
					dst[outIdx+4] = uint32((b >> 4) & 1)
					dst[outIdx+5] = uint32((b >> 5) & 1)
					dst[outIdx+6] = uint32((b >> 6) & 1)
					dst[outIdx+7] = uint32((b >> 7) & 1)
					outIdx += 8
					need -= 8
				}
				if need > 0 {
					b := src[bi]
					for bit := range need {
						dst[outIdx] = uint32((b >> uint(bit)) & 1)
						outIdx++
					}
				}
				pos += byteLen
				continue
			}
			var bitPos uint
			base := pos
			bwU := uint(bitWidth)
			for range need {
				bi := base + int(bitPos>>3)
				bo := bitPos & 7
				if bi+8 <= len(src) && bo+bwU <= 64 {
					dst[outIdx] = uint32((binary.LittleEndian.Uint64(src[bi:bi+8]) >> bo) & mask)
					bitPos += bwU
					outIdx++
					continue
				}
				var val uint64
				bitsRead := uint(0)
				for bitsRead < bwU {
					bi = base + int(bitPos>>3)
					bo = bitPos & 7
					avail := 8 - bo
					take := min(avail, bwU-bitsRead)
					chunk := (uint64(src[bi]) >> bo) & ((uint64(1) << take) - 1)
					val |= chunk << bitsRead
					bitPos += take
					bitsRead += take
				}
				dst[outIdx] = uint32(val & mask)
				outIdx++
			}
			pos += byteLen
		}
	}
	return dst, nil
}

// --- DELTA_BINARY_PACKED Codec -----------------------------------------------

func deltaEncodeInt64Into(dst []byte, vals []int64) []byte {
	n := len(vals)
	var tmp [10]byte
	putU := func(v uint64) {
		k := binary.PutUvarint(tmp[:], v)
		dst = append(dst, tmp[:k]...)
	}
	putZ := func(v int64) {
		putU(uint64((v << 1) ^ (v >> 63)))
	}
	putU(deltaBlockSize)
	putU(deltaNumMiniblocks)
	putU(uint64(n))
	if n == 0 {
		putZ(0)
		return dst
	}
	putZ(vals[0])
	if n == 1 {
		return dst
	}
	var deltas [deltaBlockSize]uint64
	var bws [deltaNumMiniblocks]uint8
	idx := 1
	for idx < n {
		rem := min(deltaBlockSize, n-idx)
		var minD int64
		for i := range rem {
			d := vals[idx+i] - vals[idx+i-1]
			if i == 0 || d < minD {
				minD = d
			}
		}
		putZ(minD)
		for i := range rem {
			deltas[i] = uint64(vals[idx+i]-vals[idx+i-1]) - uint64(minD)
		}
		for i := rem; i < deltaBlockSize; i++ {
			deltas[i] = 0
		}
		usedMinis := (rem + deltaValsPerMini - 1) / deltaValsPerMini
		for m := range deltaNumMiniblocks {
			var mx uint64
			if m < usedMinis {
				s := m * deltaValsPerMini
				e := s + deltaValsPerMini
				for k := s; k < e; k++ {
					if deltas[k] > mx {
						mx = deltas[k]
					}
				}
			}
			bws[m] = uint8(bits.Len64(mx))
		}
		dst = append(dst, bws[:]...)
		for m := range usedMinis {
			bw := int(bws[m])
			if bw == 0 {
				continue
			}
			s := m * deltaValsPerMini
			byteLen := (deltaValsPerMini * bw) / 8
			off := len(dst)
			dst = slices.Grow(dst, byteLen)[:off+byteLen]
			clear(dst[off : off+byteLen])
			var bitPos uint
			for k := range deltaValsPerMini {
				v := deltas[s+k]
				left := uint(bw)
				sh := uint(0)
				for left > 0 {
					bi := off + int(bitPos>>3)
					bo := bitPos & 7
					take := min(8-bo, left)
					dst[bi] |= byte((v>>sh)&((1<<take)-1)) << bo
					bitPos += take
					sh += take
					left -= take
				}
			}
		}
		idx += rem
	}
	return dst
}

func deltaDecodeInt64Into(dst []int64, src []byte, expectCount int) ([]int64, int, error) {
	pos := 0
	readU := func() (uint64, error) {
		v, n := binary.Uvarint(src[pos:])
		if n <= 0 {
			return 0, ErrCorrupt
		}
		pos += n
		return v, nil
	}
	readZ := func() (int64, error) {
		u, err := readU()
		if err != nil {
			return 0, err
		}
		return int64((u >> 1) ^ -(u & 1)), nil
	}
	blockSize, err := readU()
	if err != nil || blockSize == 0 || blockSize%128 != 0 || blockSize > 65536 {
		return dst[:0], 0, ErrCorrupt
	}
	numMinis, err := readU()
	if err != nil || numMinis == 0 || blockSize%numMinis != 0 || numMinis > 256 {
		return dst[:0], 0, ErrCorrupt
	}
	valsPerMini := int(blockSize / numMinis)
	if valsPerMini%8 != 0 {
		return dst[:0], 0, ErrCorrupt
	}
	totalU, err := readU()
	if err != nil || totalU > maxParquetRows || (expectCount >= 0 && int(totalU) != expectCount) {
		return dst[:0], 0, ErrCorrupt
	}
	total := int(totalU)
	firstVal, err := readZ()
	if err != nil {
		return dst[:0], 0, err
	}
	if cap(dst) < total {
		dst = make([]int64, total)
	} else {
		dst = dst[:total]
	}
	if total == 0 {
		return dst, pos, nil
	}
	prev := firstVal
	dst[0] = prev
	outIdx := 1
	for outIdx < total {
		minDelta, err := readZ()
		if err != nil {
			return dst[:0], 0, err
		}
		if len(src)-pos < int(numMinis) {
			return dst[:0], 0, ErrCorrupt
		}
		bws := src[pos : pos+int(numMinis)]
		pos += int(numMinis)
		rem := total - outIdx
		for m := range int(numMinis) {
			if rem <= 0 {
				break
			}
			bw := int(bws[m])
			if bw > 64 {
				return dst[:0], 0, ErrCorrupt
			}
			byteLen := (valsPerMini * bw) / 8
			if len(src)-pos < byteLen {
				return dst[:0], 0, ErrCorrupt
			}
			take := min(valsPerMini, rem)
			if bw == 0 {
				for range take {
					prev += minDelta
					dst[outIdx] = prev
					outIdx++
				}
				rem -= take
				continue
			}
			bwU := uint(bw)
			mask := (uint64(1) << bwU) - 1
			if bw == 64 {
				mask = ^uint64(0)
			}
			var bitPos uint
			for range take {
				bi := pos + int(bitPos>>3)
				bo := bitPos & 7
				var v uint64
				if bi+8 <= len(src) && bo+bwU <= 64 {
					v = (binary.LittleEndian.Uint64(src[bi:bi+8]) >> bo) & mask
					bitPos += bwU
				} else {
					bitsRead := uint(0)
					for bitsRead < bwU {
						bi = pos + int(bitPos>>3)
						bo = bitPos & 7
						tk := min(8-bo, bwU-bitsRead)
						v |= ((uint64(src[bi]) >> bo) & ((1 << tk) - 1)) << bitsRead
						bitPos += tk
						bitsRead += tk
					}
				}
				prev += int64(uint64(minDelta) + v)
				dst[outIdx] = prev
				outIdx++
			}
			pos += byteLen
			rem -= take
		}
	}
	return dst, pos, nil
}

// --- Statistics Helpers ------------------------------------------------------

func encodeMinMaxInt32(v int32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(v))
	return b[:]
}

func encodeMinMaxInt64(v int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return b[:]
}

func encodeMinMaxFloat32(v float32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], math.Float32bits(v))
	return b[:]
}

func encodeMinMaxFloat64(v float64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
	return b[:]
}

func rowGroupMatchesPredicate(colType int32, st *Statistics, p *ParquetPredicate) bool {
	if !st.HasMinMax {
		return true
	}
	switch colType {
	case TypeInt32:
		if len(st.MinValue) != 4 || len(st.MaxValue) != 4 {
			return true
		}
		mn := int64(int32(binary.LittleEndian.Uint32(st.MinValue)))
		mx := int64(int32(binary.LittleEndian.Uint32(st.MaxValue)))
		if p.HasMin && mx < p.MinInt {
			return false
		}
		if p.HasMax && mn > p.MaxInt {
			return false
		}
	case TypeInt64:
		if len(st.MinValue) != 8 || len(st.MaxValue) != 8 {
			return true
		}
		mn := int64(binary.LittleEndian.Uint64(st.MinValue))
		mx := int64(binary.LittleEndian.Uint64(st.MaxValue))
		if p.HasMin && mx < p.MinInt {
			return false
		}
		if p.HasMax && mn > p.MaxInt {
			return false
		}
	case TypeFloat:
		if len(st.MinValue) != 4 || len(st.MaxValue) != 4 {
			return true
		}
		mn := float64(math.Float32frombits(binary.LittleEndian.Uint32(st.MinValue)))
		mx := float64(math.Float32frombits(binary.LittleEndian.Uint32(st.MaxValue)))
		if math.IsNaN(mn) || math.IsNaN(mx) {
			return true
		}
		if p.HasMin && mx < p.MinF64 {
			return false
		}
		if p.HasMax && mn > p.MaxF64 {
			return false
		}
	case TypeDouble:
		if len(st.MinValue) != 8 || len(st.MaxValue) != 8 {
			return true
		}
		mn := math.Float64frombits(binary.LittleEndian.Uint64(st.MinValue))
		mx := math.Float64frombits(binary.LittleEndian.Uint64(st.MaxValue))
		if math.IsNaN(mn) || math.IsNaN(mx) {
			return true
		}
		if p.HasMin && mx < p.MinF64 {
			return false
		}
		if p.HasMax && mn > p.MaxF64 {
			return false
		}
	case TypeByteArr:
		if p.HasMin && bytes.Compare(st.MaxValue, p.MinStr) < 0 {
			return false
		}
		if p.HasMax && bytes.Compare(st.MinValue, p.MaxStr) > 0 {
			return false
		}
	}
	return true
}

// --- Native Parquet Writer ---------------------------------------------------

// WriteOptions controls row-group size and optional page CRC generation.
type WriteOptions struct {
	RowGroupRows int  // default 65536
	WriteCRC     bool // embed IEEE CRC32 per page
	CreatedBy    string
}

// WriteParquet serializes columnar row groups into a spec-compliant Apache
// Parquet file inside dst (reusing its capacity when sufficient).
func WriteParquet(dst []byte, schema Schema, cols []ColumnInput, opts WriteOptions) ([]byte, error) {
	colCount := len(schema.Columns)
	if colCount == 0 || colCount > maxRowGroupColumns || len(cols) != colCount {
		return dst, ErrInvalidInput
	}
	rows, err := colInputLen(schema.Columns[0].Type, &cols[0])
	if err != nil {
		return dst, err
	}
	for i := range colCount {
		n, err := colInputLen(schema.Columns[i].Type, &cols[i])
		if err != nil || n != rows {
			return dst, ErrInvalidInput
		}
		if cols[i].Valid != nil && len(cols[i].Valid) != rows {
			return dst, ErrInvalidInput
		}
	}
	rgSize := opts.RowGroupRows
	if rgSize <= 0 {
		rgSize = 65536
	}

	out := append(dst[:0], parquetMagic...)
	var meta FileMetaData
	meta.Version = 2
	meta.Schema = schema
	meta.NumRows = int64(rows)
	meta.CreatedBy = opts.CreatedBy

	var sc ParquetScratch
	var tw thriftWriter

	for start := 0; start < rows; start += rgSize {
		end := min(rows, start+rgSize)
		rgRows := end - start
		rg := RowGroupMeta{
			Columns: make([]ColumnChunkMeta, colCount),
			NumRows: int64(rgRows),
		}
		for c := range colCount {
			cs := &schema.Columns[c]
			in := &cols[c]
			cc, nOut, cerr := writeColumnChunk(out, cs, in, start, end, opts.WriteCRC, &sc, &tw)
			if cerr != nil {
				return dst, cerr
			}
			out = nOut
			rg.Columns[c] = cc
			rg.TotalByteSize += cc.TotalUncompressedLen
		}
		meta.RowGroups = append(meta.RowGroups, rg)
	}

	tw.reset(sc.encBuf[:0])
	tw.writeFileMetaData(&meta)
	footer := tw.buf
	sc.encBuf = footer
	if len(footer) > maxFooterBytes {
		return dst, ErrInvalidInput
	}
	out = append(out, footer...)
	var flen [4]byte
	binary.LittleEndian.PutUint32(flen[:], uint32(len(footer)))
	out = append(out, flen[:]...)
	out = append(out, parquetMagic...)
	return out, nil
}

func colInputLen(t int32, in *ColumnInput) (int, error) {
	switch t {
	case TypeBoolean:
		return len(in.Bools), nil
	case TypeInt32:
		return len(in.Int32s), nil
	case TypeInt64:
		return len(in.Int64s), nil
	case TypeFloat:
		return len(in.Floats), nil
	case TypeDouble:
		return len(in.Doubles), nil
	case TypeByteArr:
		return len(in.Bytes), nil
	default:
		return 0, ErrUnsupportedEncoding
	}
}

func compressPage(dst, src []byte, codec int32, sc *ParquetScratch) ([]byte, error) {
	switch codec {
	case CodecUncompressed:
		return append(dst[:0], src...), nil
	case CodecSnappy:
		return snappyCompressInto(dst, src), nil
	case CodecLZ4Raw:
		return lz4RawCompressInto(dst, src, &sc.lz4HT), nil
	default:
		return nil, ErrUnsupportedEncoding
	}
}

func writeColumnChunk(
	out []byte,
	cs *ColumnSchema,
	in *ColumnInput,
	start, end int,
	writeCRC bool,
	sc *ParquetScratch,
	tw *thriftWriter,
) (ColumnChunkMeta, []byte, error) {
	n := end - start
	codec := cs.Codec
	if codec != CodecUncompressed && codec != CodecSnappy && codec != CodecLZ4Raw {
		return ColumnChunkMeta{}, out, ErrUnsupportedEncoding
	}
	var nullCount int64
	if cs.Optional || in.Valid != nil {
		sc.idxBuf = sc.idxBuf[:0]
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				nullCount++
				sc.idxBuf = append(sc.idxBuf, 0)
			} else {
				sc.idxBuf = append(sc.idxBuf, 1)
			}
		}
		if !cs.Optional && nullCount > 0 {
			return ColumnChunkMeta{}, out, ErrInvalidInput
		}
	}
	nonNull := n - int(nullCount)
	st := computeStats(cs.Type, in, start, end, nullCount)

	// Decide encoding.
	enc := cs.Encoding
	useDict := cs.DictEncode || enc == EncodingRLEDictionary || enc == EncodingPlainDictionary
	if enc == 0 {
		if cs.Type == TypeInt64 && !useDict {
			enc = EncodingDeltaBinaryPacked
		} else {
			enc = EncodingPlain
		}
	}
	if useDict && nonNull > 0 && cs.Type == TypeByteArr {
		enc = EncodingRLEDictionary
	} else if useDict && cs.Type != TypeByteArr {
		enc = EncodingPlain
	}

	var dictRaw []byte
	var dictCount int
	var encodings []int32

	sc.pageBuf = sc.pageBuf[:0]
	if cs.Optional {
		sc.defBuf = rleEncodeHybridInto(sc.defBuf[:0], sc.idxBuf, 1)
		var dl [4]byte
		binary.LittleEndian.PutUint32(dl[:], uint32(len(sc.defBuf)))
		sc.pageBuf = append(sc.pageBuf, dl[:]...)
		sc.pageBuf = append(sc.pageBuf, sc.defBuf...)
	}

	switch enc {
	case EncodingRLEDictionary:
		if sc.dictMap.SlotCount() == 0 {
			sc.dictMap.Reserve(64)
		} else {
			sc.dictMap.Reset()
		}
		sc.dictRaw = sc.dictRaw[:0]
		sc.idxBuf = sc.idxBuf[:0]
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Bytes[i]
			code, ok := sc.dictMap.Get(v)
			if !ok {
				code = uint32(dictCount)
				dictCount++
				sc.dictMap.Put(v, code)
				sc.dictRaw = binary.LittleEndian.AppendUint32(sc.dictRaw, uint32(len(v)))
				sc.dictRaw = append(sc.dictRaw, v...)
			}
			sc.idxBuf = append(sc.idxBuf, code)
		}
		dictRaw = sc.dictRaw
		bw := 0
		if dictCount > 1 {
			bw = bits.Len32(uint32(dictCount - 1))
		}
		sc.pageBuf = append(sc.pageBuf, byte(bw))
		sc.pageBuf = rleEncodeHybridInto(sc.pageBuf, sc.idxBuf, bw)
		encodings = encodingsRLEDict
	case EncodingDeltaBinaryPacked:
		if cs.Type == TypeInt64 {
			sc.deltaBuf = sc.deltaBuf[:0]
			for i := start; i < end; i++ {
				if in.Valid != nil && !in.Valid[i] {
					continue
				}
				sc.deltaBuf = append(sc.deltaBuf, in.Int64s[i])
			}
			sc.pageBuf = deltaEncodeInt64Into(sc.pageBuf, sc.deltaBuf)
		} else if cs.Type == TypeInt32 {
			sc.deltaBuf = sc.deltaBuf[:0]
			for i := start; i < end; i++ {
				if in.Valid != nil && !in.Valid[i] {
					continue
				}
				sc.deltaBuf = append(sc.deltaBuf, int64(in.Int32s[i]))
			}
			sc.pageBuf = deltaEncodeInt64Into(sc.pageBuf, sc.deltaBuf)
		} else {
			return ColumnChunkMeta{}, out, ErrUnsupportedEncoding
		}
		encodings = encodingsDelta
	default:
		enc = EncodingPlain
		sc.pageBuf = appendPlainValues(sc.pageBuf, cs.Type, in, start, end)
		encodings = encodingsPlain
	}

	cc := ColumnChunkMeta{
		Type:      cs.Type,
		Encodings: encodings,
		Path:      cs.Name,
		Codec:     codec,
		NumValues: int64(n),
		Stats:     st,
	}

	chunkStart := int64(len(out))
	cc.FileOffset = chunkStart

	// Optional dictionary page.
	if enc == EncodingRLEDictionary {
		if len(dictRaw) > maxPageBytes {
			return ColumnChunkMeta{}, out, ErrInvalidInput
		}
		compDict, err := compressPage(sc.compBuf[:0], dictRaw, codec, sc)
		if err != nil {
			return ColumnChunkMeta{}, out, err
		}
		if len(compDict) > maxPageBytes {
			return ColumnChunkMeta{}, out, ErrInvalidInput
		}
		sc.compBuf = compDict
		dh := PageHeader{
			Type:                 pageTypeDictionary,
			UncompressedPageSize: int32(len(dictRaw)),
			CompressedPageSize:   int32(len(compDict)),
			NumValues:            int32(dictCount),
			Encoding:             EncodingPlain,
		}
		if writeCRC {
			dh.HasCRC = true
			dh.CRC = crc32.ChecksumIEEE(compDict)
		}
		tw.reset(sc.encBuf[:0])
		tw.writePageHeader(&dh)
		sc.encBuf = tw.buf
		cc.HasDictOffset = true
		cc.DictPageOffset = int64(len(out))
		out = append(out, sc.encBuf...)
		out = append(out, compDict...)
		cc.TotalUncompressedLen += int64(len(sc.encBuf) + len(dictRaw))
		cc.TotalCompressedLen += int64(len(sc.encBuf) + len(compDict))
	}

	// Data page.
	if len(sc.pageBuf) > maxPageBytes {
		return ColumnChunkMeta{}, out, ErrInvalidInput
	}
	compData, err := compressPage(sc.compBuf[:0], sc.pageBuf, codec, sc)
	if err != nil {
		return ColumnChunkMeta{}, out, err
	}
	if len(compData) > maxPageBytes {
		return ColumnChunkMeta{}, out, ErrInvalidInput
	}
	sc.compBuf = compData
	ph := PageHeader{
		Type:                 pageTypeData,
		UncompressedPageSize: int32(len(sc.pageBuf)),
		CompressedPageSize:   int32(len(compData)),
		NumValues:            int32(n),
		Encoding:             enc,
		DefLevelEncoding:     EncodingRLE,
		RepLevelEncoding:     EncodingRLE,
		Stats:                st,
	}
	if writeCRC {
		ph.HasCRC = true
		ph.CRC = crc32.ChecksumIEEE(compData)
	}
	tw.reset(sc.encBuf[:0])
	tw.writePageHeader(&ph)
	sc.encBuf = tw.buf
	cc.DataPageOffset = int64(len(out))
	if !cc.HasDictOffset {
		cc.FileOffset = cc.DataPageOffset
	} else {
		cc.FileOffset = cc.DictPageOffset
	}
	out = append(out, sc.encBuf...)
	out = append(out, compData...)
	cc.TotalUncompressedLen += int64(len(sc.encBuf) + len(sc.pageBuf))
	cc.TotalCompressedLen += int64(len(sc.encBuf) + len(compData))
	return cc, out, nil
}

func appendPlainValues(dst []byte, colType int32, in *ColumnInput, start, end int) []byte {
	switch colType {
	case TypeBoolean:
		var cur byte
		var bit uint
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			if in.Bools[i] {
				cur |= 1 << bit
			}
			bit++
			if bit == 8 {
				dst = append(dst, cur)
				cur = 0
				bit = 0
			}
		}
		if bit > 0 {
			dst = append(dst, cur)
		}
	case TypeInt32:
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(in.Int32s[i]))
		}
	case TypeInt64:
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			dst = binary.LittleEndian.AppendUint64(dst, uint64(in.Int64s[i]))
		}
	case TypeFloat:
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(in.Floats[i]))
		}
	case TypeDouble:
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(in.Doubles[i]))
		}
	case TypeByteArr:
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			b := in.Bytes[i]
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
			dst = append(dst, b...)
		}
	}
	return dst
}

func computeStats(colType int32, in *ColumnInput, start, end int, nullCount int64) Statistics {
	st := Statistics{HasNullCount: true, NullCount: nullCount}
	first := true
	switch colType {
	case TypeInt32:
		var mn, mx int32
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Int32s[i]
			if first {
				mn, mx = v, v
				first = false
			} else if v < mn {
				mn = v
			} else if v > mx {
				mx = v
			}
		}
		if !first {
			st.HasMinMax = true
			st.MinValue = encodeMinMaxInt32(mn)
			st.MaxValue = encodeMinMaxInt32(mx)
		}
	case TypeInt64:
		var mn, mx int64
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Int64s[i]
			if first {
				mn, mx = v, v
				first = false
			} else if v < mn {
				mn = v
			} else if v > mx {
				mx = v
			}
		}
		if !first {
			st.HasMinMax = true
			st.MinValue = encodeMinMaxInt64(mn)
			st.MaxValue = encodeMinMaxInt64(mx)
		}
	case TypeFloat:
		var mn, mx float32
		hasNaN := false
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Floats[i]
			if math.IsNaN(float64(v)) {
				hasNaN = true
				continue
			}
			if first {
				mn, mx = v, v
				first = false
			} else if v < mn {
				mn = v
			} else if v > mx {
				mx = v
			}
		}
		if !first && !hasNaN {
			st.HasMinMax = true
			st.MinValue = encodeMinMaxFloat32(mn)
			st.MaxValue = encodeMinMaxFloat32(mx)
		}
	case TypeDouble:
		var mn, mx float64
		hasNaN := false
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Doubles[i]
			if math.IsNaN(v) {
				hasNaN = true
				continue
			}
			if first {
				mn, mx = v, v
				first = false
			} else if v < mn {
				mn = v
			} else if v > mx {
				mx = v
			}
		}
		if !first && !hasNaN {
			st.HasMinMax = true
			st.MinValue = encodeMinMaxFloat64(mn)
			st.MaxValue = encodeMinMaxFloat64(mx)
		}
	case TypeByteArr:
		var mn, mx []byte
		for i := start; i < end; i++ {
			if in.Valid != nil && !in.Valid[i] {
				continue
			}
			v := in.Bytes[i]
			if first {
				mn, mx = v, v
				first = false
			} else if bytes.Compare(v, mn) < 0 {
				mn = v
			} else if bytes.Compare(v, mx) > 0 {
				mx = v
			}
		}
		if !first {
			st.HasMinMax = true
			st.MinValue = bytes.Clone(mn)
			st.MaxValue = bytes.Clone(mx)
		}
	}
	return st
}

// --- Native Zero-Copy Parquet Reader -----------------------------------------

// ParquetReader reads Apache Parquet files via io.ReaderAt, parsing only the
// magic header, 8-byte trailer, and Thrift Compact footer on open.
type ParquetReader struct {
	r    io.ReaderAt
	size int64
	meta FileMetaData
	idx  map[string]int
}

// Meta returns the parsed Parquet FileMetaData.
func (p *ParquetReader) Meta() *FileMetaData { return &p.meta }

// OpenParquetReader validates magic bytes and footer bounds and parses the
// Thrift Compact FileMetaData without reading any row-group data pages.
func OpenParquetReader(r io.ReaderAt, size int64) (*ParquetReader, error) {
	if r == nil || size < 12 {
		return nil, ErrCorrupt
	}
	var head [4]byte
	if _, err := r.ReadAt(head[:], 0); err != nil || string(head[:]) != parquetMagic {
		return nil, ErrCorrupt
	}
	var tail [8]byte
	if _, err := r.ReadAt(tail[:], size-8); err != nil || string(tail[4:8]) != parquetMagic {
		return nil, ErrCorrupt
	}
	footerLen := int64(binary.LittleEndian.Uint32(tail[0:4]))
	if footerLen <= 0 || footerLen > maxFooterBytes || footerLen > size-12 {
		return nil, ErrCorrupt
	}
	footer := make([]byte, footerLen)
	if _, err := r.ReadAt(footer, size-8-footerLen); err != nil {
		return nil, ErrCorrupt
	}
	meta, err := readFileMetaData(footer)
	if err != nil {
		return nil, err
	}
	idx := make(map[string]int, len(meta.Schema.Columns))
	for i, c := range meta.Schema.Columns {
		idx[c.Name] = i
	}
	return &ParquetReader{r: r, size: size, meta: meta, idx: idx}, nil
}

func (p *ParquetReader) readExactRange(dst []byte, off int64, length int64) ([]byte, error) {
	if off < 4 || length < 0 || length > math.MaxInt || off > p.size-8 || length > p.size-8-off {
		return dst[:0], ErrCorrupt
	}
	n := int(length)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	read, err := p.r.ReadAt(dst, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return dst[:0], err
	}
	if read != n {
		return dst[:0], ErrCorrupt
	}
	return dst, nil
}

func decompressPage(dst, src []byte, codec int32, uncompSize int) ([]byte, error) {
	if uncompSize < 0 || uncompSize > maxPageBytes {
		return dst[:0], ErrCorrupt
	}
	switch codec {
	case CodecUncompressed:
		if len(src) != uncompSize {
			return dst[:0], ErrCorrupt
		}
		if cap(dst) < uncompSize {
			dst = make([]byte, uncompSize)
		} else {
			dst = dst[:uncompSize]
		}
		copy(dst, src)
		return dst, nil
	case CodecSnappy:
		return snappyDecompressInto(dst, src, uncompSize)
	case CodecLZ4Raw:
		return lz4RawDecompressInto(dst, src, uncompSize)
	default:
		return dst[:0], ErrUnsupportedEncoding
	}
}

// ScanParquetColumnsInto reads only projected columns from row groups that pass
// min/max predicate pushdown into caller-owned dst, reusing sc for 0 B/op,
// 0 allocs/op warm scans.
func (p *ParquetReader) ScanParquetColumnsInto(
	projCols []string,
	preds []ParquetPredicate,
	dst *ParquetBatch,
	sc *ParquetScratch,
) (ParquetScanStats, error) {
	if dst == nil {
		return ParquetScanStats{}, ErrInvalidInput
	}
	if sc == nil {
		sc = &ParquetScratch{}
	}
	totalCols := len(p.meta.Schema.Columns)
	if len(projCols) == 0 {
		sc.projIdx = sc.projIdx[:0]
		for i := range totalCols {
			sc.projIdx = append(sc.projIdx, i)
		}
	} else {
		sc.projIdx = sc.projIdx[:0]
		for _, name := range projCols {
			ci, ok := p.idx[name]
			if !ok {
				return ParquetScanStats{}, ErrUnknownColumn
			}
			sc.projIdx = append(sc.projIdx, ci)
		}
	}
	sc.predIdx = sc.predIdx[:0]
	for i := range preds {
		ci, ok := p.idx[preds[i].ColName]
		if !ok {
			return ParquetScanStats{}, ErrUnknownColumn
		}
		sc.predIdx = append(sc.predIdx, ci)
	}

	dst.Reset(len(sc.projIdx))
	for pi, ci := range sc.projIdx {
		dst.Cols[pi].Type = p.meta.Schema.Columns[ci].Type
		dst.Names[pi] = p.meta.Schema.Columns[ci].Name
	}

	stats := ParquetScanStats{
		RowGroupsTotal: len(p.meta.RowGroups),
		ColumnsTotal:   totalCols,
		ColumnsRead:    len(sc.projIdx),
		FileBytes:      p.size,
	}

	for rgIdx := range p.meta.RowGroups {
		rg := &p.meta.RowGroups[rgIdx]
		matched := true
		for pi := range preds {
			ci := sc.predIdx[pi]
			cc := &rg.Columns[ci]
			if !rowGroupMatchesPredicate(cc.Type, &cc.Stats, &preds[pi]) {
				matched = false
				break
			}
		}
		if !matched {
			stats.RowGroupsPruned++
			continue
		}
		stats.RowGroupsRead++
		stats.RowsScanned += rg.NumRows
		dst.NumRows += int(rg.NumRows)

		for pi, ci := range sc.projIdx {
			cs := &p.meta.Schema.Columns[ci]
			cc := &rg.Columns[ci]
			if cc.Type != cs.Type {
				return stats, ErrCorrupt
			}
			startOff := cc.DataPageOffset
			if cc.HasDictOffset && cc.DictPageOffset < startOff {
				startOff = cc.DictPageOffset
			}
			chunk, err := p.readExactRange(sc.rawChunk, startOff, cc.TotalCompressedLen)
			if err != nil {
				return stats, err
			}
			sc.rawChunk = chunk
			stats.BytesRead += int64(len(chunk))
			if err := decodeColumnChunkInto(&dst.Cols[pi], cs, cc, chunk, int(rg.NumRows), sc); err != nil {
				return stats, err
			}
		}
	}
	return stats, nil
}

func decodeColumnChunkInto(
	dst *ColumnBatch,
	cs *ColumnSchema,
	cc *ColumnChunkMeta,
	chunk []byte,
	rgRows int,
	sc *ParquetScratch,
) error {
	pos := 0
	hasDict := false
	dictCount := 0
	sc.dictArena = sc.dictArena[:0]
	sc.dictOff = sc.dictOff[:0]
	sc.dictLen = sc.dictLen[:0]
	sc.dictI32 = sc.dictI32[:0]
	sc.dictI64 = sc.dictI64[:0]
	sc.dictF32 = sc.dictF32[:0]
	sc.dictF64 = sc.dictF64[:0]

	rowsDecoded := 0
	for pos < len(chunk) && rowsDecoded < rgRows {
		ph, hLen, err := readPageHeader(chunk[pos:])
		if err != nil {
			return err
		}
		pos += hLen
		if len(chunk)-pos < int(ph.CompressedPageSize) {
			return ErrCorrupt
		}
		comp := chunk[pos : pos+int(ph.CompressedPageSize)]
		pos += int(ph.CompressedPageSize)
		if ph.HasCRC && crc32.ChecksumIEEE(comp) != ph.CRC {
			return ErrCorrupt
		}
		page, err := decompressPage(sc.pageBuf, comp, cc.Codec, int(ph.UncompressedPageSize))
		if err != nil {
			return err
		}
		sc.pageBuf = page

		switch ph.Type {
		case pageTypeDictionary:
			if hasDict {
				return ErrCorrupt
			}
			hasDict = true
			dictCount = int(ph.NumValues)
			if err := decodeDictionaryPage(cs.Type, page, dictCount, sc); err != nil {
				return err
			}
		case pageTypeData:
			nVals := int(ph.NumValues)
			if nVals < 0 || nVals > rgRows-rowsDecoded {
				return ErrCorrupt
			}
			pOff := 0
			nonNull := nVals
			if cs.Optional {
				if len(page) < 4 {
					return ErrCorrupt
				}
				defLen := int(binary.LittleEndian.Uint32(page[0:4]))
				pOff = 4
				if defLen < 0 || len(page)-pOff < defLen {
					return ErrCorrupt
				}
				defVals, derr := rleDecodeHybridInto(sc.idxBuf, page[pOff:pOff+defLen], 1, nVals)
				if derr != nil {
					return derr
				}
				sc.idxBuf = defVals
				pOff += defLen
				nonNull = 0
				for _, d := range defVals {
					if d > 1 {
						return ErrCorrupt
					}
					if d == 1 {
						nonNull++
					}
				}
				if nonNull < nVals {
					if !dst.HasNull {
						dst.HasNull = true
						// Backfill previous non-null rows as valid.
						prevLen := dst.Len
						for range prevLen {
							dst.Valid = append(dst.Valid, true)
						}
					}
				}
				if dst.HasNull {
					for _, d := range defVals {
						dst.Valid = append(dst.Valid, d == 1)
					}
				}
			}
			body := page[pOff:]
			if err := decodeDataPageValues(dst, cs, ph.Encoding, body, nVals, nonNull, hasDict, dictCount, sc); err != nil {
				return err
			}
			dst.Len += nVals
			rowsDecoded += nVals
		default:
			return ErrUnsupportedEncoding
		}
	}
	if rowsDecoded != rgRows {
		return ErrCorrupt
	}
	return nil
}

func decodeDictionaryPage(colType int32, page []byte, count int, sc *ParquetScratch) error {
	if count < 0 {
		return ErrCorrupt
	}
	switch colType {
	case TypeByteArr:
		sc.dictArena = append(sc.dictArena[:0], page...)
		pos := 0
		for range count {
			if len(sc.dictArena)-pos < 4 {
				return ErrCorrupt
			}
			lnU := binary.LittleEndian.Uint32(sc.dictArena[pos : pos+4])
			pos += 4
			if uint64(lnU) > uint64(len(sc.dictArena)-pos) {
				return ErrCorrupt
			}
			ln := int(lnU)
			sc.dictOff = append(sc.dictOff, uint32(pos))
			sc.dictLen = append(sc.dictLen, uint32(ln))
			pos += ln
		}
		if pos != len(sc.dictArena) {
			return ErrCorrupt
		}
	case TypeInt32:
		if int64(count)*4 != int64(len(page)) {
			return ErrCorrupt
		}
		for i := range count {
			sc.dictI32 = append(sc.dictI32, int32(binary.LittleEndian.Uint32(page[i*4:])))
		}
	case TypeInt64:
		if int64(count)*8 != int64(len(page)) {
			return ErrCorrupt
		}
		for i := range count {
			sc.dictI64 = append(sc.dictI64, int64(binary.LittleEndian.Uint64(page[i*8:])))
		}
	case TypeFloat:
		if int64(count)*4 != int64(len(page)) {
			return ErrCorrupt
		}
		for i := range count {
			sc.dictF32 = append(sc.dictF32, math.Float32frombits(binary.LittleEndian.Uint32(page[i*4:])))
		}
	case TypeDouble:
		if int64(count)*8 != int64(len(page)) {
			return ErrCorrupt
		}
		for i := range count {
			sc.dictF64 = append(sc.dictF64, math.Float64frombits(binary.LittleEndian.Uint64(page[i*8:])))
		}
	default:
		return ErrUnsupportedEncoding
	}
	return nil
}

func decodeDataPageValues(
	dst *ColumnBatch,
	cs *ColumnSchema,
	enc int32,
	body []byte,
	nVals, nonNull int,
	hasDict bool,
	dictCount int,
	sc *ParquetScratch,
) error {
	// Capture def levels slice reference safely (null indices are def == 0).
	var defs []uint32
	if cs.Optional && nonNull < nVals {
		defs = sc.idxBuf[:nVals]
	}

	switch enc {
	case EncodingPlain:
		return decodePlainInto(dst, cs.Type, body, nVals, nonNull, defs)
	case EncodingRLEDictionary, EncodingPlainDictionary:
		if !hasDict || len(body) < 1 {
			return ErrCorrupt
		}
		bw := int(body[0])
		if bw > 32 {
			return ErrCorrupt
		}
		codes, err := rleDecodeHybridInto(sc.defBufToU32(), body[1:], bw, nonNull)
		if err != nil {
			return err
		}
		return applyDictCodes(dst, cs.Type, codes, dictCount, nVals, defs, sc)
	case EncodingDeltaBinaryPacked:
		vals, consumed, err := deltaDecodeInt64Into(sc.deltaBuf, body, nonNull)
		if err != nil || consumed != len(body) {
			return ErrCorrupt
		}
		sc.deltaBuf = vals
		k := 0
		switch cs.Type {
		case TypeInt64:
			for r := range nVals {
				if defs != nil && defs[r] == 0 {
					dst.Int64s = append(dst.Int64s, 0)
					continue
				}
				dst.Int64s = append(dst.Int64s, vals[k])
				k++
			}
		case TypeInt32:
			for r := range nVals {
				if defs != nil && defs[r] == 0 {
					dst.Int32s = append(dst.Int32s, 0)
					continue
				}
				if vals[k] < math.MinInt32 || vals[k] > math.MaxInt32 {
					return ErrCorrupt
				}
				dst.Int32s = append(dst.Int32s, int32(vals[k]))
				k++
			}
		default:
			return ErrUnsupportedEncoding
		}
		return nil
	default:
		return ErrUnsupportedEncoding
	}
}

func (sc *ParquetScratch) defBufToU32() []uint32 {
	// Separate reusable buffer for dictionary code decoding (must not alias idxBuf def levels).
	return sc.rleCodes[:0]
}

func applyDictCodes(
	dst *ColumnBatch,
	colType int32,
	codes []uint32,
	dictCount, nVals int,
	defs []uint32,
	sc *ParquetScratch,
) error {
	sc.rleCodes = codes
	k := 0
	switch colType {
	case TypeByteArr:
		dst.Bytes = slices.Grow(dst.Bytes, nVals)
		if defs == nil {
			for r := range nVals {
				raw := codes[r]
				if uint64(raw) >= uint64(dictCount) {
					return ErrCorrupt
				}
				c := int(raw)
				dOff := sc.dictOff[c]
				dLen := sc.dictLen[c]
				b := sc.dictArena[dOff : dOff+dLen]
				off := len(dst.Arena)
				dst.Arena = append(dst.Arena, b...)
				dst.Bytes = append(dst.Bytes, dst.Arena[off:off+len(b)])
			}
			break
		}
		for r := range nVals {
			if defs[r] == 0 {
				dst.Bytes = append(dst.Bytes, nil)
				continue
			}
			raw := codes[k]
			k++
			if uint64(raw) >= uint64(dictCount) {
				return ErrCorrupt
			}
			c := int(raw)
			dOff := sc.dictOff[c]
			dLen := sc.dictLen[c]
			b := sc.dictArena[dOff : dOff+dLen]
			off := len(dst.Arena)
			dst.Arena = append(dst.Arena, b...)
			dst.Bytes = append(dst.Bytes, dst.Arena[off:off+len(b)])
		}
	case TypeInt32:
		dst.Int32s = slices.Grow(dst.Int32s, nVals)
		for r := range nVals {
			if defs != nil && defs[r] == 0 {
				dst.Int32s = append(dst.Int32s, 0)
				continue
			}
			raw := codes[k]
			k++
			if uint64(raw) >= uint64(dictCount) {
				return ErrCorrupt
			}
			dst.Int32s = append(dst.Int32s, sc.dictI32[raw])
		}
	case TypeInt64:
		dst.Int64s = slices.Grow(dst.Int64s, nVals)
		for r := range nVals {
			if defs != nil && defs[r] == 0 {
				dst.Int64s = append(dst.Int64s, 0)
				continue
			}
			raw := codes[k]
			k++
			if uint64(raw) >= uint64(dictCount) {
				return ErrCorrupt
			}
			dst.Int64s = append(dst.Int64s, sc.dictI64[raw])
		}
	case TypeFloat:
		dst.Floats = slices.Grow(dst.Floats, nVals)
		for r := range nVals {
			if defs != nil && defs[r] == 0 {
				dst.Floats = append(dst.Floats, 0)
				continue
			}
			raw := codes[k]
			k++
			if uint64(raw) >= uint64(dictCount) {
				return ErrCorrupt
			}
			dst.Floats = append(dst.Floats, sc.dictF32[raw])
		}
	case TypeDouble:
		dst.Doubles = slices.Grow(dst.Doubles, nVals)
		for r := range nVals {
			if defs != nil && defs[r] == 0 {
				dst.Doubles = append(dst.Doubles, 0)
				continue
			}
			raw := codes[k]
			k++
			if uint64(raw) >= uint64(dictCount) {
				return ErrCorrupt
			}
			dst.Doubles = append(dst.Doubles, sc.dictF64[raw])
		}
	default:
		return ErrUnsupportedEncoding
	}
	return nil
}

func decodePlainInto(dst *ColumnBatch, colType int32, body []byte, nVals, nonNull int, defs []uint32) error {
	pos := 0
	switch colType {
	case TypeBoolean:
		need := (nonNull + 7) / 8
		if len(body) < need {
			return ErrCorrupt
		}
		base := len(dst.Bools)
		dst.Bools = slices.Grow(dst.Bools, nVals)[:base+nVals]
		if defs == nil {
			for r := range nVals {
				dst.Bools[base+r] = body[r>>3]&(1<<uint(r&7)) != 0
			}
			return nil
		}
		k := 0
		for r := range nVals {
			if defs[r] == 0 {
				dst.Bools[base+r] = false
				continue
			}
			dst.Bools[base+r] = body[k>>3]&(1<<uint(k&7)) != 0
			k++
		}
	case TypeInt32:
		if int64(nonNull)*4 != int64(len(body)) {
			return ErrCorrupt
		}
		base := len(dst.Int32s)
		dst.Int32s = slices.Grow(dst.Int32s, nVals)[:base+nVals]
		if defs == nil {
			for r := range nVals {
				dst.Int32s[base+r] = int32(binary.LittleEndian.Uint32(body[pos:]))
				pos += 4
			}
			return nil
		}
		for r := range nVals {
			if defs[r] == 0 {
				dst.Int32s[base+r] = 0
				continue
			}
			dst.Int32s[base+r] = int32(binary.LittleEndian.Uint32(body[pos:]))
			pos += 4
		}
	case TypeInt64:
		if int64(nonNull)*8 != int64(len(body)) {
			return ErrCorrupt
		}
		base := len(dst.Int64s)
		dst.Int64s = slices.Grow(dst.Int64s, nVals)[:base+nVals]
		if defs == nil {
			for r := range nVals {
				dst.Int64s[base+r] = int64(binary.LittleEndian.Uint64(body[pos:]))
				pos += 8
			}
			return nil
		}
		for r := range nVals {
			if defs[r] == 0 {
				dst.Int64s[base+r] = 0
				continue
			}
			dst.Int64s[base+r] = int64(binary.LittleEndian.Uint64(body[pos:]))
			pos += 8
		}
	case TypeFloat:
		if int64(nonNull)*4 != int64(len(body)) {
			return ErrCorrupt
		}
		base := len(dst.Floats)
		dst.Floats = slices.Grow(dst.Floats, nVals)[:base+nVals]
		if defs == nil {
			for r := range nVals {
				dst.Floats[base+r] = math.Float32frombits(binary.LittleEndian.Uint32(body[pos:]))
				pos += 4
			}
			return nil
		}
		for r := range nVals {
			if defs[r] == 0 {
				dst.Floats[base+r] = 0
				continue
			}
			dst.Floats[base+r] = math.Float32frombits(binary.LittleEndian.Uint32(body[pos:]))
			pos += 4
		}
	case TypeDouble:
		if int64(nonNull)*8 != int64(len(body)) {
			return ErrCorrupt
		}
		base := len(dst.Doubles)
		dst.Doubles = slices.Grow(dst.Doubles, nVals)[:base+nVals]
		if defs == nil {
			for r := range nVals {
				dst.Doubles[base+r] = math.Float64frombits(binary.LittleEndian.Uint64(body[pos:]))
				pos += 8
			}
			return nil
		}
		for r := range nVals {
			if defs[r] == 0 {
				dst.Doubles[base+r] = 0
				continue
			}
			dst.Doubles[base+r] = math.Float64frombits(binary.LittleEndian.Uint64(body[pos:]))
			pos += 8
		}
	case TypeByteArr:
		dst.Bytes = slices.Grow(dst.Bytes, nVals)
		dst.Arena = slices.Grow(dst.Arena, len(body))
		for r := range nVals {
			if defs != nil && defs[r] == 0 {
				dst.Bytes = append(dst.Bytes, nil)
				continue
			}
			if len(body)-pos < 4 {
				return ErrCorrupt
			}
			lnU := binary.LittleEndian.Uint32(body[pos : pos+4])
			pos += 4
			if uint64(lnU) > uint64(len(body)-pos) {
				return ErrCorrupt
			}
			ln := int(lnU)
			off := len(dst.Arena)
			dst.Arena = append(dst.Arena, body[pos:pos+ln]...)
			dst.Bytes = append(dst.Bytes, dst.Arena[off:off+ln])
			pos += ln
		}
		if pos != len(body) {
			return ErrCorrupt
		}
	default:
		return ErrUnsupportedEncoding
	}
	return nil
}

// --- Direct Bridge to storeio.VPK2 / VPT2 ------------------------------------

// WriteVPT2FromParquet scans matching row groups and projected columns directly
// from r and builds an immutable, CRC32C-authenticated storeio.VPK2Table with
// VLI2 PGM-Index cross-leaf routing and zero intermediate JSON serialization.
func WriteVPT2FromParquet(
	r *ParquetReader,
	projCols []string,
	preds []ParquetPredicate,
	opts storeio.VPK2TableOptions,
) (*storeio.VPK2Table, ParquetScanStats, error) {
	if r == nil {
		return nil, ParquetScanStats{}, ErrInvalidInput
	}
	var batch ParquetBatch
	var sc ParquetScratch
	stats, err := r.ScanParquetColumnsInto(projCols, preds, &batch, &sc)
	if err != nil {
		return nil, stats, err
	}
	nCols := len(batch.Cols)
	if nCols == 0 {
		return nil, stats, ErrInvalidInput
	}
	vSchema := storeio.VPK1Schema{Cols: make([]storeio.VPK1ColSchema, nCols)}
	vCols := make([]storeio.VPK1ColumnInput, nCols)

	for i := range nCols {
		cb := &batch.Cols[i]
		name := batch.Names[i]
		var in storeio.VPK1ColumnInput
		if cb.HasNull {
			in.Valid = cb.Valid
		}
		switch cb.Type {
		case TypeInt64:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1Int64}
			in.Ints = cb.Int64s
		case TypeInt32:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1Int64}
			up := make([]int64, len(cb.Int32s))
			for k, v := range cb.Int32s {
				up[k] = int64(v)
			}
			in.Ints = up
		case TypeDouble:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1Float64}
			in.Floats = cb.Doubles
		case TypeFloat:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1Float64}
			up := make([]float64, len(cb.Floats))
			for k, v := range cb.Floats {
				up[k] = float64(v)
			}
			in.Floats = up
		case TypeBoolean:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1Bool}
			in.Bools = cb.Bools
		case TypeByteArr:
			vSchema.Cols[i] = storeio.VPK1ColSchema{Name: name, Kind: storeio.VPK1String}
			in.Strings = cb.Bytes
		default:
			return nil, stats, ErrUnsupportedEncoding
		}
		vCols[i] = in
	}

	tbl, err := storeio.BuildVPK2Table(vSchema, vCols, opts)
	if err != nil {
		return nil, stats, err
	}
	return tbl, stats, nil
}
