package storeio

import (
	"bytes"
	"errors"
	"hash/crc32"
	"math"
)

// VJS1 is a self-describing, fail-closed adaptive structural JSONB column
// shredder format. A batch of JSON objects is profiled in O(1) via stratified
// sampling (< 50 us per 64K rows). Hot scalar keys (int64, float64, bool,
// string) are shredded into flat compressed columns (CSC1 for int64/float64/
// string and residual JSON objects; packed 1-bit bitmap for bool), with exact
// separate presence and explicit JSON null bitmaps so PG JSON semantics
// (absent key vs {"k": null}) remain lossless. Rare tail keys and
// type-conflicting values fall back verbatim into the residual JSON column.
//
// Frame layout (little-endian):
//
//	header (24 bytes):
//	  [0..3]   magic     = "VJS1"
//	  [4]      version   = 1
//	  [5]      flags     = 0 (reserved)
//	  [6..7]   colCount  uint16 (<= 64)
//	  [8..11]  rowCount  uint32 (<= 1<<20)
//	  [12..15] dirLen    uint32
//	  [16..19] bodyLen   uint32
//	  [20..23] reserved  uint32 (must be 0)
//	directory (dirLen bytes):
//	  colCount entries:
//	    keyLen     uint16
//	    keyBytes   [keyLen]byte
//	    colType    uint8 (ShredInt64..ShredString)
//	    colFlags   uint8 (bit0=hasNulls, bit1=hasFallback)
//	    presentLen uint32 (0 when every row is present)
//	    nullLen    uint32 (0 when !hasNulls)
//	    dataLen    uint32
//	    presentOff uint32 (relative to body)
//	    nullOff    uint32 (relative to body)
//	    dataOff    uint32 (relative to body)
//	  residual descriptor (16 bytes):
//	    resFlagLen uint32 (0 when all residuals empty)
//	    resLen     uint32 (0 when all residuals empty)
//	    resFlagOff uint32
//	    resOff     uint32
//	body (bodyLen bytes)
//	trailer (4 bytes): Castagnoli CRC32C over header + directory + body
const (
	vjsMagic0 = 'V'
	vjsMagic1 = 'J'
	vjsMagic2 = 'S'
	vjsMagic3 = '1'

	vjsVersion     uint8  = 1
	vjsHeaderLen          = 24
	vjsTrailerLen         = 4
	vjsMaxCols            = 64
	vjsMaxRows     uint32 = 1 << 20
	vjsMaxKeyLen          = 1024
	vjsSampleMax          = 256
	vjsResDescLen         = 16
	vjsColFlagNull uint8  = 1 << 0
	vjsColFlagFall uint8  = 1 << 1
)

var (
	vjsCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrShredCorrupt reports a VJS1 frame failing magic, version, CRC32C,
	// bounds, overlap, or nested CSC1 integrity validation.
	ErrShredCorrupt = errors.New("storeio: corrupt VJS1 shredded JSONB frame")
)

// ShredType identifies the scalar type of a shredded JSONB column.
type ShredType uint8

const (
	ShredInt64   ShredType = 0
	ShredFloat64 ShredType = 1
	ShredBool    ShredType = 2
	ShredString  ShredType = 3
)

// ShredOptions controls adaptive profiling and column promotion thresholds.
type ShredOptions struct {
	MaxCols       int     // defaults to 32 (capped at 64)
	MinPresence   float64 // defaults to 0.50
	MinTypePurity float64 // defaults to 0.85
	MaxSampleRows int     // defaults to 64 (O(1) stratified sampling)
}

func (o ShredOptions) normalized() ShredOptions {
	if o.MaxCols <= 0 || o.MaxCols > vjsMaxCols {
		o.MaxCols = 32
	}
	if o.MinPresence <= 0 || o.MinPresence > 1 {
		o.MinPresence = 0.50
	}
	if o.MinTypePurity <= 0 || o.MinTypePurity > 1 {
		o.MinTypePurity = 0.85
	}
	if o.MaxSampleRows <= 0 || o.MaxSampleRows > vjsSampleMax {
		o.MaxSampleRows = 64
	}
	return o
}

// ShredColumnSchema describes one promoted hot JSONB path.
type ShredColumnSchema struct {
	Key    []byte
	Type   ShredType
	Seen   int
	Purity float64
}

// ShredProfile summarizes the result of profiling a JSONB batch.
type ShredProfile struct {
	SampledRows int
	Cols        []ShredColumnSchema
}

type shredStat struct {
	key     []byte
	hash    uint64
	seen    int
	nNull   int
	nInt    int
	nFloat  int
	nBool   int
	nString int
	nOther  int
}

// ShredScratch owns reusable scratch buffers so profiling, encoding, opening,
// reconstructing, and querying execute at 0 B/op, 0 allocs/op warm.
// Not safe for concurrent sharing across goroutines.
type ShredScratch struct {
	stats      []shredStat
	statKeyBuf []byte
	statIdx    []int32
	statHash   []uint64

	colHash   []uint64
	colSlot   []int32
	colKeyBuf []byte

	colPresent [][]byte
	colNull    [][]byte
	colValid   [][]byte
	colInt     [][]int64
	colFloat   [][]float64
	colBool    [][]byte
	colStr     [][][]byte
	colDat     [][]byte
	colSpn     [][]ColumnSpan
	colFall    []bool
	colHasNull []bool

	resFlag   []byte
	resBuf    []byte
	resRows   [][]byte
	rowTmp    []byte
	unescBuf  []byte
	colHitRow []uint32
	colSeen   []int
	colSeenG  int

	dirBuf     []byte
	bodyBuf    []byte
	csc        SotaCascadeScratch
	cscBuf     []byte
	selA       []uint32
	selB       []uint32
	hitFlag    []uint8
	decInt     []int64
	decFlt     []float64
	decDat     []byte
	decSpn     []ColumnSpan
	decRes     []byte
	decRSpn    []ColumnSpan
	nnDataBuf  []byte
	nnSpansBuf []ColumnSpan
	probeKV    []jsonKV
}

type shredColView struct {
	key         []byte
	colType     ShredType
	hasNulls    bool
	hasFallback bool
	presentBM   []byte
	nullBM      []byte
	data        []byte
	cscView     CascadeView
}

// ShredView is a validated zero-copy view over a serialized VJS1 frame.
// Once populated by OpenShredViewInto, ShredView is immutable and safe for
// concurrent read/query use when each goroutine supplies its own ShredScratch
// and destination slices.
type ShredView struct {
	raw       []byte
	rows      int
	cols      []shredColView
	colHash   []uint64
	colSlot   []int32
	resFlagBM []byte
	resData   []byte
	hasRes    bool
	resView   CascadeView
}

// Rows returns the number of JSON documents stored in v.
func (v *ShredView) Rows() int { return v.rows }

// ColCount returns the number of promoted shredded columns.
func (v *ShredView) ColCount() int { return len(v.cols) }

// Bytes returns the total serialized VJS1 frame size in bytes.
func (v *ShredView) Bytes() int { return len(v.raw) }

// HasResidual reports whether any row contains residual JSONB bytes.
func (v *ShredView) HasResidual() bool { return v.hasRes }

// ColumnSchema returns the key and type of shredded column i.
func (v *ShredView) ColumnSchema(i int) (key []byte, typ ShredType) {
	c := &v.cols[i]
	return c.key, c.colType
}

// ColumnIndex returns the column slot for key, or -1 if key is not shredded.
func (v *ShredView) ColumnIndex(key []byte) int {
	if len(v.cols) == 0 || len(v.colHash) == 0 {
		return -1
	}
	mask := uint64(len(v.colHash) - 1)
	h := shredHashBytes(key)
	pos := h & mask
	for {
		slot := v.colSlot[pos]
		if slot < 0 {
			return -1
		}
		if v.colHash[pos] == h && bytes.Equal(v.cols[slot].key, key) {
			return int(slot)
		}
		pos = (pos + 1) & mask
	}
}

func shredHashBytes(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func vjsBitGet(bm []byte, i int) bool {
	return bm[i>>3]&(1<<(uint(i)&7)) != 0
}

func vjsBitSet(bm []byte, i int) {
	bm[i>>3] |= 1 << (uint(i) & 7)
}

func vjsBMLen(rows int) int { return (rows + 7) >> 3 }

func vjsEnsureBytes(b []byte, n int) []byte {
	if cap(b) < n {
		return make([]byte, n)
	}
	return b[:n]
}

func vjsEnsureZeroBM(b []byte, n int) []byte {
	b = vjsEnsureBytes(b, n)
	clear(b)
	return b
}

// ProfileJSONBBatch samples up to opts.MaxSampleRows evenly spaced documents
// in O(1) time and selects hot typed scalar keys for shredding. Results are
// appended into outCols (reusing its backing array for 0 allocs warm).
func ProfileJSONBBatch(docs [][]byte, opts ShredOptions, outCols []ShredColumnSchema, sc *ShredScratch) (ShredProfile, error) {
	opts = opts.normalized()
	if sc == nil {
		sc = &ShredScratch{}
	}
	outCols = outCols[:0]
	n := len(docs)
	if n == 0 {
		return ShredProfile{Cols: outCols}, nil
	}
	const tableSize = 256
	const tableMask = tableSize - 1
	if cap(sc.statIdx) < tableSize {
		sc.statIdx = make([]int32, tableSize)
		sc.statHash = make([]uint64, tableSize)
	}
	sc.statIdx = sc.statIdx[:tableSize]
	sc.statHash = sc.statHash[:tableSize]
	for i := range tableSize {
		sc.statIdx[i] = -1
	}
	sc.stats = sc.stats[:0]
	sc.statKeyBuf = sc.statKeyBuf[:0]

	sampleN := min(n, opts.MaxSampleRows)
	for s := range sampleN {
		idx := (s * n) / sampleN
		if err := scanJSONObjectKinds(docs[idx], func(key []byte, kind jsonValKind) {
			h := shredHashBytes(key)
			pos := h & tableMask
			slot := -1
			for range tableSize {
				cur := sc.statIdx[pos]
				if cur < 0 {
					if len(sc.stats) < tableSize/2 {
						slot = len(sc.stats)
						ks := len(sc.statKeyBuf)
						sc.statKeyBuf = append(sc.statKeyBuf, key...)
						sc.stats = append(sc.stats, shredStat{
							key:  sc.statKeyBuf[ks : ks+len(key)],
							hash: h,
						})
						sc.statIdx[pos] = int32(slot)
						sc.statHash[pos] = h
					}
					break
				}
				if sc.statHash[pos] == h && bytes.Equal(sc.stats[cur].key, key) {
					slot = int(cur)
					break
				}
				pos = (pos + 1) & tableMask
			}
			if slot < 0 {
				return
			}
			st := &sc.stats[slot]
			st.seen++
			switch kind {
			case jvNull:
				st.nNull++
			case jvInt:
				st.nInt++
			case jvFloat:
				st.nFloat++
			case jvBool:
				st.nBool++
			case jvString:
				st.nString++
			default:
				st.nOther++
			}
		}, &sc.unescBuf); err != nil {
			return ShredProfile{}, err
		}
	}

	minSeen := int(math.Ceil(float64(sampleN) * opts.MinPresence))
	if minSeen < 1 {
		minSeen = 1
	}
	for i := range sc.stats {
		if len(outCols) >= opts.MaxCols {
			break
		}
		st := &sc.stats[i]
		if st.seen < minSeen {
			continue
		}
		nonNull := st.seen - st.nNull
		if nonNull <= 0 {
			continue
		}
		bestCount := st.nInt
		bestType := ShredInt64
		if st.nFloat > bestCount {
			bestCount, bestType = st.nFloat, ShredFloat64
		}
		if st.nBool > bestCount {
			bestCount, bestType = st.nBool, ShredBool
		}
		if st.nString > bestCount {
			bestCount, bestType = st.nString, ShredString
		}
		purity := float64(bestCount) / float64(nonNull)
		if purity < opts.MinTypePurity {
			continue
		}
		outCols = append(outCols, ShredColumnSchema{
			Key:    st.key,
			Type:   bestType,
			Seen:   st.seen,
			Purity: purity,
		})
	}
	return ShredProfile{SampledRows: sampleN, Cols: outCols}, nil
}

// EncodeShreddedJSONBInto shreds docs according to schema into a fail-closed,
// Castagnoli CRC32C-checked VJS1 frame appended to dst.
