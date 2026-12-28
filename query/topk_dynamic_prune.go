package query

// Dynamic threshold-propagating, zone-map block-skipping Top-K engine over
// internal/colview columns.
//
// Design invariants:
//   - Zero unsafe, zero background goroutines, zero mutable hot-path maps.
//   - Warm scans allocate 0 B/op (0 allocs/op) when reusing DynamicTopKScanner
//     and caller-owned output slices.
//   - Exact PostgreSQL 16 ordering parity across ASC/DESC, NULLS FIRST/LAST,
//     IEEE-754 -0.0 == +0.0, PostgreSQL NaN > +Inf semantics, and tie-breaking
//     by rowID (ASC or DESC).
//   - Blocks are organized in a bottom-up O(B) priority heap ordered by each
//     block's best possible row (rank bound + best tie-break rowID). The first
//     time the best remaining block cannot outrank the K-th heap threshold,
//     every remaining block is skipped immediately in O(1).
//   - Payload columns are late-materialized strictly for the K winning rowIDs.

import (
	"bytes"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/colview"
)

const defaultTopKBlockSize = 1024

var (
	// ErrTopKInvalidZoneMap reports a nil, empty, or mismatched ZoneMapIndex.
	ErrTopKInvalidZoneMap = errors.New("query: dynamic top-k zone map mismatch")
	// ErrTopKUnsupportedKind reports a column kind not supported by DynamicTopKScanner.
	ErrTopKUnsupportedKind = errors.New("query: dynamic top-k unsupported column kind")
	// ErrTopKInvalidPayload reports an out-of-bounds payload column or mismatched shape.
	ErrTopKInvalidPayload = errors.New("query: dynamic top-k invalid payload column")
)

// BlockZoneMap stores exact per-block [min, max] bounds and null/NaN metadata
// for a contiguous row range [Start, End) of a single column.
type BlockZoneMap struct {
	Start        uint32
	End          uint32
	NonNullCount uint32
	HasNull      bool
	HasNaN       bool
	HasNonNaN    bool

	MinInt int64
	MaxInt int64

	MinFlt float64
	MaxFlt float64

	// For ColDictText: MinBytes/MaxBytes alias col.Dict entries (zero copy).
	// When the index has DictSorted == true, MinCode/MaxCode allow single-cycle
	// integer bound comparisons.
	MinBytes []byte
	MaxBytes []byte
	MinCode  uint32
	MaxCode  uint32
}

// ZoneMapIndex holds immutable per-block bounds for a colview.ColView.
// Once constructed, it is safe for concurrent read-only use by multiple
// DynamicTopKScanner instances.
type ZoneMapIndex struct {
	BlockSize  int
	RowCount   int
	Kind       colview.ColKind
	DictSorted bool
	Blocks     []BlockZoneMap
	Dict       [][]byte
}

// TopKStats reports block-skipping and scan telemetry for a DynamicTopKScanner call.
type TopKStats struct {
	TotalBlocks   int
	BlocksVisited int
	BlocksSkipped int
	RowsScanned   int
	RowsAccepted  int
	EarlyStopped  bool
}

// SkipRate returns the fraction of blocks skipped in [0, 1].
func (s TopKStats) SkipRate() float64 {
	if s.TotalBlocks <= 0 {
		return 0
	}
	return float64(s.BlocksSkipped) / float64(s.TotalBlocks)
}

// TopKResultRow holds a single late-materialized value for a winning rowID.
// TextVal aliases the source column dictionary (zero copy).
type TopKResultRow struct {
	RowID   uint32
	Valid   bool
	IntVal  int64
	FltVal  float64
	BoolVal bool
	TextVal []byte
}

// BuildZoneMapIndex constructs a ZoneMapIndex for col using blockSize rows per
// block (defaults to 1024 when blockSize <= 0).
func BuildZoneMapIndex(col colview.ColView, blockSize int) (ZoneMapIndex, error) {
	var idx ZoneMapIndex
	if err := BuildZoneMapIndexInto(&idx, col, blockSize); err != nil {
		return ZoneMapIndex{}, err
	}
	return idx, nil
}

// BuildZoneMapIndexInto rebuilds dst in place reusing its Blocks slice when
// capacity permits.
func BuildZoneMapIndexInto(dst *ZoneMapIndex, col colview.ColView, blockSize int) error {
	if err := col.Validate(); err != nil {
		return err
	}
	switch col.Kind {
	case colview.ColInt64, colview.ColFloat64, colview.ColDictText:
	default:
		return ErrTopKUnsupportedKind
	}
	if blockSize <= 0 {
		blockSize = defaultTopKBlockSize
	}
	nRows := col.RowCount
	nBlocks := 0
	if nRows > 0 {
		nBlocks = (nRows-1)/blockSize + 1
	}
	dst.Blocks = resizeFileProjection(dst.Blocks, nBlocks)
	dst.BlockSize = blockSize
	dst.RowCount = nRows
	dst.Kind = col.Kind
	dst.Dict = nil
	dst.DictSorted = false

	switch col.Kind {
	case colview.ColInt64:
		dst.indexInts(col)
	case colview.ColFloat64:
		dst.indexFloats(col)
	case colview.ColDictText:
		return dst.indexText(col)
	}
	return nil
}

func (dst *ZoneMapIndex) indexInts(col colview.ColView) {
	nRows, blockSize := dst.RowCount, dst.BlockSize
	hasNullBitmap := len(col.Nulls) > 0
	vals := col.Ints[:nRows]
	for b := range dst.Blocks {
		start := b * blockSize
		end := min(start+blockSize, nRows)
		z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
		first := true
		for r := start; r < end; r++ {
			if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
				z.HasNull = true
				continue
			}
			v := vals[r]
			z.NonNullCount++
			if first {
				z.MinInt = v
				z.MaxInt = v
				z.HasNonNaN = true
				first = false
				continue
			}
			if v < z.MinInt {
				z.MinInt = v
			} else if v > z.MaxInt {
				z.MaxInt = v
			}
		}
		dst.Blocks[b] = z
	}
}

func (dst *ZoneMapIndex) indexFloats(col colview.ColView) {
	nRows, blockSize := dst.RowCount, dst.BlockSize
	hasNullBitmap := len(col.Nulls) > 0
	vals := col.Floats[:nRows]
	for b := range dst.Blocks {
		start := b * blockSize
		end := min(start+blockSize, nRows)
		z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
		first := true
		for r := start; r < end; r++ {
			if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
				z.HasNull = true
				continue
			}
			v := vals[r]
			z.NonNullCount++
			if math.IsNaN(v) {
				z.HasNaN = true
				continue
			}
			if first {
				z.MinFlt = v
				z.MaxFlt = v
				z.HasNonNaN = true
				first = false
				continue
			}
			if v < z.MinFlt {
				z.MinFlt = v
			} else if v > z.MaxFlt {
				z.MaxFlt = v
			}
		}
		dst.Blocks[b] = z
	}
}

func (dst *ZoneMapIndex) indexText(col colview.ColView) error {
	nRows, blockSize := dst.RowCount, dst.BlockSize
	hasNullBitmap := len(col.Nulls) > 0
	codes := col.DictCodes[:nRows]
	dict := col.Dict
	dst.Dict = dict
	dictSorted := isDictLexSorted(dict)
	dst.DictSorted = dictSorted
	for b := range dst.Blocks {
		start := b * blockSize
		end := min(start+blockSize, nRows)
		z := BlockZoneMap{Start: uint32(start), End: uint32(end)}
		first := true
		for r := start; r < end; r++ {
			if hasNullBitmap && colview.IsNullBit(col.Nulls, r) {
				z.HasNull = true
				continue
			}
			c := codes[r]
			if uint64(c) >= uint64(len(dict)) {
				return colview.ErrInvalidShape
			}
			s := dict[c]
			z.NonNullCount++
			if first {
				z.MinCode = c
				z.MaxCode = c
				z.MinBytes = s
				z.MaxBytes = s
				z.HasNonNaN = true
				first = false
				continue
			}
			if dictSorted {
				if c < z.MinCode {
					z.MinCode = c
					z.MinBytes = s
				} else if c > z.MaxCode {
					z.MaxCode = c
					z.MaxBytes = s
				}
			} else {
				if bytes.Compare(s, z.MinBytes) < 0 {
					z.MinCode = c
					z.MinBytes = s
				} else if bytes.Compare(s, z.MaxBytes) > 0 {
					z.MaxCode = c
					z.MaxBytes = s
				}
			}
		}
		dst.Blocks[b] = z
	}
	return nil
}

func isDictLexSorted(dict [][]byte) bool {
	for i := 1; i < len(dict); i++ {
		if bytes.Compare(dict[i-1], dict[i]) >= 0 {
			return false
		}
	}
	return true
}

// cmpFloatPG compares two float64 values using PostgreSQL total order:
// NaN > +Inf > finite > -Inf, all NaNs equal, and -0.0 == +0.0.
func cmpFloatPG(a, b float64) int {
	aNaN := math.IsNaN(a)
	bNaN := math.IsNaN(b)
	if aNaN {
		if bNaN {
			return 0
		}
		return 1
	}
	if bNaN {
		return -1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func bestBlockRowID(z BlockZoneMap, tieBreakAsc bool) uint32 {
	if tieBreakAsc {
		return z.Start
	}
	return z.End - 1
}

// tieRowIDOutranks reports whether block z's best possible rowID can beat worstID.
func tieRowIDOutranks(z BlockZoneMap, worstID uint32, tieBreakAsc bool) bool {
	if tieBreakAsc {
		return z.Start < worstID
	}
	return z.End-1 > worstID
}

// blockClass returns the coarse nullability ranking class of block z's best
// possible row under spec: 0 = best (NULL when NULLS FIRST, non-NULL when
// NULLS LAST), 1 = middle, 2 = all-null under NULLS LAST (worst).
func blockBestIsNull(z BlockZoneMap, nullsLast bool) bool {
	if !nullsLast {
		return z.HasNull
	}
	return z.NonNullCount == 0
}

func cmpNullClass(aNull, bNull, nullsLast bool) int {
	if aNull == bNull {
		return 0
	}
	if nullsLast {
		if !aNull {
			return -1
		}
		return 1
	}
	if aNull {
		return -1
	}
	return 1
}

func cmpTieRowID(aID, bID uint32, tieBreakAsc bool) int {
	if aID == bID {
		return 0
	}
	if tieBreakAsc {
		if aID < bID {
			return -1
		}
		return 1
	}
	if aID > bID {
		return -1
	}
	return 1
}
