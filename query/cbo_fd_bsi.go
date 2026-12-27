package query

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	sotaMaxExactCols     = 16
	sotaMaxExactStatsBuf = 1024 // holds header + dir + join cols + synthetic exact pred col + CRC32C
	sotaMaxBMSlots       = 16
	sotaSyntheticColID   = uint32(0xFFFFFFFE)

	// VCS1 wire layout constants (mirrors internal/storeio/vcs1_stats.go).
	sotaVCS1HdrLen    = 32
	sotaVCS1DirLen    = 16
	sotaVCS1ColHdrLen = 48
	sotaVCS1MCVLen    = 16
	sotaVCS1CRCLen    = 4
)

// BSIPredBitmap binds a single predicate shape to a live, zero-copy RoaringView
// posting bitmap for sub-microsecond PopCount(AND(...)) intersection.
type BSIPredBitmap struct {
	ColID  uint32
	Op     CBOPredOp
	Key    uint64
	KeyHi  uint64
	Hash   uint64
	Bitmap *storeio.RoaringView
}

// BSIColumnBinding binds a column ID to a live BSI1, VBD1, or VFD1 view.
type BSIColumnBinding struct {
	ColID   uint32
	Kind    storeio.VCS1Kind
	BSI     *storeio.BSIView
	Dict    *storeio.DictBSIView
	VFD     *storeio.FuncDepView
	DetDict *storeio.DictBSIView
}

// BSITableIndex exposes live compressed-domain indexes for exact CBO cardinality
// estimation on one table.
type BSITableIndex struct {
	TableID   uint32
	TotalRows uint64
	Bitmaps   []BSIPredBitmap
	Columns   []BSIColumnBinding
}

// BSICardEstimate captures exact BSI1/Roaring cardinality versus the naive
// independence-assumption estimate (sel(a) * sel(b) * ...).
type BSICardEstimate struct {
	ExactRows        uint64
	TotalRows        uint64
	ExactSelectivity float64
	IndepRows        float64
	SkewFactor       float64
	UsedBSI          bool
	Empty            bool
	PredsEvaluated   int
}

// SOTACBOScratch holds reusable working memory so warm FD rewriting, VFD1
// predicate pushdown, BSI1 exact cardinality intersection, and DPsub join
// ordering execute at 0 B/op, 0 allocs/op. Not safe for concurrent use.
type SOTACBOScratch struct {
	dp   CBODPScratch
	bsi  storeio.BSIScratch
	dict storeio.DictBSIScratch
	vcc  storeio.VCC1Scratch
	rp   storeio.RoaringScratch

	vrpBufA  []byte
	vrpBufB  []byte
	fdVRPBuf []byte
	neqBuf   []byte
	actBuf   []byte
	vA       storeio.RoaringView
	vB       storeio.RoaringView
	vFD      storeio.RoaringView
	vAct     storeio.RoaringView

	bmPtrs  [sotaMaxBMSlots]*storeio.RoaringView
	bmOrder [sotaMaxBMSlots]int
	colIdx  [sotaMaxBMSlots]int
	inSort  [8]int64

	// Zero-CRC32C L1-resident chunk-word scratch (8 KiB each) for < 1 us BSI1/VRP1 PopCount(AND).
	curWords   [1024]uint64
	sliceWords [1024]uint64
	rangeOut   [1024]uint64
	rangeTmp   [1024]uint64
	efTmpA     [4096]uint16
	efTmpB     [4096]uint16

	gbKeys       []uint32
	gbDropped    []DependentCarry
	fdCodes      []uint32
	elimList     []EliminatedJoin
	elimInjected []CBOPredicate
	elimRels     []CBOMultiWayRelation
	elimEdges    []CBOJoinEdge
	elimOrigIdx  [MaxCBODPRelations]int
	elimPreds    [MaxCBODPRelations * 16]CBOPredicate

	exactRels       [MaxCBODPRelations]CBOMultiWayRelation
	exactEdges      [32]CBOJoinEdge
	exactPreds      [MaxCBODPRelations]CBOPredicate
	exactStatsBuf   [MaxCBODPRelations][sotaMaxExactStatsBuf]byte
	exactStatsViews [MaxCBODPRelations]storeio.VCS1StatsView
	exactColIDs     [sotaMaxExactCols]uint32
	exactCols       [sotaMaxExactCols]storeio.VCS1ColumnView
}

// NewSOTACBOScratch allocates a reusable SOTACBOScratch.
func NewSOTACBOScratch() *SOTACBOScratch {
	return &SOTACBOScratch{
		vrpBufA:      make([]byte, 0, 16384),
		vrpBufB:      make([]byte, 0, 16384),
		fdVRPBuf:     make([]byte, 0, 16384),
		neqBuf:       make([]byte, 0, 16384),
		actBuf:       make([]byte, 0, 16384),
		gbKeys:       make([]uint32, 0, sotaMaxFDNodes),
		gbDropped:    make([]DependentCarry, 0, sotaMaxFDNodes),
		fdCodes:      make([]uint32, 0, 256),
		elimList:     make([]EliminatedJoin, 0, MaxCBODPRelations),
		elimInjected: make([]CBOPredicate, 0, MaxCBODPRelations),
		elimRels:     make([]CBOMultiWayRelation, 0, MaxCBODPRelations),
		elimEdges:    make([]CBOJoinEdge, 0, 32),
	}
}

func findPredBitmap(tbl *BSITableIndex, p CBOPredicate) *storeio.RoaringView {
	if tbl == nil || len(tbl.Bitmaps) == 0 {
		return nil
	}
	for i := range tbl.Bitmaps {
		b := &tbl.Bitmaps[i]
		if b.ColID != p.ColID || b.Op != p.Op || b.Bitmap == nil {
			continue
		}
		if p.Kind == storeio.VCS1KindString {
			if b.Hash == p.Hash && b.Key == p.Key && b.KeyHi == p.KeyHi {
				return b.Bitmap
			}
		} else if b.Key == p.Key && b.KeyHi == p.KeyHi {
			return b.Bitmap
		}
	}
	return nil
}

func findColBinding(tbl *BSITableIndex, colID uint32) int {
	if tbl == nil {
		return -1
	}
	for i := range tbl.Columns {
		if tbl.Columns[i].ColID == colID {
			return i
		}
	}
	return -1
}

// indepEstimateRows computes the naive independence-assumption row count
// (RowCount * prod(sel(p_i))) ignoring VCS1 pairwise correlations.
func indepEstimateRows(stats *storeio.VCS1StatsView, preds []CBOPredicate, fallbackTotal uint64) float64 {
	total := float64(fallbackTotal)
	if stats != nil && stats.Verified && stats.RowCount > 0 {
		total = float64(stats.RowCount)
	}
	if total <= 0 {
		return 0
	}
	sel := 1.0
	for i := range preds {
		sel *= CBOSelectivity(stats, preds[i])
	}
	return total * clamp01(sel)
}

func int64FromOrderKey(k uint64, kind storeio.VCS1Kind) int64 {
	if kind == storeio.VCS1KindBool {
		if k != 0 {
			return 1
		}
		return 0
	}
	return int64(k ^ (uint64(1) << 63))
}

func canEvalColPred(cb *BSIColumnBinding, p CBOPredicate, predStr string) bool {
	if cb == nil {
		return false
	}
	if cb.VFD != nil && cb.DetDict != nil && p.Op == CBOPredEq && predStr != "" {
		return true
	}
	if cb.Dict != nil && (p.Op == CBOPredEq || p.Op == CBOPredLikePrefix) && predStr != "" {
		return true
	}
	if cb.BSI != nil {
		switch p.Op {
		case CBOPredEq, CBOPredNEq, CBOPredLT, CBOPredLE, CBOPredGT, CBOPredGE,
			CBOPredBetween, CBOPredIn, CBOPredIsNull, CBOPredIsNotNull:
			return true
		}
	}
	return false
}

// EstimateExactCardinality computes the exact correlated cardinality of a
// conjunction of predicates by intersecting live BSI1/VBD1/VFD1/RoaringView
// bitmaps (PopCount(AND(...))). Returns (est, true) only when ALL predicates
// were evaluated exactly; otherwise returns (est, false) (fail-closed).
// Allocates 0 B/op, 0 allocs/op warm.
func EstimateExactCardinality(
	tbl *BSITableIndex,
	stats *storeio.VCS1StatsView,
	preds []CBOPredicate,
	predStrings []string,
	sc *SOTACBOScratch,
) (BSICardEstimate, bool) {
	var est BSICardEstimate
	if tbl == nil || len(preds) == 0 || len(preds) > sotaMaxBMSlots {
		return est, false
	}
	totalRows := tbl.TotalRows
	if totalRows == 0 && stats != nil && stats.Verified {
		totalRows = stats.RowCount
	}
	if totalRows == 0 {
		return est, false
	}
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	bmCount := 0
	colCount := 0
	for i := range preds {
		p := preds[i]
		pStr := ""
		if i < len(predStrings) {
			pStr = predStrings[i]
		}
		if bm := findPredBitmap(tbl, p); bm != nil {
			sc.bmPtrs[bmCount] = bm
			bmCount++
			continue
		}
		ci := findColBinding(tbl, p.ColID)
		if ci < 0 || !canEvalColPred(&tbl.Columns[ci], p, pStr) {
			return est, false
		}
		sc.colIdx[colCount] = (i << 16) | ci
		colCount++
	}

	// Keep CBOPredIsNull after non-null predicates so mask is populated when possible
	// (and IsNull as final predicate computes mask.Count() - bsi.Count(mask) in O(1)).
	if colCount > 1 {
		write := 0
		for i := range colCount {
			pi := sc.colIdx[i] >> 16
			if preds[pi].Op != CBOPredIsNull {
				if write != i {
					sc.colIdx[write], sc.colIdx[i] = sc.colIdx[i], sc.colIdx[write]
				}
				write++
			}
		}
	}

	var exact uint64
	var mask *storeio.RoaringView
	useA := true

	// Fast path 0: pure RoaringView intersection without 32 KB stack zeroing or CRC32C.
	if bmCount > 0 && colCount == 0 {
		sortBitmapOrder(sc, bmCount)
		first := sc.bmPtrs[sc.bmOrder[0]]
		if first.Count() == 0 {
			exact = 0
		} else if bmCount == 1 {
			exact = first.Count()
		} else if bmCount == 2 {
			exact = vrp1CountAndFast(first, sc.bmPtrs[sc.bmOrder[1]], totalRows, sc)
		} else {
			exact = vrp1CountAndManyFast(&sc.bmPtrs, bmCount, sc.bmOrder[:bmCount], totalRows, sc)
		}
		return finalizeBSICardEstimate(stats, preds, totalRows, exact), true
	}

	// Fast path 0b: pure live BSI1 conjunction evaluated chunk-by-chunk directly
	// on L1-resident [1024]uint64 words — zero VRP1 encoding, zero CRC32C!
	if allLiveBSIWords(tbl, preds, colCount, sc.colIdx[:colCount]) {
		if cnt, ok := evalLiveBSIWordPopCount(tbl, preds, bmCount, &sc.bmPtrs, colCount, sc.colIdx[:colCount], totalRows, sc); ok {
			return finalizeBSICardEstimate(stats, preds, totalRows, cnt), true
		}
	}

	// Fast path 1: intersect pre-indexed RoaringView bitmaps smallest-first.
	// Fast path 0 already handled bmCount > 0 && colCount == 0, so colCount > 0 here.
	if bmCount > 0 {
		sortBitmapOrder(sc, bmCount)
		first := sc.bmPtrs[sc.bmOrder[0]]
		if first.Count() == 0 {
			exact = 0
			colCount = 0 // short-circuit remaining live BSI predicates
		} else if bmCount == 1 {
			mask = first
		} else {
			cur := first
			for s := 1; s < bmCount; s++ {
				next := sc.bmPtrs[sc.bmOrder[s]]
				if next.Count() == 0 {
					exact = 0
					colCount = 0
					break
				}
				var err error
				if useA {
					sc.vrpBufA, err = storeio.AndInto(sc.vrpBufA[:0], cur, next, &sc.rp)
					if err != nil {
						return est, false
					}
					if err := storeio.OpenVRP1Into(sc.vrpBufA, &sc.vA); err != nil {
						return est, false
					}
					cur = &sc.vA
				} else {
					sc.vrpBufB, err = storeio.AndInto(sc.vrpBufB[:0], cur, next, &sc.rp)
					if err != nil {
						return est, false
					}
					if err := storeio.OpenVRP1Into(sc.vrpBufB, &sc.vB); err != nil {
						return est, false
					}
					cur = &sc.vB
				}
				useA = !useA
				if cur.Count() == 0 {
					exact = 0
					colCount = 0
					break
				}
			}
			if colCount > 0 {
				mask = cur
			}
		}
	}

	// Fast path 2: evaluate remaining live BSI1 / VBD1 / VFD1 predicates with
	// running mask narrowing and instant 0-cardinality short-circuit.
	for idx := range colCount {
		packed := sc.colIdx[idx]
		pi := packed >> 16
		ci := packed & 0xFFFF
		p := preds[pi]
		cb := &tbl.Columns[ci]
		pStr := ""
		if pi < len(predStrings) {
			pStr = predStrings[pi]
		}
		isLast := idx == colCount-1

		if cb.BSI != nil && (p.Op == CBOPredIsNull || p.Op == CBOPredIsNotNull) {
			if isLast {
				nonNull := cb.BSI.Count(mask)
				if p.Op == CBOPredIsNotNull {
					exact = nonNull
				} else if mask != nil {
					exact = mask.Count() - nonNull
				} else {
					exact = totalRows - nonNull
				}
				break
			}
		}

		// Final NEq can compute exact count via active - eq without materializing AndNot.
		if isLast && cb.BSI != nil && p.Op == CBOPredNEq {
			var err error
			target := int64FromOrderKey(p.Key, cb.Kind)
			nonNull := cb.BSI.Count(mask)
			if nonNull == 0 {
				exact = 0
				break
			}
			sc.vrpBufA, err = cb.BSI.EqInto(sc.vrpBufA[:0], target, mask, &sc.bsi)
			if err != nil {
				return est, false
			}
			if err := storeio.OpenVRP1Into(sc.vrpBufA, &sc.vA); err != nil {
				return est, false
			}
			exact = nonNull - sc.vA.Count()
			break
		}

		var outBuf []byte
		var outView *storeio.RoaringView
		if useA {
			outBuf = sc.vrpBufA[:0]
			outView = &sc.vA
		} else {
			outBuf = sc.vrpBufB[:0]
			outView = &sc.vB
		}

		var err error
		switch {
		case cb.VFD != nil && cb.DetDict != nil && p.Op == CBOPredEq && pStr != "":
			outBuf, err = cb.VFD.FilterEqViaDictAInto(outBuf, cb.DetDict, []byte(pStr), mask, &sc.vcc)
		case cb.Dict != nil && p.Op == CBOPredEq && pStr != "":
			outBuf, err = cb.Dict.EqStringInto(outBuf, []byte(pStr), mask, &sc.dict)
		case cb.Dict != nil && p.Op == CBOPredLikePrefix && pStr != "":
			outBuf, err = cb.Dict.PrefixInto(outBuf, []byte(pStr), mask, &sc.dict)
		case cb.BSI != nil:
			outBuf, err = evalBSIPredInto(outBuf, cb.BSI, cb.Kind, p, mask, sc)
		default:
			return est, false
		}
		if err != nil {
			return est, false
		}
		if err := storeio.OpenVRP1Into(outBuf, outView); err != nil {
			return est, false
		}
		if useA {
			sc.vrpBufA = outBuf
		} else {
			sc.vrpBufB = outBuf
		}
		useA = !useA
		mask = outView
		if mask.Count() == 0 {
			exact = 0
			break
		}
		if isLast {
			exact = mask.Count()
		}
	}

	return finalizeBSICardEstimate(stats, preds, totalRows, exact), true
}

func sortBitmapOrder(sc *SOTACBOScratch, bmCount int) {
	for i := range bmCount {
		sc.bmOrder[i] = i
	}
	for i := 1; i < bmCount; i++ {
		key := sc.bmOrder[i]
		kc := sc.bmPtrs[key].Count()
		j := i - 1
		for j >= 0 && sc.bmPtrs[sc.bmOrder[j]].Count() > kc {
			sc.bmOrder[j+1] = sc.bmOrder[j]
			j--
		}
		sc.bmOrder[j+1] = key
	}
}

func finalizeBSICardEstimate(stats *storeio.VCS1StatsView, preds []CBOPredicate, totalRows, exact uint64) BSICardEstimate {
	indep := indepEstimateRows(stats, preds, totalRows)
	exactF := float64(exact)
	denom, num := indep, exactF
	if denom < 1 {
		denom = 1
	}
	if num < 1 {
		num = 1
	}
	skew := num / denom
	if denom > num {
		skew = denom / num
	}
	return BSICardEstimate{
		ExactRows:        exact,
		TotalRows:        totalRows,
		ExactSelectivity: clamp01(exactF / float64(totalRows)),
		IndepRows:        indep,
		SkewFactor:       skew,
		UsedBSI:          true,
		Empty:            exact == 0,
		PredsEvaluated:   len(preds),
	}
}

func evalBSIPredInto(dst []byte, bsi *storeio.BSIView, kind storeio.VCS1Kind, p CBOPredicate, mask *storeio.RoaringView, sc *SOTACBOScratch) ([]byte, error) {
	switch p.Op {
	case CBOPredEq:
		return bsi.EqInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredNEq:
		active := bsi.EBM()
		if mask != nil {
			var err error
			sc.actBuf, err = storeio.AndInto(sc.actBuf[:0], bsi.EBM(), mask, &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := storeio.OpenVRP1Into(sc.actBuf, &sc.vAct); err != nil {
				return dst, err
			}
			active = &sc.vAct
		}
		var err error
		sc.neqBuf, err = bsi.EqInto(sc.neqBuf[:0], int64FromOrderKey(p.Key, kind), active, &sc.bsi)
		if err != nil {
			return dst, err
		}
		if err := storeio.OpenVRP1Into(sc.neqBuf, &sc.vFD); err != nil {
			return dst, err
		}
		return storeio.AndNotInto(dst, active, &sc.vFD, &sc.rp)
	case CBOPredLT:
		return bsi.LTInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredLE:
		return bsi.LEInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredGT:
		return bsi.GTInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredGE:
		return bsi.GEInto(dst, int64FromOrderKey(p.Key, kind), mask, &sc.bsi)
	case CBOPredBetween:
		lo := int64FromOrderKey(p.Key, kind)
		hi := int64FromOrderKey(p.KeyHi, kind)
		return bsi.BetweenInto(dst, lo, hi, true, true, mask, &sc.bsi)
	case CBOPredIn:
		n := int(p.InLen)
		if n > len(p.InKeys) {
			n = len(p.InKeys)
		}
		vals := sc.inSort[:n]
		for i := range n {
			vals[i] = int64FromOrderKey(p.InKeys[i], kind)
		}
		slices.Sort(vals)
		return bsi.InSortedInto(dst, vals, mask, &sc.bsi)
	case CBOPredIsNotNull:
		if mask == nil {
			return append(dst, bsi.EBM().Raw()...), nil
		}
		return storeio.AndInto(dst, bsi.EBM(), mask, &sc.rp)
	case CBOPredIsNull:
		if mask != nil {
			return storeio.AndNotInto(dst, mask, bsi.EBM(), &sc.rp)
		}
		return dst, storeio.ErrBSI1Corrupt
	default:
		return dst, storeio.ErrBSI1Corrupt
	}
}

// buildExactVCS1StatsInto writes a compact, CRC32C-verified VCS1StatsView into
// dst preserving the table's true RowCount and join-column (NDV, NullCount)
// metadata while encoding the exact BSI1-intersected row count as a single MCV
// entry on sotaSyntheticColID. Zero heap allocations.
func buildExactVCS1StatsInto(
	dst []byte,
	view *storeio.VCS1StatsView,
	orig *storeio.VCS1StatsView,
	totalRows uint64,
	exactMatched uint64,
	joinCols []uint32,
	sc *SOTACBOScratch,
) (uint32, bool) {
	if totalRows == 0 {
		return 0, false
	}
	if exactMatched > totalRows {
		exactMatched = totalRows
	}

	// Collect unique join columns present in orig, sorted ascending by colID.
	nCols := 0
	if orig != nil && orig.Verified {
		for _, cid := range joinCols {
			if cid >= sotaSyntheticColID || nCols >= sotaMaxExactCols-1 {
				continue
			}
			dup := false
			for j := range nCols {
				if sc.exactColIDs[j] == cid {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			cv, ok := orig.LookupColumn(cid)
			if !ok {
				continue
			}
			sc.exactColIDs[nCols] = cid
			sc.exactCols[nCols] = cv
			nCols++
		}
		// Insertion sort by ascending ColID (required by OpenVCS1Into).
		for i := 1; i < nCols; i++ {
			id := sc.exactColIDs[i]
			cv := sc.exactCols[i]
			j := i - 1
			for j >= 0 && sc.exactColIDs[j] > id {
				sc.exactColIDs[j+1] = sc.exactColIDs[j]
				sc.exactCols[j+1] = sc.exactCols[j]
				j--
			}
			sc.exactColIDs[j+1] = id
			sc.exactCols[j+1] = cv
		}
	}

	synthColID := sotaSyntheticColID
	totalCols := nCols + 1
	payloadLen := nCols*sotaVCS1ColHdrLen + sotaVCS1ColHdrLen
	if exactMatched > 0 {
		payloadLen += sotaVCS1MCVLen
	}
	totalLen := sotaVCS1HdrLen + totalCols*sotaVCS1DirLen + payloadLen + sotaVCS1CRCLen
	if totalLen > len(dst) {
		return 0, false
	}

	buf := dst[:totalLen]
	clear(buf)
	buf[0], buf[1], buf[2], buf[3] = 'V', 'C', 'S', '1'
	buf[4] = 1
	binary.LittleEndian.PutUint16(buf[6:8], uint16(totalCols))
	binary.LittleEndian.PutUint64(buf[8:16], totalRows)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(payloadLen))

	dirPos := sotaVCS1HdrLen
	payStart := sotaVCS1HdrLen + totalCols*sotaVCS1DirLen
	cursor := uint32(0)

	// Write preserved join columns (fixed 48 B header, exact NDV & null counts).
	for i := range nCols {
		cv := &sc.exactCols[i]
		nonNull := cv.NonNullCount
		nullCnt := cv.NullCount
		if nonNull+nullCnt != totalRows {
			// Rescale defensively to guarantee OpenVCS1Into invariant.
			if orig != nil && orig.RowCount > 0 {
				nullCnt = uint64(math.Round(float64(cv.NullCount) * float64(totalRows) / float64(orig.RowCount)))
				if nullCnt > totalRows {
					nullCnt = totalRows
				}
				nonNull = totalRows - nullCnt
			} else {
				nonNull = totalRows
				nullCnt = 0
			}
		}
		d := buf[dirPos:]
		binary.LittleEndian.PutUint32(d[0:4], cv.ColID)
		binary.LittleEndian.PutUint32(d[4:8], cursor)
		binary.LittleEndian.PutUint32(d[8:12], sotaVCS1ColHdrLen)
		d[12] = byte(cv.Kind)
		d[13] = storeio.VCS1FlagExactNDV
		dirPos += sotaVCS1DirLen

		p := buf[payStart+int(cursor):]
		binary.LittleEndian.PutUint64(p[0:8], nonNull)
		binary.LittleEndian.PutUint64(p[8:16], nullCnt)
		binary.LittleEndian.PutUint64(p[16:24], cv.NDV)
		cursor += sotaVCS1ColHdrLen
	}

	// Write synthetic column encoding exactMatched / totalRows.
	colLen := uint32(sotaVCS1ColHdrLen)
	mcvCnt := uint16(0)
	nonNull := uint64(0)
	nullCnt := totalRows
	if exactMatched > 0 {
		colLen += sotaVCS1MCVLen
		mcvCnt = 1
		nonNull = totalRows
		nullCnt = 0
	}
	d := buf[dirPos:]
	binary.LittleEndian.PutUint32(d[0:4], synthColID)
	binary.LittleEndian.PutUint32(d[4:8], cursor)
	binary.LittleEndian.PutUint32(d[8:12], colLen)
	d[12] = byte(storeio.VCS1KindInt64)
	d[13] = storeio.VCS1FlagExactNDV

	p := buf[payStart+int(cursor):]
	binary.LittleEndian.PutUint64(p[0:8], nonNull)
	binary.LittleEndian.PutUint64(p[8:16], nullCnt)
	binary.LittleEndian.PutUint64(p[16:24], 1)
	binary.LittleEndian.PutUint16(p[44:46], mcvCnt)
	if exactMatched > 0 {
		m := p[sotaVCS1ColHdrLen:]
		binary.LittleEndian.PutUint64(m[0:8], 1)
		binary.LittleEndian.PutUint64(m[8:16], exactMatched)
	}

	crc := storeio.PageChecksum(buf[:totalLen-sotaVCS1CRCLen])
	binary.LittleEndian.PutUint32(buf[totalLen-sotaVCS1CRCLen:], crc)

	if err := storeio.OpenVCS1Into(buf, view); err != nil {
		return 0, false
	}
	return synthColID, true
}

// SOTAPlanResult holds the exact BSI1-estimated, FD-rewritten physical plan and
// diagnostic telemetry comparing exact vs independence-assumption estimates.
type SOTAPlanResult struct {
	Plan              PhysicalPlan
	OK                bool
	ShortCircuitEmpty bool
	JoinElim          JoinEliminationResult
	GroupBy           GroupByRewriteResult
	Estimates         [MaxCBODPRelations]BSICardEstimate
	MaxSkewFactor     float64
}

func findBSITable(tables []BSITableIndex, tableID uint32) *BSITableIndex {
	for i := range tables {
		if tables[i].TableID == tableID {
			return &tables[i]
		}
	}
	return nil
}

// OptimizeJoinOrderSOTA runs the full SOTA planning pipeline with 0 B/op, 0 allocs/op warm:
//  1. VCC1 redundant FK join elimination (when fd != nil)
//  2. VCC1 GROUP BY A, B -> GROUP BY A reduction (when fd != nil && len(groupByKeys) > 0)
//  3. BSI1 / Roaring < 1 us exact multi-predicate cardinality estimation fed directly
//     into CBOJoinOrderInput (preserving true RowCount and join-column NDV/null stats)
//  4. Exact bushy DPsub join ordering via OptimizeJoinOrder
func OptimizeJoinOrderSOTA(
	in CBOJoinOrderInput,
	bsiTables []BSITableIndex,
	predStrings [][]string,
	joinType JoinType,
	projected []FKColumnRef,
	groupByTableID uint32,
	groupByKeys []uint32,
	fd *FDGraph,
	sc *SOTACBOScratch,
) SOTAPlanResult {
	var out SOTAPlanResult
	if sc == nil {
		sc = NewSOTACBOScratch()
	}

	// Step 1: Redundant FK join elimination.
	workIn := in
	if fd != nil && len(fd.FKs) > 0 && len(in.Relations) > 1 {
		out.JoinElim = EliminateRedundantFKJoins(in, joinType, projected, fd, sc)
		workIn = out.JoinElim.PlanInput
	}

	// Step 2: GROUP BY A, B -> GROUP BY A algebraic reduction.
	if fd != nil && len(groupByKeys) > 0 {
		out.GroupBy = RewriteGroupBy(fd, groupByTableID, groupByKeys, sc)
	}

	n := len(workIn.Relations)
	if n == 0 {
		return out
	}
	if n > MaxCBODPRelations {
		out.Plan, out.OK = OptimizeJoinOrder(workIn, &sc.dp)
		return out
	}

	// Step 3: Inject exact BSI1/Roaring correlated cardinalities into CBOJoinOrderInput.
	var joinCols [sotaMaxExactCols]uint32
	exactRels := sc.exactRels[:n]
	for i := range n {
		r := workIn.Relations[i]
		exactRels[i] = r

		tbl := findBSITable(bsiTables, r.TableID)
		if tbl == nil || len(r.Preds) == 0 {
			continue
		}
		var pStrs []string
		origI := i
		if out.JoinElim.EliminatedCount > 0 {
			origI = sc.elimOrigIdx[i]
		}
		if origI < len(predStrings) {
			pStrs = predStrings[origI]
		}
		est, ok := EstimateExactCardinality(tbl, r.Stats, r.Preds, pStrs, sc)
		if !ok {
			continue
		}
		out.Estimates[i] = est
		if est.SkewFactor > out.MaxSkewFactor {
			out.MaxSkewFactor = est.SkewFactor
		}
		if est.Empty {
			out.ShortCircuitEmpty = true
		}

		jcLen := 0
		for ei := range workIn.Edges {
			e := workIn.Edges[ei]
			if int(e.Left) == i && jcLen < len(joinCols) {
				joinCols[jcLen] = e.LeftColID
				jcLen++
			}
			if int(e.Right) == i && jcLen < len(joinCols) {
				joinCols[jcLen] = e.RightColID
				jcLen++
			}
		}

		synthColID, synthOK := buildExactVCS1StatsInto(
			sc.exactStatsBuf[i][:],
			&sc.exactStatsViews[i],
			r.Stats,
			est.TotalRows,
			est.ExactRows,
			joinCols[:jcLen],
			sc,
		)
		if !synthOK {
			continue
		}
		sc.exactPreds[i] = CBOPredicate{
			ColID: synthColID,
			Op:    CBOPredEq,
			Kind:  storeio.VCS1KindInt64,
			Key:   1,
			Hash:  1,
		}
		exactRels[i].Stats = &sc.exactStatsViews[i]
		exactRels[i].Preds = sc.exactPreds[i : i+1]
	}

	eCount := len(workIn.Edges)
	if eCount > len(sc.exactEdges) {
		eCount = len(sc.exactEdges)
	}
	copy(sc.exactEdges[:eCount], workIn.Edges[:eCount])

	exactIn := CBOJoinOrderInput{
		Relations:         exactRels,
		Edges:             sc.exactEdges[:eCount],
		NodeCount:         workIn.NodeCount,
		Params:            workIn.Params,
		AllowCrossProduct: workIn.AllowCrossProduct,
	}

	// Step 4: Run exact bushy DPsub join ordering.
	out.Plan, out.OK = OptimizeJoinOrder(exactIn, &sc.dp)
	return out
}
