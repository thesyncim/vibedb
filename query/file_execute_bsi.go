package query

import (
	"bytes"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// FileBSIBundle pairs optional snapshot-pinned numeric (BSI1),
// order-preserving string dictionary (VBD1), and cross-column correlation
// (VCC1) indexes built from a durable Snapshot. Lookups strictly verify
// MatchesSnapshot so any write, compaction, or generation change fails closed
// to standard query execution.
type FileBSIBundle struct {
	Int  *durable.TableBSIIndex
	Dict *durable.TableDictBSIIndex
	VCC  *durable.TableVCC1Index
}

// FileBSIBundleFromSidecar returns a zero-copy live FileBSIBundle backed by sb.
func FileBSIBundleFromSidecar(sb *durable.SidecarBundle) *FileBSIBundle {
	if sb == nil || (sb.Int == nil && sb.Dict == nil && sb.VCC == nil) {
		return nil
	}
	return &FileBSIBundle{
		Int:  sb.Int,
		Dict: sb.Dict,
		VCC:  sb.VCC,
	}
}

// Identity returns the snapshot identity pinned to this bundle.
func (b *FileBSIBundle) Identity() durable.SnapshotIdentity {
	if b.Int != nil {
		return b.Int.Identity
	}
	if b.Dict != nil {
		return b.Dict.Identity
	}
	if b.VCC != nil {
		return b.VCC.Identity
	}
	return durable.SnapshotIdentity{}
}

// MatchesSnapshot reports whether every attached index in b matches s exactly.
func (b *FileBSIBundle) MatchesSnapshot(s *durable.Snapshot) bool {
	if b == nil || s == nil {
		return false
	}
	if b.Int == nil && b.Dict == nil && b.VCC == nil {
		return false
	}
	if b.Int != nil && !b.Int.MatchesSnapshot(s) {
		return false
	}
	if b.Dict != nil && !b.Dict.MatchesSnapshot(s) {
		return false
	}
	if b.VCC != nil && !b.VCC.MatchesSnapshot(s) {
		return false
	}
	return true
}

// BuildFileBSIBundle builds numeric BSI1 and string-dict VBD1 indexes for s.
// Columns that are unsupported (wrong type, mixed, or > maxCard) are cleanly
// declined inside the returned indexes.
func BuildFileBSIBundle(s *durable.Snapshot, intCols, dictCols []string, maxCard int) (*FileBSIBundle, error) {
	var cbScratch durable.ColumnBlockScratch
	bundle := &FileBSIBundle{}
	if len(intCols) > 0 {
		idx, err := durable.BuildTableBSIIndex(s, intCols, &cbScratch)
		if err != nil {
			return nil, err
		}
		bundle.Int = idx
	}
	if len(dictCols) > 0 {
		didx, err := durable.BuildTableDictBSI(s, dictCols, maxCard, &cbScratch)
		if err != nil {
			return nil, err
		}
		bundle.Dict = didx
	}
	return bundle, nil
}

// Wait-free snapshot-pinned BSI registry (zero mutex on hot read path).
var (
	fileBSIRegistryMu sync.Mutex
	fileBSIRegistry   atomic.Pointer[[]*FileBSIBundle]
)

// AttachFileBSI registers (or replaces) a snapshot-pinned FileBSIBundle for
// live zero-decode SQL dispatch in query.RunInto.
func AttachFileBSI(b *FileBSIBundle) {
	if b == nil || (b.Int == nil && b.Dict == nil && b.VCC == nil) {
		return
	}
	id := b.Identity()
	fileBSIRegistryMu.Lock()
	defer fileBSIRegistryMu.Unlock()
	var old []*FileBSIBundle
	if p := fileBSIRegistry.Load(); p != nil {
		old = *p
	}
	next := make([]*FileBSIBundle, 0, len(old)+1)
	for _, cur := range old {
		if cur.Identity().StoreID == id.StoreID {
			continue
		}
		next = append(next, cur)
	}
	next = append(next, b)
	fileBSIRegistry.Store(&next)
}

// DetachFileBSI removes any registered FileBSIBundle belonging to storeID.
func DetachFileBSI(storeID [16]byte) {
	fileBSIRegistryMu.Lock()
	defer fileBSIRegistryMu.Unlock()
	p := fileBSIRegistry.Load()
	if p == nil {
		return
	}
	old := *p
	next := make([]*FileBSIBundle, 0, len(old))
	for _, cur := range old {
		if cur.Identity().StoreID == storeID {
			continue
		}
		next = append(next, cur)
	}
	if len(next) == 0 {
		fileBSIRegistry.Store(nil)
		return
	}
	fileBSIRegistry.Store(&next)
}

func lookupFileBSI(s *durable.Snapshot) *FileBSIBundle {
	p := fileBSIRegistry.Load()
	if p == nil {
		return nil
	}
	for _, b := range *p {
		if b.MatchesSnapshot(s) {
			return b
		}
	}
	return nil
}

// fileBSIGroupRow holds one emitted GROUP BY result row in caller-owned scratch
// so sorting/DESC/LIMIT and writing into Result allocate 0 B warm.
type fileBSIGroupRow struct {
	key        []byte
	isNull     bool
	count      uint64
	sum        int64
	sumNonNull bool
}

type fileBSIFDPred struct {
	colA string
	colB string
	val  []byte
}

type fileBSIScratch struct {
	topk      storeio.BSITopKScratch
	dict      storeio.DictBSIScratch
	vcc       storeio.VCC1Scratch
	rp        storeio.RoaringScratch
	dictPreds []storeio.CompoundDictPred
	intPreds  []storeio.CompoundIntPred
	fdPreds   []fileBSIFDPred
	usedVCCFD bool
	inBuf     [][]byte
	maskBuf   []byte
	maskBuf2  []byte
	nullBuf   []byte
	maskView  storeio.RoaringView
	maskView2 storeio.RoaringView
	nullView  storeio.RoaringView
	topKOut   []storeio.BSITopKEntry
	grpRows   []fileBSIGroupRow
	keySlab   []byte
}

var fileBSIScratchPool = sync.Pool{
	New: func() any { return &fileBSIScratch{} },
}

func (s *fileBSIScratch) resetPreds() {
	s.dictPreds = s.dictPreds[:0]
	s.intPreds = s.intPreds[:0]
	s.fdPreds = s.fdPreds[:0]
	s.usedVCCFD = false
	s.inBuf = s.inBuf[:0]
	s.grpRows = s.grpRows[:0]
	s.keySlab = s.keySlab[:0]
}

// compileBSIWhere extracts an exact AND-conjunction of VBD1 string predicates
// (Eq, prefix LIKE 'foo%', In of strings) and BSI1 int64 range/Eq predicates.
// Fails closed (ok=false) on any unsupported operator, OR, NOT, non-literal,
// missing column index, or pattern with internal wildcards.
func (p *plan) compileBSIWhere(b *FileBSIBundle, sc *fileBSIScratch) (ok bool) {
	sc.resetPreds()
	if p.where == nil {
		return true
	}
	if !collectBSIPreds(p, p.where, b, sc) {
		return false
	}
	// Verify every intPred has Lo <= Hi? Empty range (Lo > Hi) is valid (matches 0 rows).
	return true
}

func collectBSIPreds(p *plan, node *compiledPredicate, b *FileBSIBundle, sc *fileBSIScratch) bool {
	if node == nil {
		return true
	}
	switch node.kind {
	case predAnd:
		for _, k := range node.kids {
			if !collectBSIPreds(p, k, b, sc) {
				return false
			}
		}
		return true

	case predCmp:
		if node.col < 0 || node.col >= len(p.valuePaths) {
			return false
		}
		colPath := p.valuePaths[node.col].indexPath()
		// String equality on VBD1 dictionary column (or VFD1 dependent column via VCC1).
		if node.lit.kind == kindString && node.op == Eq {
			if b.Dict != nil {
				if dv, ok := b.Dict.Column(colPath); ok {
					sc.dictPreds = append(sc.dictPreds, storeio.CompoundDictPred{
						View: dv,
						Op:   storeio.DictOpEq,
						Val:  byteview.Bytes(node.lit.sval),
					})
					return true
				}
			}
			if b.VCC != nil {
				for i := range b.VCC.FDs {
					f := &b.VCC.FDs[i]
					if f.Supported && f.ColB == colPath {
						// Zero-exception pure FD: rewrite directly into DictOpInSorted on
						// determinant colA so CompoundCountSum runs zero-CRC32C NEON 8 KiB bitmaps!
						if dictA, fd, ok := b.VCC.FDEntry(f.ColA, f.ColB); ok && fd.ExceptionCount() == 0 {
							if targetCode, found := fd.LookupB(byteview.Bytes(node.lit.sval)); found {
								tCode := uint32(targetCode)
								start := len(sc.inBuf)
								for ca := 0; ca < fd.CardA(); ca++ {
									if fd.MappedCode(ca) == tCode {
										sc.inBuf = append(sc.inBuf, dictA.EntryAt(ca))
									}
								}
								sub := sc.inBuf[start:]
								if len(sub) > 0 {
									sc.dictPreds = append(sc.dictPreds, storeio.CompoundDictPred{
										View:   dictA,
										Op:     storeio.DictOpInSorted,
										InVals: sub,
									})
									sc.usedVCCFD = true
									return true
								}
							}
						}
						sc.fdPreds = append(sc.fdPreds, fileBSIFDPred{
							colA: f.ColA,
							colB: f.ColB,
							val:  byteview.Bytes(node.lit.sval),
						})
						sc.usedVCCFD = true
						return true
					}
				}
			}
			return false
		}
		// Exact int64 comparison on BSI1 integer column (merge bounds per column).
		if node.lit.kind == kindNumber && node.lit.isInt && b.Int != nil {
			iv, ok := b.Int.Column(colPath)
			if !ok {
				return false
			}
			lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
			v := node.lit.ival
			switch node.op {
			case Eq:
				lo, hi = v, v
			case Ge:
				lo = v
			case Gt:
				if v == math.MaxInt64 {
					lo, hi = 1, 0 // empty
				} else {
					lo = v + 1
				}
			case Le:
				hi = v
			case Lt:
				if v == math.MinInt64 {
					lo, hi = 1, 0 // empty
				} else {
					hi = v - 1
				}
			default:
				return false
			}
			mergeBSIIntPred(sc, iv, lo, hi)
			return true
		}
		return false

	case predLike:
		if node.insensitive || node.col < 0 || node.col >= len(p.valuePaths) || b.Dict == nil {
			return false
		}
		pfx, ok := strictSimpleLikePrefix(node.pattern)
		if !ok {
			return false
		}
		dv, ok := b.Dict.Column(p.valuePaths[node.col].indexPath())
		if !ok {
			return false
		}
		sc.dictPreds = append(sc.dictPreds, storeio.CompoundDictPred{
			View: dv,
			Op:   storeio.DictOpPrefix,
			Val:  byteview.Bytes(pfx),
		})
		return true

	case predIn:
		if node.col < 0 || node.col >= len(p.valuePaths) || len(node.lits) == 0 || b.Dict == nil {
			return false
		}
		dv, ok := b.Dict.Column(p.valuePaths[node.col].indexPath())
		if !ok {
			return false
		}
		start := len(sc.inBuf)
		for i := range node.lits {
			if node.lits[i].kind != kindString {
				return false
			}
			sc.inBuf = append(sc.inBuf, byteview.Bytes(node.lits[i].sval))
		}
		sub := sc.inBuf[start:]
		// Ensure non-decreasing lexicographical byte order (0 allocs).
		sorted := true
		for i := 1; i < len(sub); i++ {
			if bytes.Compare(sub[i], sub[i-1]) < 0 {
				sorted = false
				break
			}
		}
		if !sorted {
			slices.SortFunc(sub, bytes.Compare)
		}
		sc.dictPreds = append(sc.dictPreds, storeio.CompoundDictPred{
			View:   dv,
			Op:     storeio.DictOpInSorted,
			InVals: sub,
		})
		return true

	default:
		return false
	}
}

func mergeBSIIntPred(sc *fileBSIScratch, v *storeio.BSIView, lo, hi int64) {
	for i := range sc.intPreds {
		if sc.intPreds[i].View == v {
			if lo > sc.intPreds[i].Lo {
				sc.intPreds[i].Lo = lo
			}
			if hi < sc.intPreds[i].Hi {
				sc.intPreds[i].Hi = hi
			}
			return
		}
	}
	sc.intPreds = append(sc.intPreds, storeio.CompoundIntPred{View: v, Lo: lo, Hi: hi})
}

// strictSimpleLikePrefix returns (prefix, true) iff pat is "<literal>%" with
// no unescaped '%', '_', or '\' inside <literal>.
func strictSimpleLikePrefix(pat string) (string, bool) {
	if len(pat) == 0 || pat[len(pat)-1] != '%' {
		return "", false
	}
	pfx := pat[:len(pat)-1]
	if strings.ContainsAny(pfx, "%_\\") {
		return "", false
	}
	return pfx, true
}

func (sc *fileBSIScratch) buildMaskView(b *FileBSIBundle) (*storeio.RoaringView, bool, error) {
	if len(sc.dictPreds) == 0 && len(sc.intPreds) == 0 && len(sc.fdPreds) == 0 {
		return nil, false, nil
	}
	var cur *storeio.RoaringView
	var err error
	useA := true
	step := func(fn func(dst []byte) ([]byte, error)) (*storeio.RoaringView, error) {
		if useA {
			sc.maskBuf, err = fn(sc.maskBuf[:0])
			if err != nil {
				return nil, err
			}
			if err := storeio.OpenVRP1Into(sc.maskBuf, &sc.maskView); err != nil {
				return nil, err
			}
			useA = false
			return &sc.maskView, nil
		}
		sc.maskBuf2, err = fn(sc.maskBuf2[:0])
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenVRP1Into(sc.maskBuf2, &sc.maskView2); err != nil {
			return nil, err
		}
		useA = true
		return &sc.maskView2, nil
	}
	for i := range sc.fdPreds {
		fp := &sc.fdPreds[i]
		cur, err = step(func(dst []byte) ([]byte, error) {
			return b.VCC.FilterFDEqInto(dst, fp.colA, fp.colB, fp.val, cur, &sc.vcc)
		})
		if err != nil {
			return nil, false, err
		}
		if cur.Count() == 0 {
			return cur, true, nil
		}
	}
	for i := range sc.dictPreds {
		dp := &sc.dictPreds[i]
		cur, err = step(func(dst []byte) ([]byte, error) {
			switch dp.Op {
			case storeio.DictOpEq:
				return dp.View.EqStringInto(dst, dp.Val, cur, &sc.dict)
			case storeio.DictOpPrefix:
				return dp.View.PrefixInto(dst, dp.Val, cur, &sc.dict)
			case storeio.DictOpInSorted:
				return dp.View.InStringsInto(dst, dp.InVals, cur, &sc.dict)
			default:
				return dst, nil
			}
		})
		if err != nil {
			return nil, false, err
		}
		if cur.Count() == 0 {
			return cur, true, nil
		}
	}
	for i := range sc.intPreds {
		ip := &sc.intPreds[i]
		if ip.Lo > ip.Hi {
			return nil, true, nil // empty result
		}
		cur, err = step(func(dst []byte) ([]byte, error) {
			if ip.Lo == ip.Hi {
				return ip.View.EqInto(dst, ip.Lo, cur, &sc.dict.BSI)
			}
			return ip.View.BetweenInto(dst, ip.Lo, ip.Hi, true, true, cur, &sc.dict.BSI)
		})
		if err != nil {
			return nil, false, err
		}
		if cur.Count() == 0 {
			return cur, true, nil
		}
	}
	return cur, true, nil
}

type bsiQueryShape uint8

const (
	bsiShapeScalarAgg bsiQueryShape = iota
	bsiShapeGroupBy
	bsiShapeTopK
)

type bsiCostReason uint8

const (
	bsiCostAllowBitmap bsiCostReason = iota
	bsiCostAllowVCCFD
	bsiCostAllowNullableScalarAgg
	bsiCostAllowLarge
	bsiCostDeclineSmallEliasFano
)

// bsiLargeTableRows is the chunk boundary (65,536 rows per VRP1 Roaring chunk).
// Above one chunk, BSI1/VBD1 skips dead chunks and beats LateMat across shapes.
const bsiLargeTableRows = 65536

func accumulateBSICostStats(v *storeio.BSIView, efSlices, totalSlices *int, anyNulls *bool) {
	if v == nil {
		return
	}
	rows := v.Rows()
	if rows <= 0 {
		return
	}
	if v.NonNullCount() < uint64(rows) {
		*anyNulls = true
	}
	bw := v.BitWidth()
	for b := range bw {
		sv := v.Slice(b)
		if sv == nil || sv.Chunks() == 0 {
			continue
		}
		*totalSlices++
		// Inspect container 0: tables <= 65,536 rows occupy a single chunk.
		// When card <= vrpMaxArr (4,096), VRP1 chooses RoaringEliasFano, forcing
		// fillChunkBM to clear 8 KiB and run efDecodeInto + bit scatter on every
		// slice probe instead of returning a zero-copy RoaringBitmap slice.
		if sv.ContainerKind(0) == storeio.RoaringEliasFano {
			*efSlices++
		}
	}
}

// shouldUseFileBSI is a zero-alloc O(1) cost gate deciding whether BSI1/VBD1
// beats the standard LateMat / columnar scan path for the compiled query.
func shouldUseFileBSI(sc *fileBSIScratch, stats ExecStats, shape bsiQueryShape, targetInt *storeio.BSIView, groupDict *storeio.DictBSIView) (bool, bsiCostReason) {
	if stats.RowsTotal >= bsiLargeTableRows {
		return true, bsiCostAllowLarge
	}
	if sc.usedVCCFD {
		return true, bsiCostAllowVCCFD
	}
	var efSlices, totalSlices int
	var anyNulls bool
	accumulateBSICostStats(targetInt, &efSlices, &totalSlices, &anyNulls)
	if groupDict != nil {
		accumulateBSICostStats(groupDict.BSI(), &efSlices, &totalSlices, &anyNulls)
	}
	for i := range sc.dictPreds {
		if sc.dictPreds[i].View != nil {
			accumulateBSICostStats(sc.dictPreds[i].View.BSI(), &efSlices, &totalSlices, &anyNulls)
		}
	}
	for i := range sc.intPreds {
		accumulateBSICostStats(sc.intPreds[i].View, &efSlices, &totalSlices, &anyNulls)
	}
	// On nullable/heterogeneous schemas, LateMat declines compound scalar aggs
	// and falls back to full row decoding (BSI1 wins ~24x even at 8,192 rows).
	if shape == bsiShapeScalarAgg && anyNulls {
		return true, bsiCostAllowNullableScalarAgg
	}
	// When >= 25% of single-chunk bit-slices are Elias-Fano encoded, LateMat
	// avoids the per-probe fillChunkBM/efDecodeInto tax and runs 1.3x-6x faster.
	if totalSlices > 0 && efSlices*4 >= totalSlices {
		return false, bsiCostDeclineSmallEliasFano
	}
	return true, bsiCostAllowBitmap
}

// tryRunFileBSI dispatches supported single-table queries directly onto an
// attached snapshot-pinned FileBSIBundle. Returns (false, nil) on any
// unsupported query shape or stale/missing bundle so execution fails closed
// to the standard query engine.
func (p *plan) tryRunFileBSI(e *Exec, snapshot *durable.Snapshot, stats ExecStats) (bool, error) {
	b := lookupFileBSI(snapshot)
	if b == nil {
		return false, nil
	}
	// Quick shape filter before acquiring scratch.
	if p.runtimeSQLPaths || len(p.groupPostOrder) > 0 {
		return false, nil
	}
	sc := fileBSIScratchPool.Get().(*fileBSIScratch)
	defer fileBSIScratchPool.Put(sc)

	if !p.compileBSIWhere(b, sc) {
		return false, nil
	}

	// Shape 1: single-row aggregates (COUNT(*), SUM/MIN/MAX/AVG of BSI1 int col).
	if p.singleRow && !p.grouped {
		return p.runFileBSIScalarAgg(e, b, sc, stats)
	}
	// Shape 2: GROUP BY single VBD1 dict col with COUNT(*) and/or SUM(int col).
	if p.grouped && len(p.groupCols) == 1 {
		return p.runFileBSIGroupBy(e, b, sc, stats)
	}
	// Shape 3: SELECT int_col ORDER BY int_col ASC|DESC [NULLS FIRST|LAST] LIMIT K.
	if !p.grouped && !p.hasAggregate && p.hasLimit && len(p.order) == 1 && len(p.columns) == 1 {
		return p.runFileBSITopK(e, b, sc, stats)
	}
	return false, nil
}

func (p *plan) runFileBSIScalarAgg(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		e.Stats = stats
		return true, prepareResult(&e.Result, p, 0)
	}
	var sumView *storeio.BSIView
	var costTarget *storeio.BSIView
	needCount := false
	needMinMax := false
	for _, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value >= 0 {
				return false, nil // COUNT(col) needs non-null mask; decline cleanly
			}
			needCount = true
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if sumView != nil && sumView != iv {
				return false, nil
			}
			sumView = iv
			costTarget = iv
		case aggMin, aggMax:
			if col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if costTarget == nil {
				costTarget = iv
			}
			needMinMax = true
		default:
			return false, nil
		}
	}
	if ok, _ := shouldUseFileBSI(sc, stats, bsiShapeScalarAgg, costTarget, nil); !ok {
		return false, nil
	}

	var matchCnt uint64
	var sumVal int64
	var sumNN, sumOK bool = false, true
	var maskV *storeio.RoaringView
	if needMinMax || len(sc.fdPreds) > 0 {
		var hasMask bool
		var err error
		maskV, hasMask, err = sc.buildMaskView(b)
		if err != nil {
			return true, err
		}
		if hasMask && maskV == nil {
			matchCnt = 0
		} else if sumView != nil {
			sumVal, sumNN, sumOK, err = sumView.Sum(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !sumOK {
				return false, nil // overflow -> exact decimal fallback
			}
			if maskV != nil {
				matchCnt = maskV.Count()
			} else {
				matchCnt = uint64(sumView.Rows())
			}
		} else if maskV != nil {
			matchCnt = maskV.Count()
		} else if needCount {
			matchCnt = stats.RowsTotal
		}
	} else {
		// Ultra-fast chunk-fused path (zero VRP1 framing, zero CRC32C, dead-chunk skip)!
		if len(sc.dictPreds) == 0 && len(sc.intPreds) == 0 {
			matchCnt = stats.RowsTotal
			if sumView != nil {
				var err error
				sumVal, sumNN, sumOK, err = sumView.Sum(nil, &sc.dict.BSI)
				if err != nil {
					return true, err
				}
				if !sumOK {
					return false, nil
				}
			}
		} else {
			matchCnt, sumVal, sumNN, sumOK = storeio.CompoundCountSum(sc.dictPreds, sc.intPreds, sumView, &sc.topk)
			if !sumOK {
				return false, nil // overflow -> exact decimal fallback
			}
		}
	}

	if err := prepareResult(&e.Result, p, 1); err != nil {
		return true, err
	}
	for c, col := range p.columns {
		var cell Cell
		switch col.agg {
		case aggCount:
			cell = Cell{kind: TypeNumber, flag: cellInteger, word: matchCnt}
		case aggSum:
			if !sumNN {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(sumVal)}
			}
		case aggMin:
			iv, _ := b.Int.Column(p.numPaths[col.num].indexPath())
			mv, ok, err := iv.Min(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !ok {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mv)}
			}
		case aggMax:
			iv, _ := b.Int.Column(p.numPaths[col.num].indexPath())
			mv, ok, err := iv.Max(maskV, &sc.dict.BSI)
			if err != nil {
				return true, err
			}
			if !ok {
				cell = Cell{kind: TypeNull, raw: nullBytes}
			} else {
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mv)}
			}
		}
		if err := e.Result.admitResultCell(cell); err != nil {
			return true, err
		}
		e.Result.Columns[c].Cells[0] = cell
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}

func (p *plan) runFileBSIGroupBy(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if b.Dict == nil {
		return false, nil
	}
	gc := p.groupCols[0]
	if gc < 0 || gc >= len(p.valuePaths) {
		return false, nil
	}
	dv, ok := b.Dict.Column(p.valuePaths[gc].indexPath())
	if !ok {
		return false, nil
	}
	// Check ORDER BY: only empty or single ORDER BY groupCol ASC/DESC supported here.
	descOrder := false
	nullsFirst := false
	if len(p.order) > 1 {
		return false, nil
	}
	if len(p.order) == 1 {
		if p.order[0].slot != 0 {
			return false, nil
		}
		switch p.order[0].dir {
		case Asc:
			descOrder, nullsFirst = false, false
		case AscNullsFirst:
			descOrder, nullsFirst = false, true
		case Desc:
			descOrder, nullsFirst = true, true
		case DescNullsLast:
			descOrder, nullsFirst = true, false
		default:
			return false, nil
		}
	}

	var aggView *storeio.BSIView
	for _, col := range p.columns {
		switch col.agg {
		case aggNone:
			if col.slot != 0 {
				return false, nil
			}
		case aggCount:
			if col.value >= 0 {
				return false, nil
			}
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(p.numPaths) || b.Int == nil {
				return false, nil
			}
			iv, ok := b.Int.Column(p.numPaths[col.num].indexPath())
			if !ok {
				return false, nil
			}
			if aggView != nil && aggView != iv {
				return false, nil
			}
			aggView = iv
		default:
			return false, nil
		}
	}
	if ok, _ := shouldUseFileBSI(sc, stats, bsiShapeGroupBy, aggView, dv); !ok {
		return false, nil
	}

	maskV, hasMask, err := sc.buildMaskView(b)
	if err != nil {
		return true, err
	}
	if hasMask && maskV == nil {
		e.Stats = stats
		return true, prepareResult(&e.Result, p, 0)
	}

	overflow := false
	nonNullRows := uint64(0)
	err = dv.GroupByStringCountSum(maskV, aggView, &sc.dict, func(val []byte, count uint64, sum int64, sumNN, sumOK bool) bool {
		if !sumOK {
			overflow = true
			return false
		}
		nonNullRows += count
		// Copy key bytes into sc.keySlab (0 allocs warm) so Result writes safely.
		off := len(sc.keySlab)
		sc.keySlab = append(sc.keySlab, val...)
		sc.grpRows = append(sc.grpRows, fileBSIGroupRow{
			key:        sc.keySlab[off:],
			count:      count,
			sum:        sum,
			sumNonNull: sumNN,
		})
		return true
	})
	if err != nil {
		return true, err
	}
	if overflow {
		return false, nil // exact decimal fallback
	}

	// Check NULL group if dv has any NULL rows matching maskV.
	var totalMatched uint64
	if maskV != nil {
		totalMatched = maskV.Count()
	} else {
		totalMatched = uint64(dv.Rows())
	}
	if totalMatched > nonNullRows {
		nullCnt := totalMatched - nonNullRows
		var nSum int64
		var nNN, nOK bool = false, true
		if aggView != nil {
			if maskV != nil {
				sc.nullBuf, err = storeio.AndNotInto(sc.nullBuf[:0], maskV, dv.BSI().EBM(), &sc.rp)
				if err != nil {
					return true, err
				}
				if err := storeio.OpenVRP1Into(sc.nullBuf, &sc.nullView); err != nil {
					return true, err
				}
				nSum, nNN, nOK, err = aggView.Sum(&sc.nullView, &sc.dict.BSI)
			} else {
				// Build complement of dv.BSI().EBM() via full-range minus EBM?
				// Simpler: total sum minus non-null group sum (exact when no overflow!).
				var tSum int64
				var tNN, tOK bool
				tSum, tNN, tOK, err = aggView.Sum(nil, &sc.dict.BSI)
				if err == nil && tOK {
					var nnSum int64
					var nnNN, nnOK bool
					nnSum, nnNN, nnOK, err = aggView.Sum(dv.BSI().EBM(), &sc.dict.BSI)
					if err == nil && nnOK {
						nOK = true
						nNN = tNN && (!nnNN || aggView.NonNullCount() > 0)
						nSum = tSum - nnSum
						// Check if any NULL group row actually has a non-null agg value.
						if aggView.NonNullCount() == storeio.CountAnd(aggView.EBM(), dv.BSI().EBM()) {
							nNN, nSum = false, 0
						}
					} else {
						nOK = nnOK
					}
				} else {
					nOK = tOK
				}
			}
			if err != nil {
				return true, err
			}
			if !nOK {
				return false, nil
			}
		}
		sc.grpRows = append(sc.grpRows, fileBSIGroupRow{
			isNull:     true,
			count:      nullCnt,
			sum:        nSum,
			sumNonNull: nNN,
		})
	}

	// Groups are ALREADY strictly sorted ascending by key; only reverse/place NULL if requested!
	rows := sc.grpRows
	hasNull := len(rows) > 0 && rows[len(rows)-1].isNull
	if descOrder {
		nonNull := rows
		if hasNull {
			nonNull = rows[:len(rows)-1]
		}
		slices.Reverse(nonNull)
	}
	if hasNull && nullsFirst {
		nullRow := rows[len(rows)-1]
		copy(rows[1:], rows[:len(rows)-1])
		rows[0] = nullRow
	}
	if p.hasLimit && p.limit < len(rows) {
		rows = rows[:p.limit]
	}

	if err := prepareResult(&e.Result, p, len(rows)); err != nil {
		return true, err
	}
	for r, gr := range rows {
		for c, col := range p.columns {
			var cell Cell
			switch col.agg {
			case aggNone:
				if gr.isNull {
					cell = Cell{kind: TypeNull, raw: nullBytes}
				} else {
					copied := e.Result.fileData.appendBytes(gr.key)
					txt := byteview.String(copied)
					rawJSON := e.Result.fileData.appendJSONString(txt)
					cell = Cell{kind: TypeString, text: txt, raw: rawJSON}
				}
			case aggCount:
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: gr.count}
			case aggSum:
				if !gr.sumNonNull {
					cell = Cell{kind: TypeNull, raw: nullBytes}
				} else {
					cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(gr.sum)}
				}
			}
			if err := e.Result.admitResultCell(cell); err != nil {
				return true, err
			}
			e.Result.Columns[c].Cells[r] = cell
		}
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}

func (p *plan) runFileBSITopK(e *Exec, b *FileBSIBundle, sc *fileBSIScratch, stats ExecStats) (bool, error) {
	if b.Int == nil || p.limit < 0 {
		return false, nil
	}
	ord := p.order[0]
	if ord.value < 0 || ord.value >= len(p.valuePaths) {
		return false, nil
	}
	col := p.columns[0]
	if col.agg != aggNone || col.value != ord.value {
		return false, nil
	}
	iv, ok := b.Int.Column(p.valuePaths[ord.value].indexPath())
	if !ok {
		return false, nil
	}
	var desc, nullsFirst bool
	switch ord.dir {
	case Asc:
		desc, nullsFirst = false, false
	case AscNullsFirst:
		desc, nullsFirst = false, true
	case Desc:
		desc, nullsFirst = true, true
	case DescNullsLast:
		desc, nullsFirst = true, false
	default:
		return false, nil
	}
	if p.limit == 0 {
		e.Stats = stats
		return true, prepareResult(&e.Result, p, 0)
	}
	if ok, _ := shouldUseFileBSI(sc, stats, bsiShapeTopK, iv, nil); !ok {
		return false, nil
	}
	maskV, hasMask, err := sc.buildMaskView(b)
	if err != nil {
		return true, err
	}
	if hasMask && maskV == nil {
		e.Stats = stats
		return true, prepareResult(&e.Result, p, 0)
	}
	sc.topKOut = iv.TopKInto(sc.topKOut[:0], maskV, p.limit, desc, nullsFirst, &sc.topk)
	if err := prepareResult(&e.Result, p, len(sc.topKOut)); err != nil {
		return true, err
	}
	for r, ent := range sc.topKOut {
		var cell Cell
		if ent.IsNull {
			cell = Cell{kind: TypeNull, raw: nullBytes}
		} else {
			cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(ent.Value)}
		}
		if err := e.Result.admitResultCell(cell); err != nil {
			return true, err
		}
		e.Result.Columns[0].Cells[r] = cell
	}
	stats.Workers = 1
	e.Stats = stats
	return true, nil
}
