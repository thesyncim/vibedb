package query

import (
	"bytes"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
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

	// Bitmap scratch can cache zero-copy views of this index. Keep it with
	// the bundle so a different table or generation can never borrow it.
	scratch memlife.Pool[fileBSIScratch]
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

// AttachFileBSI registers (or replaces) a snapshot-pinned FileBSIBundle on s's
// Table instance (wait-free RCU publish, zero global registry or cross-DB
// leakage). Automatically cleared on Table.Close.
func AttachFileBSI(s *durable.Snapshot, b *FileBSIBundle) {
	if s == nil || b == nil || (b.Int == nil && b.Dict == nil && b.VCC == nil) {
		return
	}
	s.SetAttachedBSI(b)
}

// DetachFileBSI removes any registered FileBSIBundle on s's Table instance.
func DetachFileBSI(s *durable.Snapshot) {
	if s == nil {
		return
	}
	s.SetAttachedBSI(nil)
}

func lookupFileBSI(s *durable.Snapshot) *FileBSIBundle {
	if s == nil {
		return nil
	}
	v := s.AttachedBSI()
	if v == nil {
		return nil
	}
	b, ok := v.(*FileBSIBundle)
	if !ok || !b.MatchesSnapshot(s) {
		return nil
	}
	return b
}

// fileBSIGroupRow holds one emitted GROUP BY result row in caller-owned scratch
// so sorting/DESC/LIMIT and writing into Result allocate 0 B warm.
type fileBSIGroupRow struct {
	key        []byte
	count      uint64
	sum        int64
	isNull     bool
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
	usedVCCFD bool
}

// Limit the row-dependent storage inside the index operators as well as
// the query's own scratch. Very large scans still execute normally.
func (b *FileBSIBundle) releaseScratch(sc *fileBSIScratch, rows uint64) {
	const (
		maxRows       = 1 << 20
		maxBytes      = 1 << 20
		maxPredicates = 1024
		maxEntries    = 16 << 10
	)
	if rows > maxRows || cap(sc.inBuf) > maxEntries {
		return
	}
	for _, pred := range sc.dictPreds {
		if len(pred.Val) > maxBytes {
			return
		}
	}
	sc.dictPreds = memlife.ResetSlice(sc.dictPreds[:cap(sc.dictPreds)], maxPredicates)
	sc.intPreds = memlife.ResetSlice(sc.intPreds[:cap(sc.intPreds)], maxPredicates)
	sc.fdPreds = memlife.ResetSlice(sc.fdPreds[:cap(sc.fdPreds)], maxPredicates)
	sc.inBuf = memlife.ResetSlice(sc.inBuf[:cap(sc.inBuf)], maxEntries)
	sc.grpRows = memlife.ResetSlice(sc.grpRows[:cap(sc.grpRows)], maxEntries)
	sc.topKOut = memlife.ReuseCap(sc.topKOut, maxEntries)
	sc.maskView, sc.maskView2, sc.nullView = storeio.RoaringView{}, storeio.RoaringView{}, storeio.RoaringView{}
	sc.maskBuf = memlife.ReuseBytes(sc.maskBuf, maxBytes)
	sc.maskBuf2 = memlife.ReuseBytes(sc.maskBuf2, maxBytes)
	sc.nullBuf = memlife.ReuseBytes(sc.nullBuf, maxBytes)
	sc.keySlab = memlife.ReuseBytes(sc.keySlab, maxBytes)
	sc.usedVCCFD = false
	b.scratch.Put(sc)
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
	if !p.collectBSIPreds(p.where, b, sc) {
		return false
	}
	// Verify every intPred has Lo <= Hi? Empty range (Lo > Hi) is valid (matches 0 rows).
	return true
}

func (p *plan) collectBSIPreds(node *compiledPredicate, b *FileBSIBundle, sc *fileBSIScratch) bool {
	if node == nil {
		return true
	}
	if node.sem != semanticDefault {
		return false
	}
	switch node.kind {
	case predAnd:
		for _, k := range node.kids {
			if !p.collectBSIPreds(k, b, sc) {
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
								sub := sc.inBuf[start:len(sc.inBuf):len(sc.inBuf)]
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
			sc.mergeIntPred(iv, lo, hi)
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
		sub := sc.inBuf[start:len(sc.inBuf):len(sc.inBuf)]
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

func (sc *fileBSIScratch) mergeIntPred(v *storeio.BSIView, lo, hi int64) {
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

// shouldUse is a zero-alloc O(1) cost gate deciding whether BSI1/VBD1
// beats the standard LateMat / columnar scan path for the compiled query.
func (sc *fileBSIScratch) shouldUse(stats ExecStats, shape bsiQueryShape, targetInt *storeio.BSIView, groupDict *storeio.DictBSIView) (bool, bsiCostReason) {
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
