package query

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CompressedPredKind selects a pushdown predicate evaluated against WSK1/VTT1
// block skip filters and Lane 1 zero-decompression column operators.
type CompressedPredKind uint8

const (
	PredInt64Range CompressedPredKind = iota + 1
	PredFloat64Range
	PredBoolEq
	PredBytesEq
	PredBytesRange
	PredBytesLike
	PredBytesTokens
)

// CompressedPredicate describes one conjunctive (AND) filter pushed into
// block skip pruning and compressed-domain execution.
type CompressedPredicate struct {
	Kind            CompressedPredKind
	Col             int
	LoI64, HiI64    int64
	LoF64, HiF64    float64
	HasLo, HasHi    bool
	StrictLo        bool
	StrictHi        bool
	BoolVal         bool
	BytesVal        []byte
	LoBytes         []byte
	HiBytes         []byte
	Pattern         string
	PatternBytes    []byte // optional pre-converted bytes for 0-alloc skip probes
	CaseInsensitive bool
	Tokens          [][]byte
}

// CompressedExecStats reports block-skip and row-selectivity counters for a
// compressed-domain query execution.
type CompressedExecStats struct {
	BlocksTotal         int
	BlocksSkippedMinMax int
	BlocksSkippedVTT1   int
	BlocksScanned       int
	OverflowBlocksRead  int
	InlineBlocksRead    int
	RowsTotal           uint64
	RowsSkipped         uint64
	RowsScanned         uint64
	RowsMatched         uint64
}

// ColumnarCompressedStats returns the block-skip and row-selectivity counters
// from the most recent columnar execution on e.
func (e *Exec) ColumnarCompressedStats() CompressedExecStats {
	if e == nil || e.file.columnar == nil {
		return CompressedExecStats{}
	}
	return e.file.columnar.compressedStats
}

func addCompressedStats(dst *CompressedExecStats, src CompressedExecStats) {
	dst.BlocksTotal += src.BlocksTotal
	dst.BlocksSkippedMinMax += src.BlocksSkippedMinMax
	dst.BlocksSkippedVTT1 += src.BlocksSkippedVTT1
	dst.BlocksScanned += src.BlocksScanned
	dst.OverflowBlocksRead += src.OverflowBlocksRead
	dst.InlineBlocksRead += src.InlineBlocksRead
	dst.RowsTotal += src.RowsTotal
	dst.RowsSkipped += src.RowsSkipped
	dst.RowsScanned += src.RowsScanned
	dst.RowsMatched += src.RowsMatched
}

// CompressedExecScratch owns reusable scratch buffers so steady-state
// compressed-domain skip/filter/join/aggregate runs execute at 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedExecScratch struct {
	rawScan     durable.ColumnarRawScanScratch
	stripeBuf   []byte
	dimStripe   []byte
	opScratch   columnbatch.CompressedOpScratch
	verified    columnbatch.VerifiedStripe
	sel         []uint32
	predSel     []uint32
	nextSel     []uint32
	chunkSel    []uint32
	codeMap     columnbatch.EncodedDictCodeMap
	joinPairs   []columnbatch.JoinPair
	timeBuckets []columnbatch.TimeBucketCount
	dictAggs    []columnbatch.DictGroupAgg
	decodeBatch *columnbatch.Batch
	projCols    []int
	residual    []CompressedPredicate
	join        joinExecScratch
	tbResult    columnbatch.TimeBucketDictResult
	tbDeclined  bool
	tbScratch   tbMergeScratch
	parArena    []byte
	parOffs     []uint64
	parRows     []int
}

type tbGroupKey struct {
	bucket     int64
	bucketNull bool
	groupNull  bool
	groupI64   int64
	groupOff   uint32
	groupLen   uint32
	hash       uint64
}

type tbMergeScratch struct {
	keys       []tbGroupKey
	aggs       []columnbatch.TimeBucketAggState
	tab        []uint32
	arena      []byte
	preds      []CompressedPredicate
	aggSpecs   []columnbatch.TimeBucketAggSpec
	outSlot    []int
	singleSnap [1]*durable.Snapshot
	groupScale int8
}

type joinDimBlock struct {
	stripeOff  int
	stripeLen  int
	rows       int
	hasSel     bool
	selOff     int
	selLen     int
	decodedOff uint32
	decodedLen uint32
	joinOff    uint32
	joinLen    uint32
}

type joinGroupEntry struct {
	key      columnarGroupKeyVal
	hash     uint64
	aggStart int
}

type joinExecScratch struct {
	// Coordinator-side dimension & merge buffers.
	dimRawScan   durable.ColumnarRawScanScratch
	dimStripeBuf []byte
	dimArena     []byte
	dimSelMap    []bool
	dimCols      []int
	factCols     []int
	dimBlocks    []joinDimBlock
	dimDecoded   []*columnbatch.Batch
	dimJoinCols  []*columnbatch.Batch // lazily populated only for small non-dict dim blocks
	singleColIdx [1]int
	mergedGroups []joinGroupEntry
	mergedAggs   []columnarAggState
	mergedTab    []uint32
	mergedArena  []byte
	headers      []string
	rowCells     []Cell
	rowSlices    [][]Cell
	// Per-worker join buffers (reused across queries on fileColumnarWorker.cSc).
	matched      []columnbatch.JoinPair
	matchedDim   []uint32
	sortIdx      []int
	sortMatched  []columnbatch.JoinPair
	sortDim      []uint32
	arena        []byte
	single       []columnarAggState
	groups       []joinGroupEntry
	groupAggs    []columnarAggState
	groupTab     []uint32
	projVals     []columnarGroupKeyVal
	dimKeysBytes [][]byte
	dimKeysI64   []int64
	dimBuildRows []uint32
	probeSel     []uint32
	pairs        uint64
	declined     bool
}

func joinFindOrInsertGroup(
	groups *[]joinGroupEntry,
	groupAggs *[]columnarAggState,
	groupTab *[]uint32,
	arena []byte,
	kv columnarGroupKeyVal,
	h uint64,
	outputs []CompressedJoinOutput,
) (gIdx int, inserted bool) {
	gs := *groups
	tab := *groupTab
	if len(tab) == 0 {
		tab = make([]uint32, 32)
		*groupTab = tab
	} else if (len(gs)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range gs {
			slot := gs[i].hash & mask
			for tab[slot] != 0 {
				slot = (slot + 1) & mask
			}
			tab[slot] = uint32(i + 1)
		}
		*groupTab = tab
	}
	mask := uint64(len(tab) - 1)
	slot := h & mask
	for {
		entry := tab[slot]
		if entry == 0 {
			gIdx = len(gs)
			nOut := len(outputs)
			aggStart := len(*groupAggs)
			aggs := *groupAggs
			if cap(aggs) >= aggStart+nOut {
				aggs = aggs[:aggStart+nOut]
			} else {
				newCap := max(cap(aggs)*2, aggStart+nOut, 16)
				grown := make([]columnarAggState, aggStart+nOut, newCap)
				copy(grown, aggs)
				aggs = grown
			}
			for i := 0; i < nOut; i++ {
				aggs[aggStart+i].reset(joinAggKindToQuery(outputs[i].Kind))
			}
			*groupAggs = aggs
			gs = append(gs, joinGroupEntry{key: kv, hash: h, aggStart: aggStart})
			*groups = gs
			tab[slot] = uint32(gIdx + 1)
			return gIdx, true
		}
		idx := int(entry - 1)
		if gs[idx].hash == h && joinKeyEqual(gs[idx].key, kv, arena, arena) {
			return idx, false
		}
		slot = (slot + 1) & mask
	}
}

func joinColPos(cols []int, colIdx int) int {
	for i, c := range cols {
		if c == colIdx {
			return i
		}
	}
	return -1
}

func addJoinCol(cols *[]int, colIdx int) int {
	cs := *cols
	for i, c := range cs {
		if c == colIdx {
			return i
		}
	}
	pos := len(cs)
	*cols = append(cs, colIdx)
	return pos
}

func (sc *CompressedExecScratch) ensureDecodeBatch() *columnbatch.Batch {
	if sc.decodeBatch == nil {
		sc.decodeBatch = columnbatch.GetBatch()
	}
	return sc.decodeBatch
}

// Release returns the pooled decode batch held by sc.
func (sc *CompressedExecScratch) Release() {
	if sc == nil {
		return
	}
	if sc.decodeBatch != nil {
		columnbatch.PutBatch(sc.decodeBatch)
		sc.decodeBatch = nil
	}
}

func canSkipBlock(sm storeio.WideBlockSkipView, preds []CompressedPredicate) (skip bool, viaVTT1 bool) {
	if !sm.Valid() || len(preds) == 0 {
		return false, false
	}
	for i := range preds {
		p := &preds[i]
		switch p.Kind {
		case PredInt64Range:
			if sm.CanSkipInt64Range(p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredFloat64Range:
			if sm.CanSkipFloat64Range(p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredBoolEq:
			if sm.CanSkipBoolEq(p.Col, p.BoolVal) {
				return true, false
			}
		case PredBytesEq:
			if sm.CanSkipBytesEq(p.Col, p.BytesVal) {
				return true, false
			}
		case PredBytesRange:
			if sm.CanSkipBytesRange(p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredBytesLike:
			pat := p.PatternBytes
			if len(pat) == 0 && len(p.Pattern) > 0 {
				pat = []byte(p.Pattern)
			}
			if sm.CanSkipLike(p.Col, pat, p.CaseInsensitive) {
				return true, true
			}
		case PredBytesTokens:
			if sm.CanSkipTokens(p.Col, p.Tokens) {
				return true, true
			}
		}
	}
	return false, false
}

// intersectSortedU32 intersects two strictly ascending uint32 slices into dst.
func intersectSortedU32(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av == bv {
			dst = append(dst, av)
			i++
			j++
		} else if av < bv {
			i++
		} else {
			j++
		}
	}
	return dst
}

const sparseDecodeThreshold = 256
const maxUnboundedOrderRows = 65536

func predSelectivityCost(kind CompressedPredKind, enc columnbatch.Encoding) int {
	switch kind {
	case PredBytesEq:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 0
		default:
			return 3
		}
	case PredInt64Range:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict, columnbatch.EncDoD, columnbatch.EncDeltaFOR:
			return 1
		default:
			return 2
		}
	case PredFloat64Range, PredBytesRange:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict, columnbatch.EncALP:
			return 2
		default:
			return 3
		}
	case PredBytesLike:
		switch enc {
		case columnbatch.EncConst, columnbatch.EncRLE, columnbatch.EncDict:
			return 4
		default:
			return 5
		}
	default:
		return 6
	}
}

func evalCompressedPreds(
	stripe []byte,
	rows int,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
) (sel []uint32, hasSel bool, residual []CompressedPredicate, err error) {
	residual = sc.residual[:0]
	n := len(preds)
	var orderBuf [16]int
	var costBuf [16]int
	var colBuf [16]int
	var encBuf [16]columnbatch.Encoding
	var order []int
	if n <= len(orderBuf) {
		order = orderBuf[:n]
	} else {
		order = make([]int, n)
	}
	for i := 0; i < n; i++ {
		order[i] = i
	}
	// Validate VCSB header + CRC32C ONCE per block for all predicates, and
	// evaluate predicates in selectivity/cost order (EncConst/EncRLE/EncDict Eq FIRST,
	// numeric ranges next, text LIKE/ILIKE LAST) so selective filters narrow the row
	// range before expensive text codecs run.
	hasVerified := columnbatch.OpenVerifiedStripe(stripe, &sc.verified) == nil
	if n > 1 {
		var costs []int
		if n <= len(costBuf) {
			costs = costBuf[:n]
		} else {
			costs = make([]int, n)
		}
		if hasVerified {
			for i := 0; i < n; i++ {
				costs[i] = predSelectivityCost(preds[i].Kind, sc.verified.ColEncoding(preds[i].Col))
			}
		} else {
			var cols []int
			var encs []columnbatch.Encoding
			if n <= len(colBuf) {
				cols = colBuf[:n]
				encs = encBuf[:n]
			} else {
				cols = make([]int, n)
				encs = make([]columnbatch.Encoding, n)
			}
			for i := 0; i < n; i++ {
				cols[i] = preds[i].Col
			}
			if eErr := columnbatch.StripeColEncodings(stripe, cols, encs); eErr == nil {
				for i := 0; i < n; i++ {
					costs[i] = predSelectivityCost(preds[i].Kind, encs[i])
				}
			} else {
				for i := 0; i < n; i++ {
					costs[i] = predSelectivityCost(preds[i].Kind, columnbatch.EncRaw)
				}
			}
		}
		for i := 1; i < n; i++ {
			idx := order[i]
			c := costs[idx]
			j := i - 1
			for j >= 0 && costs[order[j]] > c {
				order[j+1] = order[j]
				j--
			}
			order[j+1] = idx
		}
	}

	for oi := 0; oi < n; oi++ {
		p := &preds[order[oi]]
		var (
			matched []uint32
			handled bool
		)
		switch p.Kind {
		case PredInt64Range:
			if hasVerified {
				matched, handled, err = sc.verified.FilterInt64Range(
					p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedInt64Range(
					stripe, p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
		case PredFloat64Range:
			if hasVerified {
				matched, handled, err = sc.verified.FilterFloat64Range(
					p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedFloat64Range(
					stripe, p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				// FilterEncodedFloat64Range is inclusive; keep boundary exclusion in residual.
				sc.predSel = matched
				if !hasSel {
					sc.sel = append(sc.sel[:0], matched...)
					hasSel = true
				} else {
					sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
					sc.sel, sc.nextSel = sc.nextSel, sc.sel
				}
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
		case PredBytesEq:
			if hasVerified {
				matched, handled, err = sc.verified.FilterDictEq(
					p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
				)
				if err == nil && !handled {
					matched, handled, err = sc.verified.MatchTextEq(
						p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
					)
				}
			} else {
				matched, handled, err = columnbatch.FilterEncodedDictEq(
					stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
				)
				if err == nil && !handled {
					matched, handled, err = columnbatch.MatchEncodedTextEq(
						stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
					)
				}
			}
		case PredBytesRange:
			if hasVerified {
				matched, handled, err = sc.verified.FilterDictRange(
					p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.FilterEncodedDictRange(
					stripe, p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
				)
			}
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				sc.predSel = matched
				if !hasSel {
					sc.sel = append(sc.sel[:0], matched...)
					hasSel = true
				} else {
					sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
					sc.sel, sc.nextSel = sc.nextSel, sc.sel
				}
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
		case PredBytesLike:
			rowLo, rowHi := 0, rows
			if hasSel && len(sc.sel) > 0 {
				rowLo = int(sc.sel[0])
				rowHi = int(sc.sel[len(sc.sel)-1]) + 1
			}
			if hasVerified {
				matched, handled, err = sc.verified.MatchTextLikeRange(
					p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch,
				)
			} else if hasSel && len(sc.sel) > 0 {
				matched, handled, err = columnbatch.MatchEncodedTextLikeRange(
					stripe, p.Col, p.Pattern, p.CaseInsensitive, rowLo, rowHi, sc.predSel, &sc.opScratch,
				)
			} else {
				matched, handled, err = columnbatch.MatchEncodedTextLike(
					stripe, p.Col, p.Pattern, p.CaseInsensitive, sc.predSel, &sc.opScratch,
				)
			}
		case PredBoolEq, PredBytesTokens:
			handled = false
		}
		if err != nil {
			return nil, false, nil, err
		}
		sc.predSel = matched
		if !handled {
			residual = append(residual, *p)
			continue
		}
		if !hasSel {
			sc.sel = append(sc.sel[:0], matched...)
			hasSel = true
		} else {
			sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
			sc.sel, sc.nextSel = sc.nextSel, sc.sel
		}
		if len(sc.sel) == 0 {
			sc.residual = residual
			return sc.sel, true, residual, nil
		}
	}
	sc.residual = residual
	_ = rows
	return sc.sel, hasSel, residual, nil
}

func containsFoldASCII(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	if len(needle) > len(haystack) {
		return false
	}
	for i := range haystack {
		if haystack[i] >= 0x80 {
			return bytes.Contains(bytes.ToLower(haystack), bytes.ToLower(needle))
		}
	}
	for i := range needle {
		if needle[i] >= 0x80 {
			return bytes.Contains(bytes.ToLower(haystack), bytes.ToLower(needle))
		}
	}
	first := needle[0]
	if first >= 'A' && first <= 'Z' {
		first += 'a' - 'A'
	}
	limit := len(haystack) - len(needle)
	for i := 0; i <= limit; i++ {
		c := haystack[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		match := true
		for j := 1; j < len(needle); j++ {
			a := haystack[i+j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			b := needle[j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func evalResidualRow(b *columnbatch.Batch, row int, cols []int, preds []CompressedPredicate) bool {
	for i := range preds {
		p := &preds[i]
		ci := joinColPos(cols, p.Col)
		if ci < 0 {
			return false
		}
		col := &b.Cols[ci]
		if col.IsNull(row) {
			return false
		}
		switch p.Kind {
		case PredInt64Range:
			v := col.I64[row]
			if (p.HasLo && v < p.LoI64) || (p.HasHi && v > p.HiI64) {
				return false
			}
		case PredFloat64Range:
			v := col.F64[row]
			if math.IsNaN(v) || (p.HasLo && (v < p.LoF64 || (p.StrictLo && v == p.LoF64))) || (p.HasHi && (v > p.HiF64 || (p.StrictHi && v == p.HiF64))) {
				return false
			}
		case PredBoolEq:
			if col.Bool(row) != p.BoolVal {
				return false
			}
		case PredBytesEq:
			if !bytes.Equal(col.Bytes(row), p.BytesVal) {
				return false
			}
		case PredBytesRange:
			v := col.Bytes(row)
			if p.HasLo {
				c := bytes.Compare(v, p.LoBytes)
				if c < 0 || (p.StrictLo && c == 0) {
					return false
				}
			}
			if p.HasHi {
				c := bytes.Compare(v, p.HiBytes)
				if c > 0 || (p.StrictHi && c == 0) {
					return false
				}
			}
		case PredBytesLike:
			if !likeMatch(p.Pattern, byteview.String(col.Bytes(row)), p.CaseInsensitive) {
				return false
			}
		case PredBytesTokens:
			v := col.Bytes(row)
			for _, tok := range p.Tokens {
				if !containsFoldASCII(v, tok) {
					return false
				}
			}
		}
	}
	return true
}

func matchCompressedLike(s []byte, pattern string, caseInsensitive bool) bool {
	// Standard SQL LIKE matcher supporting '%', '_', and '\' escapes.
	pat := pattern
	if caseInsensitive {
		s = bytes.ToLower(s)
		pat = string(bytes.ToLower([]byte(pat)))
	}
	si, pi := 0, 0
	starPI, starSI := -1, -1
	for si < len(s) {
		if pi < len(pat) {
			if pat[pi] == '%' {
				starPI = pi
				starSI = si
				pi++
				continue
			}
			if pat[pi] == '\\' && pi+1 < len(pat) {
				if s[si] == pat[pi+1] {
					si++
					pi += 2
					continue
				}
			} else if pat[pi] == '_' || pat[pi] == s[si] {
				si++
				pi++
				continue
			}
		}
		if starPI >= 0 {
			pi = starPI + 1
			starSI++
			si = starSI
			continue
		}
		return false
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

// ScanCompressedFiltered executes a 4-stage zero-decompression scan over snap:
//  1. Prune disjoint blocks via WSK1 min/max bounds & VTT1 Binary-Fuse3 filters
//     (zero PageOverflow reads for skipped blocks).
//  2. Evaluate conjunctive predicates directly on compressed stripe bytes.
//  3. Late-materialize ONLY projCols (plus any residual predicate columns) in
//     <= 4096-row chunks via DecodeWideStripeChunkInto.
//  4. Invoke fn(batch, chunkSel) containing only surviving row indices.
func ScanCompressedFiltered(
	snap *durable.Snapshot,
	preds []CompressedPredicate,
	projCols []int,
	sc *CompressedExecScratch,
	fn func(batch *columnbatch.Batch, sel []uint32) error,
) (CompressedExecStats, error) {
	var stats CompressedExecStats
	if snap == nil {
		return stats, durable.ErrClosed
	}
	ownScratch := false
	if sc == nil {
		sc = &CompressedExecScratch{}
		ownScratch = true
	}
	if ownScratch {
		defer sc.Release()
	}

	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stats.BlocksTotal++
		stats.RowsTotal += uint64(v.Rows())
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
			if viaVTT1 {
				stats.BlocksSkippedVTT1++
			} else {
				stats.BlocksSkippedMinMax++
			}
			return nil
		}
		stats.BlocksScanned++
		stats.RowsScanned += uint64(v.Rows())
		if v.HasStripeOverflow() {
			stats.OverflowBlocksRead++
		} else {
			stats.InlineBlocksRead++
		}
		stripe, err := v.MaterializeStripeInto(sc.stripeBuf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = stripe
		}
		sel, hasSel, residual, err := evalCompressedPreds(stripe, v.Rows(), preds, sc)
		if err != nil {
			return err
		}
		if hasSel && len(sel) == 0 {
			return nil
		}

		// Fast path: count-only with zero residual predicates and zero projection.
		if len(residual) == 0 && fn == nil {
			if hasSel {
				stats.RowsMatched += uint64(len(sel))
			} else {
				stats.RowsMatched += uint64(v.Rows())
			}
			return nil
		}

		// Build deduplicated decode column list covering projCols + any residual preds.
		needCols := sc.projCols[:0]
		for _, ci := range projCols {
			if !slices.Contains(needCols, ci) {
				needCols = append(needCols, ci)
			}
		}
		for i := range residual {
			ci := residual[i].Col
			if !slices.Contains(needCols, ci) {
				needCols = append(needCols, ci)
			}
		}
		sc.projCols = needCols
		dst := sc.ensureDecodeBatch()

		total := v.Rows()
		if !hasSel {
			for start := 0; start < total; start += columnbatch.MaxBatchRows {
				chunkRows := min(columnbatch.MaxBatchRows, total-start)
				if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, needCols); err != nil {
					return err
				}
				sc.chunkSel = sc.chunkSel[:0]
				if len(residual) == 0 {
					for r := 0; r < chunkRows; r++ {
						sc.chunkSel = append(sc.chunkSel, uint32(r))
					}
				} else {
					for r := 0; r < chunkRows; r++ {
						if evalResidualRow(dst, r, needCols, residual) {
							sc.chunkSel = append(sc.chunkSel, uint32(r))
						}
					}
				}
				if len(sc.chunkSel) == 0 {
					continue
				}
				stats.RowsMatched += uint64(len(sc.chunkSel))
				if fn != nil {
					if err := fn(dst, sc.chunkSel); err != nil {
						return err
					}
				}
			}
			return nil
		}

		// Selected rows only: decode only chunks that contain at least one surviving row.
		si := 0
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, total)
			chunkRows := chunkEnd - chunkStart
			if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, chunkStart, chunkRows, needCols); err != nil {
				return err
			}
			sc.chunkSel = sc.chunkSel[:0]
			for si < len(sel) && int(sel[si]) < chunkEnd {
				localRow := int(sel[si]) - chunkStart
				if len(residual) == 0 || evalResidualRow(dst, localRow, needCols, residual) {
					sc.chunkSel = append(sc.chunkSel, uint32(localRow))
				}
				si++
			}
			if len(sc.chunkSel) == 0 {
				continue
			}
			stats.RowsMatched += uint64(len(sc.chunkSel))
			if fn != nil {
				if err := fn(dst, sc.chunkSel); err != nil {
					return err
				}
			}
		}
		return nil
	})
	return stats, err
}

// CompressedDictHashJoin performs an Inner, Semi, or Anti equi-JOIN between a
// build snapshot and a probe snapshot directly on EncDict/EncRLE/EncConst codes
// using BuildEncodedDictCodeMap + JoinEncodedDictStripes (zero string
// decompression, deterministic CanonicalHash64). Probe blocks disjoint from
// probePreds are skipped via WSK1/VTT1 before reading overflow pages.
func CompressedDictHashJoin(
	buildSnap *durable.Snapshot,
	buildCol int,
	probeSnap *durable.Snapshot,
	probeCol int,
	mode columnbatch.JoinMode,
	probePreds []CompressedPredicate,
	sc *CompressedExecScratch,
) (matches uint64, stats CompressedExecStats, err error) {
	if buildSnap == nil || probeSnap == nil {
		return 0, stats, durable.ErrClosed
	}
	if sc == nil {
		sc = &CompressedExecScratch{}
		defer sc.Release()
	}

	// Capture build-side stripes (materialized into owned copies only when multiple blocks exist).
	var buildStripes [][]byte
	if err = buildSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		s, merr := v.MaterializeStripeInto(sc.dimStripe)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.dimStripe = s
		}
		buildStripes = append(buildStripes, bytes.Clone(s))
		return nil
	}); err != nil {
		return 0, stats, err
	}
	if len(buildStripes) == 0 {
		return 0, stats, nil
	}

	err = probeSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stats.BlocksTotal++
		stats.RowsTotal += uint64(v.Rows())
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), probePreds); skip {
			if viaVTT1 {
				stats.BlocksSkippedVTT1++
			} else {
				stats.BlocksSkippedMinMax++
			}
			return nil
		}
		stats.BlocksScanned++
		stats.RowsScanned += uint64(v.Rows())
		if v.HasStripeOverflow() {
			stats.OverflowBlocksRead++
		} else {
			stats.InlineBlocksRead++
		}
		pStripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = pStripe
		}
		var (
			sel    []uint32
			hasSel bool
		)
		if len(probePreds) > 0 {
			var residual []CompressedPredicate
			sel, hasSel, residual, merr = evalCompressedPreds(pStripe, v.Rows(), probePreds, sc)
			if merr != nil {
				return merr
			}
			if len(residual) > 0 {
				return fmt.Errorf("vibedb: compressed dict join residual predicates unsupported")
			}
			if hasSel && len(sel) == 0 {
				return nil
			}
		}

		for _, bStripe := range buildStripes {
			ok, merr := columnbatch.BuildEncodedDictCodeMap(bStripe, buildCol, pStripe, probeCol, &sc.codeMap, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: compressed dict join requires EncDict/EncRLE/EncConst columns on both sides")
			}
			pairs, ok, merr := columnbatch.JoinEncodedDictStripes(bStripe, buildCol, pStripe, probeCol, mode, &sc.codeMap, sc.joinPairs, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: JoinEncodedDictStripes declined column")
			}
			sc.joinPairs = pairs
			if !hasSel {
				matches += uint64(len(pairs))
				stats.RowsMatched += uint64(len(pairs))
				continue
			}
			// Intersect matched probe rows with compressed predicate selection (both sorted/ordered).
			for i := range pairs {
				pr := pairs[i].ProbeRow
				if _, found := slices.BinarySearch(sel, pr); found {
					matches++
					stats.RowsMatched++
				}
			}
		}
		return nil
	})
	return matches, stats, err
}

// CompressedTimeBucketAgg computes GROUP BY floor(tsCol / bucketWidth) COUNT(*)
// directly over EncDoD mini-blocks via AggregateEncodedTimeBuckets (O(1) per
// 64-row mini-block when all timestamps map to one bucket!).
func CompressedTimeBucketAgg(
	snap *durable.Snapshot,
	tsCol int,
	bucketWidth int64,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
	dst []columnbatch.TimeBucketCount,
) ([]columnbatch.TimeBucketCount, CompressedExecStats, error) {
	dst = dst[:0]
	var stats CompressedExecStats
	if snap == nil {
		return dst, stats, durable.ErrClosed
	}
	if bucketWidth <= 0 {
		return dst, stats, columnbatch.ErrInvalidBatch
	}
	if sc == nil {
		sc = &CompressedExecScratch{}
		defer sc.Release()
	}

	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stats.BlocksTotal++
		stats.RowsTotal += uint64(v.Rows())
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
			if viaVTT1 {
				stats.BlocksSkippedVTT1++
			} else {
				stats.BlocksSkippedMinMax++
			}
			return nil
		}
		stats.BlocksScanned++
		stats.RowsScanned += uint64(v.Rows())
		if v.HasStripeOverflow() {
			stats.OverflowBlocksRead++
		} else {
			stats.InlineBlocksRead++
		}
		stripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = stripe
		}
		if len(preds) == 0 {
			bkts, ok, merr := columnbatch.AggregateEncodedTimeBuckets(stripe, tsCol, bucketWidth, sc.timeBuckets, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: time bucket agg declined column %d", tsCol)
			}
			sc.timeBuckets = bkts
			dst = mergeTimeBuckets(dst, bkts)
			stats.RowsMatched += uint64(v.Rows())
			return nil
		}

		sel, hasSel, residual, merr := evalCompressedPreds(stripe, v.Rows(), preds, sc)
		if merr != nil {
			return merr
		}
		if len(residual) > 0 {
			return fmt.Errorf("vibedb: compressed time bucket agg residual unsupported")
		}
		if hasSel && len(sel) == 0 {
			return nil
		}
		if !hasSel {
			bkts, ok, merr := columnbatch.AggregateEncodedTimeBuckets(stripe, tsCol, bucketWidth, sc.timeBuckets, &sc.opScratch)
			if merr != nil || !ok {
				return merr
			}
			sc.timeBuckets = bkts
			dst = mergeTimeBuckets(dst, bkts)
			stats.RowsMatched += uint64(v.Rows())
			return nil
		}
		batch := sc.ensureDecodeBatch()
		si := 0
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, v.Rows())
			if merr := columnbatch.DecodeWideStripeChunkInto(batch, stripe, chunkStart, chunkEnd-chunkStart, []int{tsCol}); merr != nil {
				return merr
			}
			col := &batch.Cols[0]
			for si < len(sel) && int(sel[si]) < chunkEnd {
				lr := int(sel[si]) - chunkStart
				if !col.IsNull(lr) {
					b := floorDivBucket(col.I64[lr], bucketWidth)
					dst = addSingleBucket(dst, b, 1)
					stats.RowsMatched++
				}
				si++
			}
		}
		return nil
	})
	if err == nil {
		slices.SortFunc(dst, func(a, b columnbatch.TimeBucketCount) int {
			if a.Bucket < b.Bucket {
				return -1
			}
			if a.Bucket > b.Bucket {
				return 1
			}
			return 0
		})
	}
	return dst, stats, err
}

func floorDivBucket(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

func addSingleBucket(dst []columnbatch.TimeBucketCount, bucket int64, delta uint64) []columnbatch.TimeBucketCount {
	for i := range dst {
		if dst[i].Bucket == bucket {
			dst[i].Count += delta
			return dst
		}
	}
	return append(dst, columnbatch.TimeBucketCount{Bucket: bucket, Count: delta})
}

func mergeTimeBuckets(dst, src []columnbatch.TimeBucketCount) []columnbatch.TimeBucketCount {
	for i := range src {
		dst = addSingleBucket(dst, src[i].Bucket, src[i].Count)
	}
	return dst
}

// extractCompressedPredicates extracts conjunctive (AND) filter predicates
// from a compiled query plan into CompressedPredicate descriptors for WSK1/VTT1
// block skip pruning and Lane 1 zero-decompression stripe operators.
// hasUnhandled is true whenever any part of where still requires exact row-level
// evaluation via evalColumnarPredicate after compressed pre-filtering.
// alwaysFalse is true when conjunctive bounds are provably contradictory.
func extractCompressedPredicates(
	dst []CompressedPredicate,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
	if where == nil || len(colNames) == 0 {
		return preds, false, false
	}
	colIdx := func(pathCol int) (int, columnbatch.ColType, bool) {
		if pathCol < 0 || pathCol >= len(valuePaths) || !valuePaths[pathCol].topLevel {
			return -1, columnbatch.TypeDynamic, false
		}
		name := valuePaths[pathCol].name
		idx := -1
		if schema != nil && len(schema.Columns) == len(colNames) {
			idx = schema.IndexOf(name)
		} else {
			for i, cn := range colNames {
				if cn == name {
					idx = i
					break
				}
			}
		}
		if idx < 0 {
			return -1, columnbatch.TypeDynamic, false
		}
		return idx, schema.TypeAt(idx), true
	}

	var walk func(n *compiledPredicate)
	walk = func(n *compiledPredicate) {
		if n == nil || alwaysFalse {
			return
		}
		switch n.kind {
		case predAnd:
			for _, kid := range n.kids {
				walk(kid)
			}
		case predCmp:
			ci, ct, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			if n.op == Ne {
				hasUnhandled = true
				return
			}
			switch n.lit.kind {
			case kindNumber:
				if ct == columnbatch.TypeFloat64 || !n.lit.isInt {
					f, fok := n.lit.float64OfNumber()
					if !fok || math.IsNaN(f) {
						hasUnhandled = true
						return
					}
					switch n.op {
					case Eq:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
					case Ge:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HasLo: true})
					case Gt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HasLo: true, StrictLo: true})
						hasUnhandled = true
					case Le:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: f, HasHi: true})
					case Lt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: f, HasHi: true, StrictHi: true})
						hasUnhandled = true
					default:
						hasUnhandled = true
					}
					return
				}
				v := n.lit.ival
				switch n.op {
				case Eq:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
				case Ge:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v, HasLo: true})
				case Gt:
					if v == math.MaxInt64 {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v + 1, HasLo: true})
				case Le:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: v, HasHi: true})
				case Lt:
					if v == math.MinInt64 {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: v - 1, HasHi: true})
				default:
					hasUnhandled = true
				}
			case kindString:
				b := byteview.Bytes(n.lit.sval)
				switch n.op {
				case Eq:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: b})
				case Ge:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true})
				case Gt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true, StrictLo: true})
					hasUnhandled = true
				case Le:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true})
				case Lt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true, StrictHi: true})
					hasUnhandled = true
				default:
					hasUnhandled = true
				}
			case kindBool:
				if n.op == Eq {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
					// FilterEncoded does not have a dedicated bool operator yet; skip pruning uses it cleanly.
					hasUnhandled = true
				} else {
					hasUnhandled = true
				}
			default:
				hasUnhandled = true
			}
		case predLike:
			ci, _, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			preds = append(preds, CompressedPredicate{
				Kind:            PredBytesLike,
				Col:             ci,
				Pattern:         n.pattern,
				PatternBytes:    byteview.Bytes(n.pattern),
				CaseInsensitive: n.insensitive,
			})
		case predIn:
			ci, ct, ok := colIdx(n.col)
			if !ok || len(n.lits) == 0 {
				hasUnhandled = true
				return
			}
			if len(n.lits) == 1 {
				lit := n.lits[0]
				switch lit.kind {
				case kindNumber:
					if ct == columnbatch.TypeFloat64 || !lit.isInt {
						if f, fok := lit.float64OfNumber(); fok && !math.IsNaN(f) {
							preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
							return
						}
					} else {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lit.ival, HiI64: lit.ival, HasLo: true, HasHi: true})
						return
					}
				case kindString:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(lit.sval)})
					return
				}
			}
			// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
			hasUnhandled = true
			if n.lits[0].kind == kindNumber {
				if ct == columnbatch.TypeFloat64 || !n.lits[0].isInt {
					var lo, hi float64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber {
							valid = false
							break
						}
						f, fok := n.lits[i].float64OfNumber()
						if !fok || math.IsNaN(f) {
							valid = false
							break
						}
						if i == 0 || f < lo {
							lo = f
						}
						if i == 0 || f > hi {
							hi = f
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
					}
				} else {
					var lo, hi int64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber || !n.lits[i].isInt {
							valid = false
							break
						}
						v := n.lits[i].ival
						if i == 0 || v < lo {
							lo = v
						}
						if i == 0 || v > hi {
							hi = v
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
					}
				}
			} else if n.lits[0].kind == kindString {
				var lo, hi []byte
				valid := true
				for i := range n.lits {
					if n.lits[i].kind != kindString {
						valid = false
						break
					}
					b := byteview.Bytes(n.lits[i].sval)
					if i == 0 || bytes.Compare(b, lo) < 0 {
						lo = b
					}
					if i == 0 || bytes.Compare(b, hi) > 0 {
						hi = b
					}
				}
				if valid {
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true})
				}
			}
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
}

// scanWideSnapshotsParallel executes fn over every non-skipped block across snaps
// using a bounded per-query worker pool (zero background goroutines).
// Skip metadata (WSK1 min/max + VTT1 Binary-Fuse3) is checked BEFORE any
// overflow extent is read or any stripe byte is decompressed.
func scanWideSnapshotsParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	if len(snaps) == 0 {
		return totalStats, nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	runOne := func(workerIdx int, sc *CompressedExecScratch, snap *durable.Snapshot) (CompressedExecStats, error) {
		var st CompressedExecStats
		if snap == nil || snap.Len() == 0 {
			return st, nil
		}
		err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
			st.BlocksTotal++
			rows := uint64(v.Rows())
			st.RowsTotal += rows
			if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
				if viaVTT1 {
					st.BlocksSkippedVTT1++
				} else {
					st.BlocksSkippedMinMax++
				}
				st.RowsSkipped += rows
				return nil
			}
			st.BlocksScanned++
			st.RowsScanned += rows
			if v.HasStripeOverflow() {
				st.OverflowBlocksRead++
			} else {
				st.InlineBlocksRead++
			}
			stripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				sc.stripeBuf = stripe
			}
			var (
				sel      []uint32
				hasSel   bool
				residual []CompressedPredicate
			)
			if len(preds) > 0 {
				sel, hasSel, residual, merr = evalCompressedPreds(stripe, v.Rows(), preds, sc)
				if merr != nil {
					return merr
				}
				if hasSel && len(sel) == 0 {
					return nil
				}
			}
			if hasSel {
				st.RowsMatched += uint64(len(sel))
			} else {
				st.RowsMatched += rows
			}
			return fn(workerIdx, v, stripe, sel, hasSel, residual)
		})
		return st, err
	}

	if workers == 1 {
		sc := workerScratches[0]
		for _, snap := range snaps {
			st, err := runOne(0, sc, snap)
			addCompressedStats(&totalStats, st)
			if err != nil {
				return totalStats, err
			}
		}
		return totalStats, nil
	}

	perWorkerStats := make([]CompressedExecStats, workers)
	perWorkerErr := make([]error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			sc := workerScratches[workerIdx]
			for i := workerIdx; i < len(snaps); i += workers {
				st, err := runOne(workerIdx, sc, snaps[i])
				addCompressedStats(&perWorkerStats[workerIdx], st)
				if err != nil {
					perWorkerErr[workerIdx] = err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	var firstErr error
	for w := 0; w < workers; w++ {
		addCompressedStats(&totalStats, perWorkerStats[w])
		if firstErr == nil && perWorkerErr[w] != nil {
			firstErr = perWorkerErr[w]
		}
	}
	return totalStats, firstErr
}

// scanWideBlocksParallel executes fn over every non-skipped block across snaps.
// When len(snaps) == 1 and workers > 1, it collects non-skipped blocks and
// fans out across bounded per-query workers whenever blockCount >= 2.
func scanWideBlocksParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	if len(snaps) != 1 || workers <= 1 || len(workerScratches) <= 1 {
		return scanWideSnapshotsParallel(snaps, workers, preds, workerScratches,
			func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				return fn(wIdx, v.Rows(), stripe, sel, hasSel, residual)
			})
	}
	snap := snaps[0]
	var totalStats CompressedExecStats
	if snap == nil || snap.Len() == 0 {
		return totalStats, nil
	}
	coord := workerScratches[0]
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	err := snap.ScanColumnarRawStripesInto(&coord.rawScan, func(v *durable.ColumnarRawBlockView) error {
		totalStats.BlocksTotal++
		rows := uint64(v.Rows())
		totalStats.RowsTotal += rows
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
			if viaVTT1 {
				totalStats.BlocksSkippedVTT1++
			} else {
				totalStats.BlocksSkippedMinMax++
			}
			totalStats.RowsSkipped += rows
			return nil
		}
		totalStats.BlocksScanned++
		totalStats.RowsScanned += rows
		if v.HasStripeOverflow() {
			totalStats.OverflowBlocksRead++
		} else {
			totalStats.InlineBlocksRead++
		}
		stripe, merr := v.MaterializeStripeInto(coord.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			coord.stripeBuf = stripe
		}
		parArena = append(parArena, stripe...)
		parOffs = append(parOffs, uint64(len(parArena)))
		bRows = append(bRows, v.Rows())
		return nil
	})
	coord.parArena = parArena
	coord.parOffs = parOffs
	coord.parRows = bRows
	if err != nil {
		return totalStats, err
	}
	nBlocks := len(bRows)
	if nBlocks == 0 {
		return totalStats, nil
	}
	processBlock := func(wIdx int, sc *CompressedExecScratch, bi int) (uint64, error) {
		stripe := parArena[parOffs[bi]:parOffs[bi+1]]
		rows := bRows[bi]
		var (
			sel      []uint32
			hasSel   bool
			residual []CompressedPredicate
			merr     error
		)
		if len(preds) > 0 {
			sel, hasSel, residual, merr = evalCompressedPreds(stripe, rows, preds, sc)
			if merr != nil {
				return 0, merr
			}
			if hasSel && len(sel) == 0 {
				return 0, nil
			}
		}
		var matched uint64
		if hasSel {
			matched = uint64(len(sel))
		} else {
			matched = uint64(rows)
		}
		return matched, fn(wIdx, rows, stripe, sel, hasSel, residual)
	}
	if nBlocks == 1 {
		matched, perr := processBlock(0, coord, 0)
		totalStats.RowsMatched += matched
		return totalStats, perr
	}
	effWorkers := workers
	if effWorkers > nBlocks {
		effWorkers = nBlocks
	}
	if effWorkers > len(workerScratches) {
		effWorkers = len(workerScratches)
	}
	perWorkerMatched := make([]uint64, effWorkers)
	perWorkerErr := make([]error, effWorkers)
	var wg sync.WaitGroup
	for w := 0; w < effWorkers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			sc := workerScratches[workerIdx]
			for bi := workerIdx; bi < nBlocks; bi += effWorkers {
				m, perr := processBlock(workerIdx, sc, bi)
				perWorkerMatched[workerIdx] += m
				if perr != nil {
					perWorkerErr[workerIdx] = perr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	var firstErr error
	for w := 0; w < effWorkers; w++ {
		totalStats.RowsMatched += perWorkerMatched[w]
		if firstErr == nil && perWorkerErr[w] != nil {
			firstErr = perWorkerErr[w]
		}
	}
	return totalStats, firstErr
}

// decodeSelectedWideChunks decodes ONLY <= 4096-row chunks containing at least
// one row in sel (or all chunks when !hasSel) for projCols, and invokes fn with
// the chunk Batch and chunk-local uint16 selection vector (nil if all rows).
func decodeSelectedWideChunks(
	dst *columnbatch.Batch,
	stripe []byte,
	totalRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	sel16Buf []uint16,
	fn func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error,
) ([]uint16, error) {
	if !hasSel {
		for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
			chunkRows := min(columnbatch.MaxBatchRows, totalRows-start)
			if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, projCols); err != nil {
				return sel16Buf, err
			}
			if err := fn(dst, nil, false); err != nil {
				return sel16Buf, err
			}
		}
		return sel16Buf, nil
	}
	si := 0
	for si < len(sel) {
		chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
		chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, totalRows)
		chunkRows := chunkEnd - chunkStart
		if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, chunkStart, chunkRows, projCols); err != nil {
			return sel16Buf, err
		}
		sel16Buf = sel16Buf[:0]
		for si < len(sel) && int(sel[si]) < chunkEnd {
			sel16Buf = append(sel16Buf, uint16(int(sel[si])-chunkStart))
			si++
		}
		if len(sel16Buf) == 0 {
			continue
		}
		if err := fn(dst, sel16Buf, true); err != nil {
			return sel16Buf, err
		}
	}
	return sel16Buf, nil
}

// runMultiFileColumnarSourceInto executes a compiled plan across 0, 1, or N
// "VCSB" columnar snapshots directly over wide blocks in parallel across cores:
//  1. Skip pruning FIRST (WSK1 typed min/max + VTT1 Binary-Fuse3) — 0 overflow reads.
//  2. Zero-decompression WHERE evaluation via #2047 compressed operators.
//  3. Zero-decompression COUNT(*) / compressed aggregation & GROUP BY.
//  4. Late materialization of ONLY surviving chunks & projected columns.
func (p *plan) runMultiFileColumnarSourceInto(
	e *Exec,
	snaps []*durable.Snapshot,
	schema *ColumnarSchema,
) error {
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.clearColumnarGroupOrdered()
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return err
	}
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}

	var totalRows uint64
	nonEmpty := 0
	for _, snap := range snaps {
		if snap != nil && snap.Len() > 0 {
			totalRows += snap.Len()
			nonEmpty++
		}
	}
	stats := ExecStats{Workers: n.workers, RowsTotal: totalRows}
	if nonEmpty == 0 || totalRows == 0 {
		e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
		return p.runSnapshotRows(
			&e.Result, store.Snapshot{}, heapCatalog{},
			&e.Workspace, 1,
		)
	}

	var colNames []string
	if schema != nil && len(schema.Columns) > 0 {
		colNames = schema.Columns
	} else {
		for _, snap := range snaps {
			if snap == nil || snap.Len() == 0 {
				continue
			}
			probeErr := snap.ScanColumnarInto(nil, &sc.batch, func(b *columnbatch.Batch) error {
				sc.cachedNames = sc.cachedNames[:0]
				for i := range b.Cols {
					sc.cachedNames = append(sc.cachedNames, b.Cols[i].Name)
				}
				return errColumnarProbeHit
			})
			if probeErr != nil && !errors.Is(probeErr, errColumnarProbeHit) {
				return probeErr
			}
			if errors.Is(probeErr, errColumnarProbeHit) {
				colNames = sc.cachedNames
				break
			}
		}
	}

	return p.runMultiFileColumnarSnapshots(e, snaps, colNames, schema, sc, stats)
}

func (s *fileColumnarScratch) ensureCompressedWorkers(n int) []*CompressedExecScratch {
	ws := s.ensureWorkers(n)
	if cap(s.cWorkerScs) < n {
		s.cWorkerScs = make([]*CompressedExecScratch, n)
	} else {
		s.cWorkerScs = s.cWorkerScs[:n]
	}
	for i := 0; i < n; i++ {
		s.cWorkerScs[i] = &ws[i].cSc
	}
	return s.cWorkerScs
}

func (p *plan) canRunColumnarUnboundedOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow || p.hasLimit {
		return false
	}
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	if p.runtimeSQLPaths {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	for i := range p.valuePaths {
		if !p.valuePaths[i].topLevel {
			return false
		}
	}
	for i := range p.numPaths {
		if !p.numPaths[i].topLevel {
			return false
		}
	}
	if p.where != nil && !canColumnarPredicate(p.where) {
		return false
	}
	return true
}

func (p *plan) runMultiFileColumnarSnapshots(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	schema *ColumnarSchema,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	preds, hasUnhandled, alwaysFalse := extractCompressedPredicates(sc.cPreds, p.where, p.valuePaths, colNames, schema)
	sc.cPreds = preds

	if alwaysFalse {
		e.Stats = ExecStats{Workers: 1, RowsTotal: stats.RowsTotal, ColumnarScan: true}
		return p.runSnapshotRows(&e.Result, store.Snapshot{}, heapCatalog{}, &e.Workspace, 1)
	}

	if p.canRunColumnarFastPlan() {
		projCols := p.buildColumnarProjection(colNames, sc)
		var (
			handled bool
			err     error
		)
		switch {
		case p.singleRow:
			handled, err = p.runMultiColumnarSingleRowAgg(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		case p.grouped:
			handled, err = p.runMultiColumnarGroupedAgg(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		case len(p.order) != 0:
			handled, err = p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		default:
			handled, err = p.runMultiColumnarProjection(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		}
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	} else if p.canRunColumnarUnboundedOrder() {
		projCols := p.buildColumnarProjection(colNames, sc)
		handled, err := p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	}

	return p.runMultiColumnarFallback(e, snaps, colNames, preds, hasUnhandled, sc, stats)
}

func finishMultiColumnarStats(e *Exec, sc *fileColumnarScratch, stats ExecStats, cs CompressedExecStats, workers int, projCols int, batches uint64, peakRows int) {
	sc.compressedStats = cs
	stats.Workers = workers
	stats.RowsTotal = cs.RowsTotal
	stats.RowsScanned = cs.RowsScanned
	stats.DataSkippedStripes = uint64(cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1)
	stats.DataSkippedRows = cs.RowsSkipped
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = projCols
	e.Stats = stats
}

func (p *plan) runMultiColumnarSingleRowAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}

	// O(len(snaps)) metadata fast path for unfiltered COUNT(*).
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := prepareResult(r, p, 1); err != nil {
			return true, err
		}
		cnt := int64(stats.RowsTotal)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		r.RowCount = 1
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, 0, 0, 0)
		return true, nil
	}

	numCols := len(p.columns)
	if cap(sc.aggs) < numCols {
		sc.aggs = make([]columnarAggState, numCols)
	} else {
		sc.aggs = sc.aggs[:numCols]
	}
	for i, col := range p.columns {
		sc.aggs[i].reset(col.agg)
	}

	workers := stats.Workers
	if workers < 1 || len(snaps) == 0 {
		workers = 1
	} else if len(snaps) > 1 && workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		if cap(ws[w].aggs) < numCols {
			ws[w].aggs = make([]columnarAggState, numCols)
		} else {
			ws[w].aggs = ws[w].aggs[:numCols]
		}
		for i, col := range p.columns {
			ws[w].aggs[i].reset(col.agg)
		}
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	isCountStarOnly := p.allColumnarCountStar()
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			// Zero-decompression COUNT(*) fast path: 0 columns decoded!
			if isCountStarOnly && !hasUnhandled && len(residual) == 0 {
				var matched int64
				if hasSel {
					matched = int64(len(sel))
				} else {
					matched = int64(blockRows)
				}
				for ci := range p.columns {
					ww.aggs[ci].count += matched
				}
				ww.batches++
				return nil
			}
			dst := ww.cSc.ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					for ci, pc := range p.columns {
						st := &ww.aggs[ci]
						switch pc.agg {
						case aggCount:
							if pc.value < 0 {
								if filtered {
									st.count += int64(len(sel16))
								} else {
									st.count += int64(b.Rows)
								}
							} else {
								slot := sc.valToBatch[pc.value]
								if slot >= 0 {
									if filtered {
										st.count += columnbatch.CountNonNull(&b.Cols[slot], sel16)
									} else {
										st.count += columnbatch.CountNonNull(&b.Cols[slot], nil)
									}
								}
							}
						case aggSum, aggAvg, aggMin, aggMax:
							if pc.num < 0 {
								return errColumnarNeedFallback
							}
							slot := sc.numToBatch[pc.num]
							if slot < 0 {
								continue
							}
							if !accumulateColumnarBatchAgg(st, &b.Cols[slot], sel16, filtered) {
								return errColumnarNeedFallback
							}
						}
					}
					return nil
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		for ci := range p.columns {
			if !mergeColumnarAggState(&sc.aggs[ci], &ws[w].aggs[ci]) {
				return false, nil
			}
		}
	}

	r := &e.Result
	if err := prepareResult(r, p, 1); err != nil {
		return true, err
	}
	for i := range p.columns {
		cell, err := finalizeColumnarAggCell(&sc.aggs[i], &e.Workspace, r)
		if err != nil {
			return true, err
		}
		r.Columns[i].Cells[0] = cell
	}
	r.RowCount = 1
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) runMultiColumnarGroupedAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	sc.groups.reset()

	workers := stats.Workers
	if workers < 1 || len(snaps) <= 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].groups.reset()
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	cs, scanErr := scanWideSnapshotsParallel(snaps, workers, preds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					return p.processColumnarGroupBatchPreFiltered(sc, b, &ww.groups, sel16, filtered, &ww.hashes, &ww.aggOps)
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
	}

	numGroupCols := len(p.groupCols)
	if workers == 1 {
		sc.groups, ws[0].groups = ws[0].groups, sc.groups
	} else {
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		if totalEntries >= columnarPartMergeMinRows {
			numParts := nextPow2AtMost(workers, 16)
			partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
			parts := sc.ensureMergeParts(numParts)
			for pi := 0; pi < numParts; pi++ {
				parts[pi].reset()
			}
			wg := &sc.mergeWG
			oks := &sc.mergeOKs
			mergePart := func(pi int) bool {
				dst := &parts[pi]
				for w := 0; w < workers; w++ {
					if len(ws[w].groups.entries) == 0 {
						continue
					}
					if !dst.mergeFromPartition(&ws[w].groups, numGroupCols, p.columns, pi, partShift) {
						return false
					}
				}
				return true
			}
			for pi := 1; pi < numParts; pi++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					oks[idx] = mergePart(idx)
				}(pi)
			}
			oks[0] = mergePart(0)
			wg.Wait()
			for pi := 0; pi < numParts; pi++ {
				if !oks[pi] {
					return false, nil
				}
			}
			if err := p.materializeGroupParts(e, sc, parts); err != nil {
				return true, err
			}
			finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
			return true, nil
		}
		for w := 0; w < workers; w++ {
			if len(ws[w].groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ws[w].groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	if len(p.groupPostOrder) > 0 {
		singlePart := [1]columnarGroupTable{sc.groups}
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, singlePart[:]); err != nil {
			return true, err
		} else if handled {
			finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
			return true, nil
		}
	}

	numGroups := len(sc.groups.entries)
	if cap(sc.groupOrder) < numGroups {
		sc.groupOrder = make([]int, numGroups)
	} else {
		sc.groupOrder = sc.groupOrder[:numGroups]
	}
	for i := 0; i < numGroups; i++ {
		sc.groupOrder[i] = i
	}
	if len(p.order) > 0 && numGroups > 1 {
		cmpGroup := func(a, b int) int {
			ea := &sc.groups.entries[a]
			eb := &sc.groups.entries[b]
			for _, o := range p.order {
				ka := &sc.groups.keys[ea.keyStart+o.slot]
				kb := &sc.groups.keys[eb.keyStart+o.slot]
				if c := compareColumnarKeyVal(ka, kb, sc.groups.arena, sc.groups.arena, o.dir); c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.hasLimit && p.limit < numGroups {
			sc.groupOrder = topNFunc(sc.groupOrder, p.limit, cmpGroup)
		} else {
			slices.SortFunc(sc.groupOrder, cmpGroup)
		}
	}

	outRows := numGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	for rowOut := 0; rowOut < outRows; rowOut++ {
		entry := &sc.groups.entries[sc.groupOrder[rowOut]]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &sc.groups.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(kv, sc.groups.arena, r)
			} else {
				cell, err := finalizeColumnarAggCell(&sc.groups.aggs[entry.aggStart+ci], &e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) processColumnarGroupBatchPreFiltered(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	groups *columnarGroupTable,
	sel []uint16,
	filtered bool,
	hashes *[]uint64,
	aggOps *[]columnarAggOp,
) error {
	active := b.Rows
	if filtered {
		active = len(sel)
	}
	if active == 0 {
		return nil
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := *hashes
	if cap(h) < active {
		h = make([]uint64, active)
	} else {
		h = h[:active]
	}
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		if filtered {
			h = columnbatch.HashColumn64(col, sel, h)
		} else {
			h = columnbatch.HashColumn64(col, nil, h)
		}
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if filtered {
			row = int(sel[idx])
		}
		gIdx := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (p *plan) runMultiColumnarTopN(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	unbounded := !p.hasLimit
	k := p.limit
	if unbounded {
		k = maxUnboundedOrderRows
	} else if k == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 {
			return false, nil
		}
	}
	orderSlots := make([]int, len(p.order))
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}
	projSlots := make([]int, len(p.columns))
	for i, pc := range p.columns {
		projSlots[i] = sc.valToBatch[pc.value]
	}

	workers := stats.Workers
	if workers < 1 || len(snaps) == 0 {
		workers = 1
	} else if len(snaps) > 1 && workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].topN.reset(k, p.order, len(p.columns))
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	needEval := p.where != nil && hasUnhandled
	cs, scanErr := scanWideBlocksParallel(snaps, workers, preds, cScs,
		func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			evalNow := needEval || len(residual) > 0
			processBatch := func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
				if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
					return aerr
				}
				for _, os := range orderSlots {
					if os >= 0 && b.Cols[os].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				for _, ps := range projSlots {
					if ps >= 0 && b.Cols[ps].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				if evalNow {
					var ok bool
					sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
					if !ok {
						return errColumnarNeedFallback
					}
					filtered = true
					if len(sel16) == 0 {
						return nil
					}
				}
				active := b.Rows
				if filtered {
					active = len(sel16)
				}
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel16[idx])
					}
					if unbounded {
						if ww.topN.count >= maxUnboundedOrderRows {
							return errColumnarNeedFallback
						}
						ww.topN.pushFromBatch(b, row, orderSlots, projSlots)
					} else if ww.topN.count < k || rowBeatsHeapRoot(b, row, &ww.topN, orderSlots, 0) {
						ww.topN.pushFromBatch(b, row, orderSlots, projSlots)
					}
				}
				return nil
			}
			if hasSel && len(sel) <= sparseDecodeThreshold && !evalNow {
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, sel, projCols, &ww.cSc.opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil, false)
			}
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, blockRows, projCols, sel, hasSel, ww.sel16Buf, processBatch)
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	totalCount := 0
	for w := 0; w < workers; w++ {
		totalCount += ws[w].topN.count
	}
	if unbounded && totalCount > maxUnboundedOrderRows {
		return false, nil
	}
	h := &ws[0].topN
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		if w > 0 {
			h.mergeFrom(&ws[w].topN)
		}
	}

	outRows := len(h.slots)
	if cap(sc.groupOrder) < outRows {
		sc.groupOrder = make([]int, outRows)
	} else {
		sc.groupOrder = sc.groupOrder[:outRows]
	}
	copy(sc.groupOrder, h.slots)
	numOrder := h.numOrder
	slices.SortFunc(sc.groupOrder, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			c := compareColumnarKeyVal(&h.orderVals[baseA+i], &h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		slot := sc.groupOrder[rowOut]
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(&h.projVals[slot*numProj+ci], h.arena, r)
		}
	}
	r.RowCount = outRows
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) runMultiColumnarProjection(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	r := &e.Result
	if err := prepareResult(r, p, 0); err != nil {
		return true, err
	}
	for i := range r.Columns {
		r.Columns[i].Cells = r.Columns[i].Cells[:0]
	}
	r.RowCount = 0

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
			return true, nil
		}
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			processBatch := func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
				if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
					return aerr
				}
				if needEval {
					var ok bool
					sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &sc.pred)
					if !ok {
						return errColumnarNeedFallback
					}
					filtered = true
					if len(sel16) == 0 {
						return nil
					}
				}
				addCount := b.Rows
				if filtered {
					addCount = len(sel16)
				}
				if limit >= 0 && r.RowCount+addCount > limit {
					addCount = limit - r.RowCount
				}
				if err := r.admitResultShape(len(p.columns), r.RowCount+addCount); err != nil {
					return err
				}
				for _, pc := range p.columns {
					if pc.value < 0 {
						return errColumnarNeedFallback
					}
					slot := sc.valToBatch[pc.value]
					if slot >= 0 && b.Cols[slot].Type == columnbatch.TypeDynamic {
						return errColumnarNeedFallback
					}
				}
				for ci, pc := range p.columns {
					slot := sc.valToBatch[pc.value]
					dstCells := r.Columns[ci].Cells
					if slot < 0 {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, nullCell())
						}
						r.Columns[ci].Cells = dstCells
						continue
					}
					col := &b.Cols[slot]
					if filtered {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, columnarCellAt(col, int(sel16[k]), r))
						}
					} else {
						for k := 0; k < addCount; k++ {
							dstCells = append(dstCells, columnarCellAt(col, k, r))
						}
					}
					r.Columns[ci].Cells = dstCells
				}
				r.RowCount += addCount
				if limit >= 0 && r.RowCount >= limit {
					return errStopColumnarScan
				}
				return nil
			}
			if hasSel && len(sel) <= sparseDecodeThreshold && !needEval {
				useSel := sel
				if limit >= 0 && r.RowCount+len(useSel) > limit {
					useSel = useSel[:limit-r.RowCount]
				}
				if derr := columnbatch.DecodeSelectedRowsInto(dst, stripe, useSel, projCols, &cScs[0].opScratch); derr != nil {
					return derr
				}
				return processBatch(dst, nil, false)
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, sc.sel16Buf, processBatch)
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}
	stats.ProjectedRows = uint64(r.RowCount)
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(projCols), batches, peakRows)
	return true, nil
}

// runMultiColumnarFallback handles plans declined by the direct fast path
// (e.g., complex OR/expression GROUP BY, computed ORDER BY, UDFs, TypeDynamic).
// It STILL performs WSK1/VTT1 block skip pruning and zero-decompression WHERE
// evaluation FIRST, late-materializing only surviving rows into fallbackSeg!
func (p *plan) runMultiColumnarFallback(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	_ = hasUnhandled
	sc.fallbackSeg.Reset()
	allCols := make([]int, len(colNames))
	for i := range allCols {
		allCols[i] = i
	}
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, _ []CompressedPredicate) error {
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			cols := allCols
			if len(cols) == 0 {
				cols = nil
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), cols, sel, hasSel, sc.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					batches++
					if b.Rows > peakRows {
						peakRows = b.Rows
					}
					if !filtered {
						for row := 0; row < b.Rows; row++ {
							sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, row)
							if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
								return aerr
							}
						}
					} else {
						for _, r := range sel16 {
							sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, int(r))
							if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
								return aerr
							}
						}
					}
					return nil
				})
			return err
		})
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(allCols), batches, peakRows)
	return nil
}

// CompressedJoinAggKind identifies an aggregate computed inside CompressedDictEquiJoinInto.
type CompressedJoinAggKind uint8

const (
	JoinOutputGroupKey CompressedJoinAggKind = iota
	JoinOutputCountStar
	JoinOutputCountCol
	JoinOutputSum
	JoinOutputAvg
	JoinOutputMin
	JoinOutputMax
)

// CompressedJoinOutput describes one output column of CompressedDictEquiJoinInto.
type CompressedJoinOutput struct {
	Header string
	Kind   CompressedJoinAggKind
	Side   uint8 // 0 = fact (probe), 1 = dim (build)
	Col    int
}

// CompressedJoinOrder describes one ORDER BY term over output column indices.
type CompressedJoinOrder struct {
	OutCol int
	Desc   bool
}

// CompressedJoinSpec configures a zero-decompression inner equi-JOIN
// (fact[FactCol] = dim[DimCol]) with optional conjunctive filters, single-column
// GROUP BY, aggregates, ORDER BY, LIMIT, and OFFSET.
type CompressedJoinSpec struct {
	FactSnaps []*durable.Snapshot
	FactCol   int
	FactPreds []CompressedPredicate
	DimSnaps  []*durable.Snapshot
	DimCol    int
	DimPreds  []CompressedPredicate
	Grouped   bool
	GroupSide uint8 // 0 = fact (probe), 1 = dim (build)
	GroupCol  int
	Outputs   []CompressedJoinOutput
	Order     []CompressedJoinOrder
	HasLimit  bool
	Limit     int
	Offset    int
	Workers   int
}

func joinAggKindToQuery(k CompressedJoinAggKind) aggKind {
	switch k {
	case JoinOutputCountStar, JoinOutputCountCol:
		return aggCount
	case JoinOutputSum:
		return aggSum
	case JoinOutputAvg:
		return aggAvg
	case JoinOutputMin:
		return aggMin
	case JoinOutputMax:
		return aggMax
	default:
		return aggNone
	}
}

func accumulateJoinRowAgg(st *columnarAggState, kind CompressedJoinAggKind, col *columnbatch.Column, row int) bool {
	switch kind {
	case JoinOutputCountStar:
		st.count++
		return true
	case JoinOutputCountCol:
		if col != nil && !col.IsNull(row) {
			st.count++
		}
		return true
	}
	if col == nil || col.IsNull(row) {
		return true
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		v := col.I64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			total, ok := checkedAddInt64(st.sumI64, v)
			if !ok {
				return false
			}
			st.sumI64 = total
			st.count++
			return true
		case JoinOutputMin, JoinOutputMax:
			if !st.hasExtreme {
				st.minI64 = v
				st.maxI64 = v
				st.hasExtreme = true
			} else {
				if v < st.minI64 {
					st.minI64 = v
				}
				if v > st.maxI64 {
					st.maxI64 = v
				}
			}
			st.count++
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		v := col.F64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			st.sumF64 += v
			st.count++
			return true
		case JoinOutputMin, JoinOutputMax:
			if !st.hasExtreme {
				st.minF64 = v
				st.maxF64 = v
				st.hasExtreme = true
			} else {
				if v < st.minF64 {
					st.minF64 = v
				}
				if v > st.maxF64 {
					st.maxF64 = v
				}
			}
			st.count++
			return true
		}
	default:
		return false
	}
	return false
}

func cloneJoinKeyVal(col *columnbatch.Column, row int, arena *[]byte) (columnarGroupKeyVal, bool) {
	if col == nil || col.IsNull(row) {
		return columnarGroupKeyVal{isNull: true}, true
	}
	if col.Type == columnbatch.TypeDynamic {
		return columnarGroupKeyVal{}, false
	}
	return extractBatchKeyVal(col, row, arena), true
}

func joinKeyEqual(a, b columnarGroupKeyVal, arenaA, arenaB []byte) bool {
	if a.isNull != b.isNull {
		return false
	}
	if a.isNull {
		return true
	}
	if a.typ != b.typ {
		return false
	}
	switch a.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return a.i64 == b.i64 && a.scale == b.scale
	case columnbatch.TypeFloat64:
		if math.IsNaN(a.f64) && math.IsNaN(b.f64) {
			return true
		}
		return a.f64 == b.f64
	case columnbatch.TypeBool:
		return a.bval == b.bval
	case columnbatch.TypeBytes:
		return bytes.Equal(arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen])
	default:
		return false
	}
}

func hashJoinKeyVal(kv columnarGroupKeyVal, arena []byte) uint64 {
	if kv.isNull {
		return 0x9e3779b97f4a7c15
	}
	switch kv.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return columnbatch.CanonicalHash64Int64(kv.i64)
	case columnbatch.TypeFloat64:
		f := kv.f64
		if f == 0 {
			f = 0
		}
		return columnbatch.CanonicalHash64Int64(int64(math.Float64bits(f)))
	case columnbatch.TypeBool:
		if kv.bval {
			return columnbatch.CanonicalHash64Int64(2)
		}
		return columnbatch.CanonicalHash64Int64(1)
	case columnbatch.TypeBytes:
		return columnbatch.CanonicalHash64(arena[kv.strOff : kv.strOff+kv.strLen])
	default:
		return 0
	}
}

func compareResultCells(a, b Cell, desc bool) int {
	// SQL default ordering: NULLs sort LAST for ASC, FIRST for DESC.
	aNull := a.kind == TypeNull
	bNull := b.kind == TypeNull
	if aNull || bNull {
		if aNull == bNull {
			return 0
		}
		if desc {
			if aNull {
				return -1
			}
			return 1
		}
		if aNull {
			return 1
		}
		return -1
	}
	c := 0
	switch a.kind {
	case TypeNumber:
		if b.kind == TypeNumber {
			aInt := a.flag&cellInteger != 0
			bInt := b.flag&cellInteger != 0
			if aInt && bInt {
				ai, bi := int64(a.word), int64(b.word)
				if ai < bi {
					c = -1
				} else if ai > bi {
					c = 1
				}
			} else {
				af := math.Float64frombits(a.word)
				if aInt {
					af = float64(int64(a.word))
				}
				bf := math.Float64frombits(b.word)
				if bInt {
					bf = float64(int64(b.word))
				}
				if af < bf {
					c = -1
				} else if af > bf {
					c = 1
				}
			}
		}
	case TypeBool:
		ab := a.flag&cellTrue != 0
		bb := b.flag&cellTrue != 0
		if ab != bb {
			if !ab {
				c = -1
			} else {
				c = 1
			}
		}
	case TypeString:
		c = cmp.Compare(a.text, b.text)
	}
	if desc {
		return -c
	}
	return c
}

// CompressedDictEquiJoinInto executes a zero-decompression inner equi-JOIN
// between fact (probe) and dim (build) wide columnar snapshots using
// BuildEncodedDictCodeMap + JoinEncodedDictStripes (all 9 combinations of
// EncDict/EncRLE/EncConst), writing the resulting rows directly into e.Result
// and returning a Cursor.
//
// Returns (cursor, true, nil) when handled, or (Cursor{}, false, nil) when any
// stripe, column type, residual predicate, or overflow requires fallback to the
// general SQL join executor.
func CompressedDictEquiJoinInto(e *Exec, spec CompressedJoinSpec) (Cursor, bool, error) {
	if e == nil {
		return Cursor{}, false, errors.New("query: CompressedDictEquiJoinInto requires non-nil Exec")
	}
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.clearColumnarGroupOrdered()
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}

	nOut := len(spec.Outputs)
	if nOut == 0 {
		return Cursor{}, false, nil
	}

	// Determine whether this is an aggregated query (single-row or GROUP BY).
	isAgg := spec.Grouped
	if !isAgg {
		for i := range spec.Outputs {
			if spec.Outputs[i].Kind != JoinOutputGroupKey {
				isAgg = true
				break
			}
		}
	}

	// Build deduplicated decode column lists for dim and fact sides without map allocs.
	jcs := &sc.cSc.join
	dimCols := jcs.dimCols[:0]
	factCols := jcs.factCols[:0]
	if spec.Grouped {
		if spec.GroupSide == 1 {
			addJoinCol(&dimCols, spec.GroupCol)
		} else {
			addJoinCol(&factCols, spec.GroupCol)
		}
	}
	for i := range spec.Outputs {
		o := &spec.Outputs[i]
		if o.Kind == JoinOutputCountStar {
			continue
		}
		if o.Side == 1 {
			addJoinCol(&dimCols, o.Col)
		} else {
			addJoinCol(&factCols, o.Col)
		}
	}
	for i := range spec.DimPreds {
		addJoinCol(&dimCols, spec.DimPreds[i].Col)
	}
	// Remember how many fact columns are needed for outputs/group-key alone;
	// fact predicate columns are only decoded when a block has residual preds!
	factOutCount := len(factCols)
	for i := range spec.FactPreds {
		addJoinCol(&factCols, spec.FactPreds[i].Col)
	}
	jcs.dimCols = dimCols
	jcs.factCols = factCols
	factOutCols := factCols[:factOutCount]

	// Materialize dim stripes (and decode ONLY needed dim columns once per block),
	// reusing coordinator scratch buffers across queries.
	dimBlocks := jcs.dimBlocks[:0]
	jcs.dimArena = jcs.dimArena[:0]
	jcs.dimSelMap = jcs.dimSelMap[:0]
	dimDeclined := false
	jcs.dimDecoded = jcs.dimDecoded[:0]
	jcs.dimJoinCols = jcs.dimJoinCols[:0]
	releaseDimBlocks := func() {
		for _, b := range jcs.dimDecoded {
			columnbatch.PutBatch(b)
		}
		clear(jcs.dimDecoded)
		jcs.dimDecoded = jcs.dimDecoded[:0]
		for _, b := range jcs.dimJoinCols {
			columnbatch.PutBatch(b)
		}
		clear(jcs.dimJoinCols)
		jcs.dimJoinCols = jcs.dimJoinCols[:0]
		jcs.dimBlocks = dimBlocks[:0]
	}

	for _, ds := range spec.DimSnaps {
		if ds == nil || ds.Len() == 0 {
			continue
		}
		err := ds.ScanColumnarRawStripesInto(&jcs.dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			if skip, _ := canSkipBlock(v.SkipMeta(), spec.DimPreds); skip {
				return nil
			}
			s, merr := v.MaterializeStripeInto(jcs.dimStripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				jcs.dimStripeBuf = s
			}
			var (
				sel      []uint32
				hasSel   bool
				residual []CompressedPredicate
			)
			if len(spec.DimPreds) > 0 {
				sel, hasSel, residual, merr = evalCompressedPreds(s, v.Rows(), spec.DimPreds, &sc.cSc)
				if merr != nil {
					return merr
				}
				if hasSel && len(sel) == 0 {
					return nil
				}
			}
			stripeOff := len(jcs.dimArena)
			jcs.dimArena = append(jcs.dimArena, s...)
			stripeSlice := jcs.dimArena[stripeOff:]
			db := joinDimBlock{
				stripeOff: stripeOff,
				stripeLen: len(s),
				rows:      v.Rows(),
				hasSel:    hasSel,
			}
			if hasSel {
				selOff := len(jcs.dimSelMap)
				need := selOff + v.Rows()
				if cap(jcs.dimSelMap) < need {
					grown := make([]bool, need, max(cap(jcs.dimSelMap)*2, need))
					copy(grown, jcs.dimSelMap)
					jcs.dimSelMap = grown
				} else {
					jcs.dimSelMap = jcs.dimSelMap[:need]
					clear(jcs.dimSelMap[selOff:need])
				}
				sm := jcs.dimSelMap[selOff:need]
				for _, r := range sel {
					if int(r) < len(sm) {
						sm[r] = true
					}
				}
				db.selOff = selOff
				db.selLen = v.Rows()
			}
			db.decodedOff = uint32(len(jcs.dimDecoded))
			if len(dimCols) > 0 {
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(b, stripeSlice, start, cr, dimCols, &sc.cSc.opScratch); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					jcs.dimDecoded = append(jcs.dimDecoded, b)
				}
			}
			db.decodedLen = uint32(len(jcs.dimDecoded)) - db.decodedOff
			if len(residual) > 0 {
				if db.selLen == 0 {
					db.hasSel = true
					selOff := len(jcs.dimSelMap)
					need := selOff + v.Rows()
					if cap(jcs.dimSelMap) < need {
						grown := make([]bool, need, max(cap(jcs.dimSelMap)*2, need))
						copy(grown, jcs.dimSelMap)
						jcs.dimSelMap = grown
					} else {
						jcs.dimSelMap = jcs.dimSelMap[:need]
					}
					sm := jcs.dimSelMap[selOff:need]
					for r := range sm {
						sm[r] = true
					}
					db.selOff = selOff
					db.selLen = v.Rows()
				}
				sm := jcs.dimSelMap[db.selOff : db.selOff+db.selLen]
				anyDim := false
				for r := 0; r < v.Rows(); r++ {
					if !sm[r] {
						continue
					}
					b := jcs.dimDecoded[int(db.decodedOff)+r/columnbatch.MaxBatchRows]
					lr := r % columnbatch.MaxBatchRows
					if evalResidualRow(b, lr, dimCols, residual) {
						anyDim = true
					} else {
						sm[r] = false
					}
				}
				if !anyDim {
					tail := jcs.dimDecoded[db.decodedOff:]
					for _, b := range tail {
						columnbatch.PutBatch(b)
					}
					clear(tail)
					jcs.dimDecoded = jcs.dimDecoded[:db.decodedOff]
					return nil
				}
			}
			// If dim join column is not already in dimCols and block is small,
			// decode join col once so unique-PK/name dimensions (encoded as EncPlain/EncFSST)
			// can still probe compressed fact EncDict/EncRLE/EncConst stripes with zero
			// fact string decompression.
			db.joinOff = uint32(len(jcs.dimJoinCols))
			if joinColPos(dimCols, spec.DimCol) < 0 && v.Rows() <= 256 {
				jcs.singleColIdx[0] = spec.DimCol
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(b, stripeSlice, start, cr, jcs.singleColIdx[:], &sc.cSc.opScratch); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					jcs.dimJoinCols = append(jcs.dimJoinCols, b)
				}
			}
			db.joinLen = uint32(len(jcs.dimJoinCols)) - db.joinOff
			dimBlocks = append(dimBlocks, db)
			return nil
		})
		if errors.Is(err, errColumnarNeedFallback) || dimDeclined {
			releaseDimBlocks()
			return Cursor{}, false, nil
		}
		if err != nil {
			releaseDimBlocks()
			return Cursor{}, true, err
		}
	}
	defer releaseDimBlocks()

	// Empty dim => zero inner-join rows (single-row agg emits 1 row of COUNT=0 / NULL).
	if len(dimBlocks) == 0 {
		return finalizeEmptyJoinResult(e, sc, spec, isAgg)
	}

	dimValCol := func(db *joinDimBlock, colIdx int, row int) (*columnbatch.Column, int) {
		slot := joinColPos(dimCols, colIdx)
		chunk := row / columnbatch.MaxBatchRows
		local := row % columnbatch.MaxBatchRows
		return &jcs.dimDecoded[int(db.decodedOff)+chunk].Cols[slot], local
	}
	dimRowAllowed := func(db *joinDimBlock, br uint32) bool {
		if !db.hasSel {
			return true
		}
		if int(br) >= db.selLen {
			return false
		}
		return jcs.dimSelMap[db.selOff+int(br)]
	}
	dimStripeOf := func(db *joinDimBlock) []byte {
		return jcs.dimArena[db.stripeOff : db.stripeOff+db.stripeLen]
	}

	workers := spec.Workers
	if workers < 1 || len(spec.FactSnaps) == 0 {
		workers = 1
	} else if len(spec.FactSnaps) > 1 && workers > len(spec.FactSnaps) {
		workers = len(spec.FactSnaps)
	}

	// Reuse persistent per-worker CompressedExecScratch across queries!
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		jw := &cScs[w].join
		jw.pairs = 0
		jw.declined = false
		jw.arena = jw.arena[:0]
		jw.projVals = jw.projVals[:0]
		jw.groups = jw.groups[:0]
		jw.groupAggs = jw.groupAggs[:0]
		if len(jw.groupTab) > 0 {
			clear(jw.groupTab)
		}
		if isAgg {
			if cap(jw.single) < nOut {
				jw.single = make([]columnarAggState, nOut)
			} else {
				jw.single = jw.single[:nOut]
			}
			for i := range spec.Outputs {
				jw.single[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
			}
		}
	}

	// Precompute if we need to materialize ANY fact columns.
	isCountOnly := isAgg && !spec.Grouped
	if isCountOnly {
		for i := range spec.Outputs {
			if spec.Outputs[i].Kind != JoinOutputCountStar {
				isCountOnly = false
				break
			}
		}
	}
	dimJoinSlot := joinColPos(dimCols, spec.DimCol)

	cs, scanErr := scanWideBlocksParallel(spec.FactSnaps, workers, spec.FactPreds, cScs,
		func(wIdx int, blockRows int, factStripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			wSc := cScs[wIdx]
			jw := &wSc.join
			hasResidual := len(residual) > 0
			blockCountOnly := isCountOnly && !hasResidual
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}

			// Reuse per-worker matched pair slices across blocks and queries.
			matched := jw.matched[:0]
			matchedDim := jw.matchedDim[:0]
			emitPair := func(di int, br, pr uint32) {
				if blockCountOnly {
					for ci := range spec.Outputs {
						jw.single[ci].count++
					}
					jw.pairs++
					return
				}
				matched = append(matched, columnbatch.JoinPair{BuildRow: br, ProbeRow: pr})
				matchedDim = append(matchedDim, uint32(di))
				if !hasResidual {
					jw.pairs++
				}
			}
			for di := range dimBlocks {
				db := &dimBlocks[di]
				dStripe := dimStripeOf(db)
				ok, merr := columnbatch.BuildEncodedDictCodeMap(
					dStripe, spec.DimCol, factStripe, spec.FactCol,
					&wSc.codeMap, &wSc.opScratch,
				)
				if merr != nil {
					return merr
				}
				if ok {
					var (
						pairs []columnbatch.JoinPair
						jok   bool
						jerr  error
					)
					if hasSel {
						// Fused pre-filtered probe: intersect EncRLE runs directly
						// with sel in O(runs + |sel|) and skip full-block expansion!
						pairs, jok, jerr = columnbatch.ProbeEncodedDictSelected(
							dStripe, spec.DimCol, factStripe, spec.FactCol,
							sel, &wSc.codeMap, wSc.joinPairs, &wSc.opScratch,
						)
						if jerr != nil {
							return jerr
						}
						if !jok {
							jw.declined = true
							return errColumnarNeedFallback
						}
						wSc.joinPairs = pairs
						for i := range pairs {
							br := pairs[i].BuildRow
							if !dimRowAllowed(db, br) {
								continue
							}
							emitPair(di, br, pairs[i].ProbeRow)
						}
						continue
					}
					pairs, jok, jerr = columnbatch.JoinEncodedDictStripes(
						dStripe, spec.DimCol, factStripe, spec.FactCol,
						columnbatch.JoinInner, &wSc.codeMap, wSc.joinPairs, &wSc.opScratch,
					)
					if jerr != nil {
						return jerr
					}
					if !jok {
						jw.declined = true
						return errColumnarNeedFallback
					}
					wSc.joinPairs = pairs
					for i := range pairs {
						br := pairs[i].BuildRow
						if !dimRowAllowed(db, br) {
							continue
						}
						emitPair(di, br, pairs[i].ProbeRow)
					}
					continue
				}

				// Star-schema fast path: probe all allowed dim rows in ONE pass
				// (1 CRC32C check, 1 dict/RLE meta parse, two-pointer EncRLE x sel,
				// output strictly sorted by ProbeRow — zero per-dim-row rescans!).
				if db.rows > 256 {
					jw.declined = true
					return errColumnarNeedFallback
				}
				if dimJoinSlot < 0 && db.joinLen == 0 {
					jw.declined = true
					return errColumnarNeedFallback
				}
				dimBuildRows := jw.dimBuildRows[:0]
				dimKeysBytes := jw.dimKeysBytes[:0]
				dimKeysI64 := jw.dimKeysI64[:0]
				var keyType columnbatch.ColType
				for br := 0; br < db.rows; br++ {
					if !dimRowAllowed(db, uint32(br)) {
						continue
					}
					var dc *columnbatch.Column
					var dl int
					if dimJoinSlot >= 0 {
						dc = &jcs.dimDecoded[int(db.decodedOff)+br/columnbatch.MaxBatchRows].Cols[dimJoinSlot]
						dl = br % columnbatch.MaxBatchRows
					} else {
						dc = &jcs.dimJoinCols[int(db.joinOff)+br/columnbatch.MaxBatchRows].Cols[0]
						dl = br % columnbatch.MaxBatchRows
					}
					if dc.IsNull(dl) {
						continue
					}
					keyType = dc.Type
					switch dc.Type {
					case columnbatch.TypeBytes:
						dimKeysBytes = append(dimKeysBytes, dc.Bytes(dl))
						dimBuildRows = append(dimBuildRows, uint32(br))
					case columnbatch.TypeInt64, columnbatch.TypeDecimal:
						dimKeysI64 = append(dimKeysI64, dc.I64[dl])
						dimBuildRows = append(dimBuildRows, uint32(br))
					default:
						jw.declined = true
						return errColumnarNeedFallback
					}
				}
				jw.dimBuildRows = dimBuildRows
				jw.dimKeysBytes = dimKeysBytes
				jw.dimKeysI64 = dimKeysI64
				if len(dimBuildRows) == 0 {
					continue
				}
				var (
					pairs   []columnbatch.JoinPair
					handled bool
					ferr    error
				)
				if keyType == columnbatch.TypeBytes {
					pairs, handled, ferr = columnbatch.JoinSmallDimBytesToEncodedFact(
						factStripe, spec.FactCol, dimKeysBytes, dimBuildRows, sel, hasSel, wSc.joinPairs, &wSc.opScratch,
					)
				} else {
					pairs, handled, ferr = columnbatch.JoinSmallDimInt64ToEncodedFact(
						factStripe, spec.FactCol, dimKeysI64, dimBuildRows, sel, hasSel, wSc.joinPairs, &wSc.opScratch,
					)
				}
				if ferr != nil {
					return ferr
				}
				if !handled {
					jw.declined = true
					return errColumnarNeedFallback
				}
				wSc.joinPairs = pairs
				if blockCountOnly {
					cnt := int64(len(pairs))
					for ci := range spec.Outputs {
						jw.single[ci].count += cnt
					}
					jw.pairs += uint64(cnt)
					continue
				}
				for i := range pairs {
					matched = append(matched, pairs[i])
					matchedDim = append(matchedDim, uint32(di))
				}
				if !hasResidual {
					jw.pairs += uint64(len(pairs))
				}
			}
			jw.matched = matched
			jw.matchedDim = matchedDim
			if blockCountOnly || len(matched) == 0 {
				return nil
			}

			// Sort matched pairs by ProbeRow only if out of order, reusing worker buffers.
			decodeFactCols := factOutCols
			if hasResidual {
				decodeFactCols = factCols
			}
			if len(matched) > 1 && len(decodeFactCols) > 0 {
				sorted := true
				for i := 1; i < len(matched); i++ {
					if matched[i].ProbeRow < matched[i-1].ProbeRow {
						sorted = false
						break
					}
				}
				if !sorted {
					nM := len(matched)
					if cap(jw.sortIdx) < nM {
						jw.sortIdx = make([]int, nM)
					} else {
						jw.sortIdx = jw.sortIdx[:nM]
					}
					for i := 0; i < nM; i++ {
						jw.sortIdx[i] = i
					}
					idx := jw.sortIdx
					slices.SortFunc(idx, func(a, b int) int {
						return cmp.Compare(matched[a].ProbeRow, matched[b].ProbeRow)
					})
					if cap(jw.sortMatched) < nM {
						jw.sortMatched = make([]columnbatch.JoinPair, nM)
						jw.sortDim = make([]uint32, nM)
					} else {
						jw.sortMatched = jw.sortMatched[:nM]
						jw.sortDim = jw.sortDim[:nM]
					}
					for i, orig := range idx {
						jw.sortMatched[i] = matched[orig]
						jw.sortDim[i] = matchedDim[orig]
					}
					copy(matched, jw.sortMatched)
					copy(matchedDim, jw.sortDim)
				}
			}

			// Sparse decode optimization: when no residual preds and <=25% of rows
			// matched (e.g. status >= 500 -> ~3%), decode ONLY the matched fact rows
			// (avoiding full-block EncALP float64 conversion & chunk inflation!).
			var factBatch *columnbatch.Batch
			useSparse := !hasResidual && len(decodeFactCols) > 0 && len(matched)*4 <= blockRows
			var probeSel []uint32
			probeIdx := 0
			if useSparse {
				probeSel = jw.probeSel[:0]
				var prev uint32
				for i := range matched {
					pr := matched[i].ProbeRow
					if i == 0 || pr != prev {
						probeSel = append(probeSel, pr)
						prev = pr
					}
				}
				jw.probeSel = probeSel
				factBatch = wSc.ensureDecodeBatch()
				if derr := columnbatch.DecodeSelectedRowsInto(factBatch, factStripe, probeSel, decodeFactCols, &wSc.opScratch); derr != nil {
					return derr
				}
			}
			curChunkStart := -1
			ensureFactChunk := func(probeRow int) (int, error) {
				chunkStart := (probeRow / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
				if chunkStart != curChunkStart {
					chunkRows := min(columnbatch.MaxBatchRows, blockRows-chunkStart)
					factBatch = wSc.ensureDecodeBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(factBatch, factStripe, chunkStart, chunkRows, decodeFactCols, &wSc.opScratch); derr != nil {
						return 0, derr
					}
					curChunkStart = chunkStart
				}
				return probeRow - curChunkStart, nil
			}
			factValCol := func(colIdx int, probeRow int) (*columnbatch.Column, int, error) {
				if useSparse {
					prU32 := uint32(probeRow)
					for probeIdx < len(probeSel) && probeSel[probeIdx] < prU32 {
						probeIdx++
					}
					return &factBatch.Cols[joinColPos(decodeFactCols, colIdx)], probeIdx, nil
				}
				local, derr := ensureFactChunk(probeRow)
				if derr != nil {
					return nil, 0, derr
				}
				return &factBatch.Cols[joinColPos(decodeFactCols, colIdx)], local, nil
			}

			for i := range matched {
				pair := matched[i]
				db := &dimBlocks[matchedDim[i]]
				pr := int(pair.ProbeRow)
				br := int(pair.BuildRow)

				if hasResidual {
					local, derr := ensureFactChunk(pr)
					if derr != nil {
						return derr
					}
					if !evalResidualRow(factBatch, local, factCols, residual) {
						continue
					}
					jw.pairs++
				}

				if !isAgg {
					base := len(jw.projVals)
					need := base + nOut
					if cap(jw.projVals) < need {
						grown := make([]columnarGroupKeyVal, need, max(cap(jw.projVals)*2, need))
						copy(grown, jw.projVals)
						jw.projVals = grown
					} else {
						jw.projVals = jw.projVals[:need]
					}
					rowVals := jw.projVals[base:need]
					for ci := range spec.Outputs {
						o := &spec.Outputs[ci]
						var col *columnbatch.Column
						var local int
						var derr error
						if o.Side == 1 {
							col, local = dimValCol(db, o.Col, br)
						} else {
							col, local, derr = factValCol(o.Col, pr)
							if derr != nil {
								return derr
							}
						}
						kv, ok := cloneJoinKeyVal(col, local, &jw.arena)
						if !ok {
							jw.declined = true
							return errColumnarNeedFallback
						}
						rowVals[ci] = kv
					}
					continue
				}

				var aggs []columnarAggState
				if spec.Grouped {
					var gCol *columnbatch.Column
					var gLocal int
					var derr error
					if spec.GroupSide == 1 {
						gCol, gLocal = dimValCol(db, spec.GroupCol, br)
					} else {
						gCol, gLocal, derr = factValCol(spec.GroupCol, pr)
						if derr != nil {
							return derr
						}
					}
					kv, ok := cloneJoinKeyVal(gCol, gLocal, &jw.arena)
					if !ok {
						jw.declined = true
						return errColumnarNeedFallback
					}
					h := hashJoinKeyVal(kv, jw.arena)
					gIdx, _ := joinFindOrInsertGroup(&jw.groups, &jw.groupAggs, &jw.groupTab, jw.arena, kv, h, spec.Outputs)
					aggs = jw.groupAggs[jw.groups[gIdx].aggStart:]
				} else {
					aggs = jw.single
				}

				for ci := range spec.Outputs {
					o := &spec.Outputs[ci]
					if o.Kind == JoinOutputGroupKey {
						continue
					}
					if o.Kind == JoinOutputCountStar {
						aggs[ci].count++
						continue
					}
					var col *columnbatch.Column
					var local int
					var derr error
					if o.Side == 1 {
						col, local = dimValCol(db, o.Col, br)
					} else {
						col, local, derr = factValCol(o.Col, pr)
						if derr != nil {
							return derr
						}
					}
					if !accumulateJoinRowAgg(&aggs[ci], o.Kind, col, local) {
						jw.declined = true
						return errColumnarNeedFallback
					}
				}
			}
			return nil
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return Cursor{}, false, nil
	}
	if scanErr != nil {
		return Cursor{}, true, scanErr
	}

	// Merge worker states into final output rows.
	var totalPairs uint64
	for w := 0; w < workers; w++ {
		jw := &cScs[w].join
		if jw.declined {
			return Cursor{}, false, nil
		}
		totalPairs += jw.pairs
	}

	r := &e.Result
	if cap(jcs.headers) < nOut {
		jcs.headers = make([]string, nOut)
	} else {
		jcs.headers = jcs.headers[:nOut]
	}
	headers := jcs.headers
	for i := range spec.Outputs {
		headers[i] = spec.Outputs[i].Header
	}
	var rows [][]Cell
	if !isAgg {
		totalRows := 0
		for w := 0; w < workers; w++ {
			totalRows += len(cScs[w].join.projVals) / nOut
		}
		if cap(jcs.rowCells) < totalRows*nOut {
			jcs.rowCells = make([]Cell, totalRows*nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:totalRows*nOut]
		}
		if cap(jcs.rowSlices) < totalRows {
			jcs.rowSlices = make([][]Cell, totalRows)
		} else {
			jcs.rowSlices = jcs.rowSlices[:totalRows]
		}
		outIdx := 0
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for base := 0; base < len(jw.projVals); base += nOut {
				row := jcs.rowCells[outIdx*nOut : (outIdx+1)*nOut]
				for ci := 0; ci < nOut; ci++ {
					row[ci] = columnarGroupKeyCell(&jw.projVals[base+ci], jw.arena, r)
				}
				jcs.rowSlices[outIdx] = row
				outIdx++
			}
		}
		rows = jcs.rowSlices[:outIdx]
	} else if !spec.Grouped {
		if cap(jcs.mergedAggs) < nOut {
			jcs.mergedAggs = make([]columnarAggState, nOut)
		} else {
			jcs.mergedAggs = jcs.mergedAggs[:nOut]
		}
		merged := jcs.mergedAggs
		for i := range spec.Outputs {
			merged[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
		}
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for i := range spec.Outputs {
				if !mergeColumnarAggState(&merged[i], &jw.single[i]) {
					return Cursor{}, false, nil
				}
			}
		}
		if cap(jcs.rowCells) < nOut {
			jcs.rowCells = make([]Cell, nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:nOut]
		}
		if cap(jcs.rowSlices) < 1 {
			jcs.rowSlices = make([][]Cell, 1)
		} else {
			jcs.rowSlices = jcs.rowSlices[:1]
		}
		row := jcs.rowCells[:nOut]
		for i := range spec.Outputs {
			cell, err := finalizeColumnarAggCell(&merged[i], &e.Workspace, r)
			if err != nil {
				return Cursor{}, true, err
			}
			row[i] = cell
		}
		jcs.rowSlices[0] = row
		rows = jcs.rowSlices[:1]
	} else {
		jcs.mergedGroups = jcs.mergedGroups[:0]
		jcs.mergedAggs = jcs.mergedAggs[:0]
		jcs.mergedArena = jcs.mergedArena[:0]
		if len(jcs.mergedTab) > 0 {
			clear(jcs.mergedTab)
		}
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for gi := range jw.groups {
				ge := &jw.groups[gi]
				kv := ge.key
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					off := len(jcs.mergedArena)
					jcs.mergedArena = append(jcs.mergedArena, jw.arena[kv.strOff:kv.strOff+kv.strLen]...)
					kv.strOff = off
				}
				h := hashJoinKeyVal(kv, jcs.mergedArena)
				found, inserted := joinFindOrInsertGroup(
					&jcs.mergedGroups, &jcs.mergedAggs, &jcs.mergedTab,
					jcs.mergedArena, kv, h, spec.Outputs,
				)
				dstAggs := jcs.mergedAggs[jcs.mergedGroups[found].aggStart:]
				srcAggs := jw.groupAggs[ge.aggStart : ge.aggStart+nOut]
				if inserted {
					copy(dstAggs, srcAggs)
				} else {
					for i := range spec.Outputs {
						if spec.Outputs[i].Kind == JoinOutputGroupKey {
							continue
						}
						if !mergeColumnarAggState(&dstAggs[i], &srcAggs[i]) {
							return Cursor{}, false, nil
						}
					}
				}
			}
		}
		nG := len(jcs.mergedGroups)
		if cap(jcs.rowCells) < nG*nOut {
			jcs.rowCells = make([]Cell, nG*nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:nG*nOut]
		}
		if cap(jcs.rowSlices) < nG {
			jcs.rowSlices = make([][]Cell, nG)
		} else {
			jcs.rowSlices = jcs.rowSlices[:nG]
		}
		for gi := 0; gi < nG; gi++ {
			ge := &jcs.mergedGroups[gi]
			row := jcs.rowCells[gi*nOut : (gi+1)*nOut]
			srcAggs := jcs.mergedAggs[ge.aggStart:]
			for i := range spec.Outputs {
				if spec.Outputs[i].Kind == JoinOutputGroupKey {
					row[i] = columnarGroupKeyCell(&ge.key, jcs.mergedArena, r)
				} else {
					cell, err := finalizeColumnarAggCell(&srcAggs[i], &e.Workspace, r)
					if err != nil {
						return Cursor{}, true, err
					}
					row[i] = cell
				}
			}
			jcs.rowSlices[gi] = row
		}
		rows = jcs.rowSlices[:nG]
	}

	// Apply ORDER BY, OFFSET, LIMIT.
	if len(spec.Order) > 0 && len(rows) > 1 {
		slices.SortFunc(rows, func(a, b []Cell) int {
			for _, ord := range spec.Order {
				if ord.OutCol < 0 || ord.OutCol >= nOut {
					continue
				}
				if c := compareResultCells(a[ord.OutCol], b[ord.OutCol], ord.Desc); c != 0 {
					return c
				}
			}
			return 0
		})
	}
	if spec.Offset > 0 {
		if spec.Offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[spec.Offset:]
		}
	}
	if spec.HasLimit && spec.Limit >= 0 && spec.Limit < len(rows) {
		rows = rows[:spec.Limit]
	}

	// Populate e.Result.
	if cap(r.Columns) < nOut {
		r.Columns = make([]ResultColumn, nOut)
	} else {
		r.Columns = r.Columns[:nOut]
	}
	for ci := 0; ci < nOut; ci++ {
		r.Columns[ci].Header = headers[ci]
		if cap(r.Columns[ci].Cells) < len(rows) {
			r.Columns[ci].Cells = make([]Cell, len(rows))
		} else {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:len(rows)]
		}
		for ri := range rows {
			r.Columns[ci].Cells[ri] = rows[ri][ci]
		}
	}
	r.RowCount = len(rows)

	sc.compressedStats = cs
	e.Stats = ExecStats{
		Workers:            workers,
		RowsTotal:          cs.RowsTotal,
		RowsScanned:        cs.RowsScanned,
		DataSkippedStripes: uint64(cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1),
		DataSkippedRows:    cs.RowsSkipped,
		ColumnarScan:       true,
		JoinPairs:          totalPairs,
		JoinBuilds:         len(dimBlocks),
		JoinProbes:         cs.RowsScanned,
	}
	cur, err := NewResultCursor(r)
	return cur, true, err
}

// constPositive * (col / constPositive), and col / constPositive over a single
// top-level integer column path. Uses exact SQL truncation-toward-zero semantics.
// matchTimeBucketExpr recognizes (col / constPositive) * constPositive,
// constPositive * (col / constPositive), and col / constPositive over a single
// top-level integer column path. Uses exact SQL truncation-toward-zero semantics.
func matchTimeBucketExpr(expr *sqlast.ScalarExpr) (colName string, width int64, multiplyBack bool, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarBinary {
		return "", 0, false, false
	}
	parsePosInt := func(e *sqlast.ScalarExpr) (int64, bool) {
		if e == nil || e.Kind != sqlast.ScalarLiteral || e.Value.Kind != sqlast.OperandNumber {
			return 0, false
		}
		v, err := strconv.ParseInt(e.Value.Text, 10, 64)
		if err != nil || v <= 0 {
			return 0, false
		}
		return v, true
	}
	parseDiv := func(e *sqlast.ScalarExpr) (string, int64, bool) {
		if e == nil || e.Kind != sqlast.ScalarBinary || e.Op != sqlast.ScalarDivide {
			return "", 0, false
		}
		if e.Left == nil || e.Left.Kind != sqlast.ScalarPath || e.Left.Path == nil || len(e.Left.Path.Segments) != 1 {
			return "", 0, false
		}
		if e.Left.Path.Segments[0].Key == "" {
			return "", 0, false
		}
		w, wok := parsePosInt(e.Right)
		if !wok {
			return "", 0, false
		}
		return e.Left.Path.Segments[0].Key, w, true
	}
	if expr.Op == sqlast.ScalarDivide {
		cn, w, ok := parseDiv(expr)
		return cn, w, false, ok
	}
	if expr.Op == sqlast.ScalarMultiply {
		if mw, mok := parsePosInt(expr.Right); mok {
			if cn, dw, dok := parseDiv(expr.Left); dok && dw == mw {
				return cn, dw, true, true
			}
		}
		if mw, mok := parsePosInt(expr.Left); mok {
			if cn, dw, dok := parseDiv(expr.Right); dok && dw == mw {
				return cn, dw, true, true
			}
		}
	}
	return "", 0, false, false
}

// compressedNumber reads a number as an integer if it is one.
func compressedNumber(text string) (isInt bool, iv int64, fv float64, ok bool) {
	if v, err := strconv.ParseInt(text, 10, 64); err == nil {
		return true, v, float64(v), true
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(f) {
		return false, 0, 0, false
	}
	return false, 0, f, true
}

// extractASTCompressedPreds extracts conjunctive (AND) filter predicates from a
// SQL AST WHERE clause into CompressedPredicate descriptors.
func extractASTCompressedPreds(
	dst []CompressedPredicate,
	where *sqlast.Expr,
	schema *ColumnarSchema,
	args []any,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
	if where == nil {
		return preds, false, false
	}
	if schema == nil {
		return preds, true, false
	}
	resolveNum := func(op sqlast.Operand) (isInt bool, iv int64, fv float64, ok bool) {
		switch op.Kind {
		case sqlast.OperandNumber:
			return compressedNumber(op.Text)
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return false, 0, 0, false
			}
			switch v := args[op.Ordinal].(type) {
			case int:
				return true, int64(v), float64(v), true
			case int64:
				return true, v, float64(v), true
			case int32:
				return true, int64(v), float64(v), true
			case float64:
				if math.IsNaN(v) {
					return false, 0, 0, false
				}
				return false, 0, v, true
			case Number:
				return compressedNumber(string(v))
			case *Number:
				if v != nil {
					return compressedNumber(string(*v))
				}
			case *int64:
				if v != nil {
					return true, *v, float64(*v), true
				}
			}
		}
		return false, 0, 0, false
	}
	resolveStr := func(op sqlast.Operand) (string, bool) {
		switch op.Kind {
		case sqlast.OperandString:
			return op.Text, true
		case sqlast.OperandParam:
			if op.Ordinal < 0 || op.Ordinal >= len(args) {
				return "", false
			}
			switch v := args[op.Ordinal].(type) {
			case string:
				return v, true
			case *string:
				if v != nil {
					return *v, true
				}
			}
		}
		return "", false
	}
	colIdx := func(p *sqlast.PathExpr) (int, columnbatch.ColType, bool) {
		if p == nil || len(p.Segments) != 1 || p.Segments[0].Key == "" {
			return -1, columnbatch.TypeDynamic, false
		}
		ci := schema.IndexOf(p.Segments[0].Key)
		if ci < 0 {
			return -1, columnbatch.TypeDynamic, false
		}
		return ci, schema.TypeAt(ci), true
	}

	var walk func(e *sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil || alwaysFalse {
			return
		}
		if e.Negated && e.Kind != sqlast.ExprAnd {
			hasUnhandled = true
			return
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			if e.Negated {
				hasUnhandled = true
				return
			}
			for _, kid := range e.Kids {
				walk(kid)
			}
		case sqlast.ExprCompare:
			if e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Agg != sqlast.AggNone {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok || e.Op == sqlast.OpNe {
				hasUnhandled = true
				return
			}
			if isInt, iv, fv, nok := resolveNum(e.Value); nok {
				if ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal {
					if !isInt {
						hasUnhandled = true
						return
					}
					switch e.Op {
					case sqlast.OpEq:
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: iv, HiI64: iv, HasLo: true, HasHi: true})
					case sqlast.OpGe:
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: iv, HasLo: true})
					case sqlast.OpGt:
						if iv == math.MaxInt64 {
							alwaysFalse = true
							return
						}
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: iv + 1, HasLo: true})
					case sqlast.OpLe:
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: iv, HasHi: true})
					case sqlast.OpLt:
						if iv == math.MinInt64 {
							alwaysFalse = true
							return
						}
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: iv - 1, HasHi: true})
					default:
						hasUnhandled = true
					}
					return
				}
				if ct == columnbatch.TypeFloat64 {
					switch e.Op {
					case sqlast.OpEq:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: fv, HiF64: fv, HasLo: true, HasHi: true})
					case sqlast.OpGe:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: fv, HasLo: true})
					case sqlast.OpGt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: fv, HasLo: true, StrictLo: true})
						hasUnhandled = true
					case sqlast.OpLe:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: fv, HasHi: true})
					case sqlast.OpLt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: fv, HasHi: true, StrictHi: true})
						hasUnhandled = true
					default:
						hasUnhandled = true
					}
					return
				}
				hasUnhandled = true
				return
			}
			if s, sok := resolveStr(e.Value); sok && ct == columnbatch.TypeBytes {
				b := byteview.Bytes(s)
				switch e.Op {
				case sqlast.OpEq:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: b})
				case sqlast.OpGe:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true})
				case sqlast.OpGt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true, StrictLo: true})
					hasUnhandled = true
				case sqlast.OpLe:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true})
				case sqlast.OpLt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true, StrictHi: true})
					hasUnhandled = true
				default:
					hasUnhandled = true
				}
				return
			}
			hasUnhandled = true
		case sqlast.ExprBetween:
			if len(e.List) != 2 || e.ScalarLeft != nil {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			li, liv, lfv, lok := resolveNum(e.List[0])
			hi, hiv, hfv, hok := resolveNum(e.List[1])
			if lok && hok {
				if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && li && hi {
					if liv > hiv {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: liv, HiI64: hiv, HasLo: true, HasHi: true})
					return
				}
				if ct == columnbatch.TypeFloat64 {
					if lfv > hfv {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lfv, HiF64: hfv, HasLo: true, HasHi: true})
					return
				}
			}
			hasUnhandled = true
		case sqlast.ExprLike:
			ci, ct, ok := colIdx(e.Path)
			if !ok || ct != columnbatch.TypeBytes {
				hasUnhandled = true
				return
			}
			pat, pok := resolveStr(e.Value)
			if !pok {
				hasUnhandled = true
				return
			}
			preds = append(preds, CompressedPredicate{
				Kind:            PredBytesLike,
				Col:             ci,
				Pattern:         pat,
				PatternBytes:    byteview.Bytes(pat),
				CaseInsensitive: e.Insensitive,
			})
		case sqlast.ExprIn:
			if len(e.List) != 1 || e.Subquery != nil {
				hasUnhandled = true
				return
			}
			ci, ct, ok := colIdx(e.Path)
			if !ok {
				hasUnhandled = true
				return
			}
			if isInt, iv, fv, nok := resolveNum(e.List[0]); nok {
				if (ct == columnbatch.TypeInt64 || ct == columnbatch.TypeDecimal) && isInt {
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: iv, HiI64: iv, HasLo: true, HasHi: true})
					return
				}
				if ct == columnbatch.TypeFloat64 {
					preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: fv, HiF64: fv, HasLo: true, HasHi: true})
					return
				}
			} else if s, sok := resolveStr(e.List[0]); sok && ct == columnbatch.TypeBytes {
				preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(s)})
				return
			}
			hasUnhandled = true
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
}

func hashTBGroupKey(k *tbGroupKey, arena []byte, isBytes bool) uint64 {
	var h uint64
	if k.bucketNull {
		h = 0x9e3779b97f4a7c15
	} else {
		h = uint64(k.bucket) * 0x9e3779b97f4a7c15
	}
	var g uint64
	if k.groupNull {
		g = 0xbf58476d1ce4e5b9
	} else if isBytes {
		g = columnbatch.CanonicalHash64(arena[k.groupOff : k.groupOff+k.groupLen])
	} else {
		g = uint64(k.groupI64) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func tbKeysEqual(a, b *tbGroupKey, arena []byte, isBytes bool) bool {
	if a.bucketNull != b.bucketNull || a.groupNull != b.groupNull {
		return false
	}
	if !a.bucketNull && a.bucket != b.bucket {
		return false
	}
	if a.groupNull {
		return true
	}
	if isBytes {
		return bytes.Equal(arena[a.groupOff:a.groupOff+a.groupLen], arena[b.groupOff:b.groupOff+b.groupLen])
	}
	return a.groupI64 == b.groupI64
}

func mergeTBAggState(dst, src *columnbatch.TimeBucketAggState, op columnbatch.TimeBucketAggOp) bool {
	if src.Overflow {
		return false
	}
	if src.Count == 0 {
		return true
	}
	if op == columnbatch.TimeBucketAggCountStar || op == columnbatch.TimeBucketAggCountCol {
		dst.Count += src.Count
		return true
	}
	if dst.Count == 0 {
		*dst = *src
		return true
	}
	if dst.ColType != src.ColType {
		return false
	}
	switch src.ColType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			sum, ok := checkedAddInt64(dst.SumI64, src.SumI64)
			if !ok {
				return false
			}
			dst.SumI64 = sum
			dst.Count += src.Count
			return true
		case columnbatch.TimeBucketAggMin, columnbatch.TimeBucketAggMax:
			if src.MinI64 < dst.MinI64 {
				dst.MinI64 = src.MinI64
			}
			if src.MaxI64 > dst.MaxI64 {
				dst.MaxI64 = src.MaxI64
			}
			dst.Count += src.Count
			return true
		}
	case columnbatch.TypeFloat64:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			dst.SumF64 += src.SumF64
			dst.Count += src.Count
			return true
		case columnbatch.TimeBucketAggMin, columnbatch.TimeBucketAggMax:
			if src.MinF64 < dst.MinF64 {
				dst.MinF64 = src.MinF64
			}
			if src.MaxF64 > dst.MaxF64 {
				dst.MaxF64 = src.MaxF64
			}
			dst.Count += src.Count
			return true
		}
	}
	return false
}

func (ms *tbMergeScratch) reset() {
	ms.keys = ms.keys[:0]
	ms.aggs = ms.aggs[:0]
	ms.arena = ms.arena[:0]
	if len(ms.tab) > 0 {
		clear(ms.tab)
	}
}

func (ms *tbMergeScratch) findOrInsert(k tbGroupKey, isBytes bool, nSpecs int) (idx int, inserted bool) {
	keys := ms.keys
	tab := ms.tab
	if len(tab) == 0 {
		tab = make([]uint32, 64)
		ms.tab = tab
	} else if (len(keys)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range keys {
			slot := keys[i].hash & mask
			for tab[slot] != 0 {
				slot = (slot + 1) & mask
			}
			tab[slot] = uint32(i + 1)
		}
		ms.tab = tab
	}
	mask := uint64(len(tab) - 1)
	slot := k.hash & mask
	for {
		entry := tab[slot]
		if entry == 0 {
			idx = len(keys)
			ms.keys = append(ms.keys, k)
			base := len(ms.aggs)
			need := base + nSpecs
			if cap(ms.aggs) >= need {
				ms.aggs = ms.aggs[:need]
				clear(ms.aggs[base:need])
			} else {
				newCap := max(cap(ms.aggs)*2, need, 64)
				grown := make([]columnbatch.TimeBucketAggState, need, newCap)
				copy(grown, ms.aggs)
				ms.aggs = grown
			}
			tab[slot] = uint32(idx + 1)
			return idx, true
		}
		cand := int(entry - 1)
		if keys[cand].hash == k.hash && tbKeysEqual(&keys[cand], &k, ms.arena, isBytes) {
			return cand, false
		}
		slot = (slot + 1) & mask
	}
}

// tryRunMultiColumnarTimeBucketInto executes SQL queries of the form
//
//	SELECT (ts / N) * N[, groupCol], agg(...)
//	FROM columnar_table
//	WHERE <conjunctive predicates>
//	GROUP BY 1[, 2]
//	[HAVING ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]
//
// directly on compressed wide "VCSB" blocks in parallel:
//   - Prunes blocks via WSK1 min/max + VTT1 Binary-Fuse3.
//   - Evaluates WHERE predicates directly on compressed stripes.
//   - Aggregates (bucket, dictCode) directly on EncDoD 64-row mini-blocks
//     (skipping decode whenever minVal/N == maxVal/N) and EncDict/EncRLE/EncConst
//     integer codes, remapping codes to canonical strings once per distinct group.
//
// Returns handled=false to fall back cleanly to runExtAggIntoFrame for any
// unsupported expression, encoding, or predicate shape.
func (s *Statement) tryRunMultiColumnarTimeBucketInto(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	resRows int,
	resBytes int64,
) (Cursor, bool, int64, error) {
	if s == nil || s.extAgg == nil || s.tree == nil || e == nil {
		return Cursor{}, false, 0, nil
	}
	var schema *ColumnarSchema
	switch src.kind {
	case sourceMultiFileColumnar:
		mp := (*multiFileColumnarPayload)(src.payload)
		if mp == nil || mp.schema == nil {
			return Cursor{}, false, 0, nil
		}
		schema = mp.schema
	case sourceFileColumnar:
		schema = (*ColumnarSchema)(src.payload)
		if schema == nil || src.file == nil {
			return Cursor{}, false, 0, nil
		}
	default:
		return Cursor{}, false, 0, nil
	}

	tree := s.tree
	ext := s.extAgg
	if len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.Distinct {
		return Cursor{}, false, 0, nil
	}
	groupScalars := tree.GroupByScalarExprs()
	if len(groupScalars) != 1 || len(tree.GroupBy) > 1 {
		return Cursor{}, false, 0, nil
	}
	tsName, bucketWidth, multiplyBack, ok := matchTimeBucketExpr(groupScalars[0])
	if !ok || bucketWidth <= 0 {
		return Cursor{}, false, 0, nil
	}
	tsCol := schema.IndexOf(tsName)
	if tsCol < 0 || schema.TypeAt(tsCol) != columnbatch.TypeInt64 {
		return Cursor{}, false, 0, nil
	}

	groupCol := -1
	bucketKeyIdx := 0
	plainGroupKeyIdx := -1
	if len(tree.GroupBy) == 1 {
		gp := tree.GroupBy[0]
		if gp == nil || len(gp.Segments) != 1 || gp.Segments[0].Key == "" {
			return Cursor{}, false, 0, nil
		}
		groupCol = schema.IndexOf(gp.Segments[0].Key)
		if groupCol < 0 {
			return Cursor{}, false, 0, nil
		}
		gt := schema.TypeAt(groupCol)
		if gt != columnbatch.TypeBytes && gt != columnbatch.TypeInt64 && gt != columnbatch.TypeDecimal {
			return Cursor{}, false, 0, nil
		}
		plainGroupKeyIdx = 0
		bucketKeyIdx = 1
	}

	sc := e.file.ensureColumnar()
	ms := &sc.cSc.tbScratch
	preds, hasUnhandled, alwaysFalse := extractASTCompressedPreds(ms.preds, tree.Where, schema, args)
	ms.preds = preds
	if hasUnhandled {
		return Cursor{}, false, 0, nil
	}

	// Build aggregate specs from ext.specs (supporting visible and hidden HAVING specs).
	numSpecs := len(ext.specs)
	ms.aggSpecs = ms.aggSpecs[:0]
	ms.outSlot = ms.outSlot[:0]
	for i := 0; i < numSpecs; i++ {
		sp := &ext.specs[i]
		if sp.isGroupKey {
			if sp.groupKeyIdx != bucketKeyIdx && sp.groupKeyIdx != plainGroupKeyIdx {
				return Cursor{}, false, 0, nil
			}
			ms.outSlot = append(ms.outSlot, -1)
			continue
		}
		if sp.distinct || sp.filterCol >= 0 || len(sp.orderCols) > 0 || sp.subscript != 0 {
			return Cursor{}, false, 0, nil
		}
		var op columnbatch.TimeBucketAggOp
		colIdx := -1
		if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
			op = columnbatch.TimeBucketAggCountStar
		} else {
			if sp.inputCol < 0 || ext.input == nil || ext.input.tree == nil || sp.inputCol >= len(ext.input.tree.Columns) {
				return Cursor{}, false, 0, nil
			}
			p := ext.input.tree.Columns[sp.inputCol].Path
			if p == nil || len(p.Segments) != 1 || p.Segments[0].Key == "" {
				return Cursor{}, false, 0, nil
			}
			colIdx = schema.IndexOf(p.Segments[0].Key)
			if colIdx < 0 {
				return Cursor{}, false, 0, nil
			}
			ct := schema.TypeAt(colIdx)
			switch sp.agg {
			case sqlast.AggCount:
				op = columnbatch.TimeBucketAggCountCol
			case sqlast.AggSum:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggSum
			case sqlast.AggAvg:
				// Decline non-float AVG so exact PostgreSQL numeric display scale is preserved.
				if ct != columnbatch.TypeFloat64 {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggAvg
			case sqlast.AggMin:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 && ct != columnbatch.TypeDecimal {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggMin
			case sqlast.AggMax:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 && ct != columnbatch.TypeDecimal {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggMax
			default:
				return Cursor{}, false, 0, nil
			}
		}
		ms.outSlot = append(ms.outSlot, len(ms.aggSpecs))
		ms.aggSpecs = append(ms.aggSpecs, columnbatch.TimeBucketAggSpec{Col: colIdx, Op: op})
	}
	aggSpecs := ms.aggSpecs
	nAggs := len(aggSpecs)

	var snaps []*durable.Snapshot
	if src.kind == sourceMultiFileColumnar {
		snaps = (*multiFileColumnarPayload)(src.payload).snaps
	} else {
		ms.singleSnap[0] = src.file
		snaps = ms.singleSnap[:]
	}

	var (
		totalRows uint64
		nonEmpty  int
	)
	for _, sn := range snaps {
		if sn != nil && sn.Len() > 0 {
			totalRows += sn.Len()
			nonEmpty++
		}
	}

	var cs CompressedExecStats
	ms.reset()
	isGroupBytes := groupCol >= 0 && schema.TypeAt(groupCol) == columnbatch.TypeBytes
	groupScale := int8(0)
	usedWorkers := 1
	if !alwaysFalse && nonEmpty > 0 {
		nOpt, nerr := normalizeFileOptions(e.Options)
		if nerr != nil {
			ms.singleSnap[0] = nil
			return Cursor{}, true, 0, nerr
		}
		workers := nOpt.workers
		if workers < 1 || len(snaps) == 0 {
			workers = 1
		} else if len(snaps) > 1 && workers > len(snaps) {
			workers = len(snaps)
		}
		usedWorkers = workers
		cScs := sc.ensureCompressedWorkers(workers)
		for w := 0; w < workers; w++ {
			cScs[w].tbDeclined = false
			cScs[w].tbScratch.groupScale = 0
			cScs[w].tbScratch.reset()
		}

		var scanErr error
		cs, scanErr = scanWideBlocksParallel(snaps, workers, preds, cScs,
			func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				_ = blockRows
				if len(residual) > 0 {
					cScs[wIdx].tbDeclined = true
					return errColumnarNeedFallback
				}
				wSc := cScs[wIdx]
				if err := e.Workspace.checkCanceled(); err != nil {
					return err
				}
				handled, err := columnbatch.AggregateEncodedTimeBucketDict(
					stripe, tsCol, bucketWidth, multiplyBack, groupCol, aggSpecs,
					sel, hasSel, &wSc.tbResult, &wSc.opScratch,
				)
				if err != nil {
					return err
				}
				if !handled {
					wSc.tbDeclined = true
					return errColumnarNeedFallback
				}
				// Merge this block's (bucket, dictCode) results into the worker's canonical table,
				// remapping per-block dict codes to string/int64 once per distinct group.
				res := &wSc.tbResult
				wms := &wSc.tbScratch
				if res.HasGroupCol && res.GroupScale != 0 {
					wms.groupScale = res.GroupScale
				}
				for ki := range res.Keys {
					rk := &res.Keys[ki]
					var mk tbGroupKey
					mk.bucket = rk.Bucket
					mk.bucketNull = rk.BucketNull
					mk.groupNull = rk.GroupNull
					if groupCol >= 0 && !rk.GroupNull {
						if isGroupBytes {
							c := rk.GroupCode
							bo := res.GroupBytesOff[c]
							bl := res.GroupBytesLen[c]
							b := res.GroupArena[bo : bo+bl]
							mk.groupOff = uint32(len(wms.arena))
							mk.groupLen = bl
							wms.arena = append(wms.arena, b...)
						} else {
							mk.groupI64 = res.GroupI64[rk.GroupCode]
						}
					}
					mk.hash = hashTBGroupKey(&mk, wms.arena, isGroupBytes)
					gi, inserted := wms.findOrInsert(mk, isGroupBytes, nAggs)
					dstAggs := wms.aggs[gi*nAggs : (gi+1)*nAggs]
					srcAggs := res.Aggs[ki*nAggs : (ki+1)*nAggs]
					if inserted {
						copy(dstAggs, srcAggs)
					} else {
						if isGroupBytes && !mk.groupNull {
							// Rewind speculative append when group already existed.
							wms.arena = wms.arena[:mk.groupOff]
						}
						for ai := 0; ai < nAggs; ai++ {
							if !mergeTBAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op) {
								wSc.tbDeclined = true
								return errColumnarNeedFallback
							}
						}
					}
				}
				return nil
			})
		ms.singleSnap[0] = nil
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return Cursor{}, false, 0, nil
		}
		if scanErr != nil {
			return Cursor{}, true, 0, scanErr
		}
		for w := 0; w < workers; w++ {
			if cScs[w].tbDeclined {
				return Cursor{}, false, 0, nil
			}
		}

		// Merge per-worker tables into coordinator ms.
		for w := 0; w < workers; w++ {
			wms := &cScs[w].tbScratch
			if wms.groupScale != 0 {
				groupScale = wms.groupScale
			}
			for ki := range wms.keys {
				wk := &wms.keys[ki]
				mk := tbGroupKey{
					bucket:     wk.bucket,
					bucketNull: wk.bucketNull,
					groupNull:  wk.groupNull,
					groupI64:   wk.groupI64,
				}
				if isGroupBytes && !wk.groupNull {
					b := wms.arena[wk.groupOff : wk.groupOff+wk.groupLen]
					mk.groupOff = uint32(len(ms.arena))
					mk.groupLen = wk.groupLen
					ms.arena = append(ms.arena, b...)
				}
				mk.hash = hashTBGroupKey(&mk, ms.arena, isGroupBytes)
				gi, inserted := ms.findOrInsert(mk, isGroupBytes, nAggs)
				dstAggs := ms.aggs[gi*nAggs : (gi+1)*nAggs]
				srcAggs := wms.aggs[ki*nAggs : (ki+1)*nAggs]
				if inserted {
					copy(dstAggs, srcAggs)
				} else {
					if isGroupBytes && !mk.groupNull {
						ms.arena = ms.arena[:mk.groupOff]
					}
					for ai := 0; ai < nAggs; ai++ {
						if !mergeTBAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op) {
							return Cursor{}, false, 0, nil
						}
					}
				}
			}
		}
	} else {
		ms.singleSnap[0] = nil
		cs.RowsTotal = totalRows
	}

	// Finalize groups into ext.finalCells and apply HAVING, ORDER BY, OFFSET, LIMIT.
	numGroups := len(ms.keys)
	totalFinal := numGroups * numSpecs
	if cap(ext.finalCells) < totalFinal {
		ext.finalCells = make([]Cell, totalFinal)
	} else {
		ext.finalCells = ext.finalCells[:totalFinal]
	}
	ext.surviving = ext.surviving[:0]
	ext.valArena = ext.valArena[:0]
	if isGroupBytes && len(ms.arena) > 0 {
		ext.valArena = append(ext.valArena, ms.arena...)
	}

	for g := 0; g < numGroups; g++ {
		mk := &ms.keys[g]
		row := ext.finalCells[g*numSpecs : (g+1)*numSpecs]
		srcAggs := ms.aggs[g*nAggs:]
		for i := 0; i < numSpecs; i++ {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				if sp.groupKeyIdx == bucketKeyIdx {
					if mk.bucketNull {
						row[i] = NullCell()
					} else {
						row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.bucket)}
					}
				} else {
					if mk.groupNull {
						row[i] = NullCell()
					} else if isGroupBytes {
						row[i] = Cell{kind: TypeString, text: byteview.String(ext.valArena[mk.groupOff : mk.groupOff+mk.groupLen])}
					} else if groupScale != 0 {
						var buf [32]byte
						start := len(ext.valArena)
						ext.valArena = appendDecimalBytes(ext.valArena, mk.groupI64, groupScale, buf[:0])
						row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
					} else {
						row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.groupI64)}
					}
				}
				continue
			}
			ai := ms.outSlot[i]
			st := &srcAggs[ai]
			op := aggSpecs[ai].Op
			switch op {
			case columnbatch.TimeBucketAggCountStar, columnbatch.TimeBucketAggCountCol:
				row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.Count)}
			case columnbatch.TimeBucketAggSum:
				if st.Count == 0 {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.SumF64)}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.SumI64)}
				}
			case columnbatch.TimeBucketAggAvg:
				if st.Count == 0 {
					row[i] = NullCell()
				} else {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.SumF64 / float64(st.Count))}
				}
			case columnbatch.TimeBucketAggMin:
				if !st.HasExtreme {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.MinF64)}
				} else if st.ColType == columnbatch.TypeDecimal && st.Scale != 0 {
					var buf [32]byte
					start := len(ext.valArena)
					ext.valArena = appendDecimalBytes(ext.valArena, st.MinI64, st.Scale, buf[:0])
					row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.MinI64)}
				}
			case columnbatch.TimeBucketAggMax:
				if !st.HasExtreme {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.MaxF64)}
				} else if st.ColType == columnbatch.TypeDecimal && st.Scale != 0 {
					var buf [32]byte
					start := len(ext.valArena)
					ext.valArena = appendDecimalBytes(ext.valArena, st.MaxI64, st.Scale, buf[:0])
					row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.MaxI64)}
				}
			}
		}
		if ext.having != nil && !ext.evalHaving(ext.having, row, args) {
			continue
		}
		ext.surviving = append(ext.surviving, int32(g))
	}

	off := 0
	var err error
	if ext.offset != nil {
		off, err = rowCount(ext.offset, args, "OFFSET")
		if err != nil {
			return Cursor{}, true, 0, err
		}
	}
	hasLim := ext.limit != nil
	lim := -1
	if hasLim {
		lim, err = rowCount(ext.limit, args, "LIMIT")
		if err != nil {
			return Cursor{}, true, 0, err
		}
	}
	cancel := e.Options.Cancel
	surviving := ext.surviving
	if len(ext.orderBy) > 0 && len(surviving) > 1 {
		topK := -1
		if hasLim && lim >= 0 {
			offClamped := max(off, 0)
			if lim == 0 {
				topK = 0
			} else if offClamped <= math.MaxInt-lim {
				topK = offClamped + lim
			}
		}
		cmpGroup := func(a, b int32) int {
			rowA := ext.finalCells[int(a)*numSpecs:]
			rowB := ext.finalCells[int(b)*numSpecs:]
			for _, ord := range ext.orderBy {
				ca, cb := rowA[ord.colIdx], rowB[ord.colIdx]
				aNull, bNull := ca.IsNull(), cb.IsNull()
				if aNull && bNull {
					continue
				}
				if aNull {
					if ord.nullsFirst {
						return -1
					}
					return 1
				}
				if bNull {
					if ord.nullsFirst {
						return 1
					}
					return -1
				}
				c := compareExtAggCells(ca, cb)
				if c != 0 {
					if ord.desc {
						return -c
					}
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if topK == 0 {
			surviving = surviving[:0]
		} else if topK > 0 && topK < len(surviving) {
			surviving, err = topNFuncCancelable(surviving, topK, cancel, cmpGroup)
			if err != nil {
				return Cursor{}, true, 0, err
			}
		} else {
			slices.SortStableFunc(surviving, cmpGroup)
		}
	}
	if off > 0 {
		if off >= len(surviving) {
			surviving = nil
		} else {
			surviving = surviving[off:]
		}
	}
	if hasLim && lim >= 0 && lim < len(surviving) {
		surviving = surviving[:lim]
	}

	vis := ext.visibleCount
	if vis == 0 {
		vis = numSpecs
	}
	out := &ext.result
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(resRows, resBytes)
	budget := &frame.intermediate
	if rootIntermediate {
		out.beginRootIntermediate(budget, 0)
		defer out.endRootIntermediate()
	}
	var resultPayload int64
	for _, g := range surviving {
		base := int(g) * numSpecs
		for i := range vis {
			resultPayload = saturatedBytes(resultPayload, resultCellPayloadBytes(ext.finalCells[base+i]))
		}
	}
	required, err := out.checkResultBudget(vis, len(surviving), resultPayload)
	if err != nil {
		return Cursor{}, true, 0, err
	}
	out.resultBytesUsed = required
	out.RowCount = len(surviving)
	if len(out.Columns) != vis {
		out.Columns = make([]ResultColumn, vis)
	}
	for i := range vis {
		out.Columns[i].Header = ext.specs[i].header
		cells := out.Columns[i].Cells
		if cap(cells) < len(surviving) {
			cells = make([]Cell, len(surviving))
		} else {
			cells = cells[:len(surviving)]
		}
		for r, g := range surviving {
			cells[r] = ext.finalCells[int(g)*numSpecs+i]
		}
		out.Columns[i].Cells = cells
	}

	projCount := 1
	if groupCol >= 0 {
		projCount++
	}
	for i := range aggSpecs {
		if aggSpecs[i].Op != columnbatch.TimeBucketAggCountStar {
			projCount++
		}
	}
	finishMultiColumnarStats(e, sc, ExecStats{Workers: usedWorkers, RowsTotal: totalRows}, cs, usedWorkers, projCount, 0, 0)
	cur, err := NewResultCursor(out)
	retained := int64(0)
	if rootIntermediate {
		retained = saturatedBytes(budget.used, out.resultBytesUsed)
	}
	return cur, true, retained, err
}

func appendDecimalBytes(dst []byte, v int64, scale int8, scratch []byte) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	neg := v < 0
	var u uint64
	if neg {
		u = uint64(-v)
		dst = append(dst, '-')
	} else {
		u = uint64(v)
	}
	digits := strconv.AppendUint(scratch[:0], u, 10)
	sc := int(scale)
	if len(digits) <= sc {
		dst = append(dst, '0', '.')
		for i := 0; i < sc-len(digits); i++ {
			dst = append(dst, '0')
		}
		return append(dst, digits...)
	}
	split := len(digits) - sc
	dst = append(dst, digits[:split]...)
	dst = append(dst, '.')
	return append(dst, digits[split:]...)
}

func finalizeEmptyJoinResult(e *Exec, sc *fileColumnarScratch, spec CompressedJoinSpec, isAgg bool) (Cursor, bool, error) {
	r := &e.Result
	nOut := len(spec.Outputs)
	if cap(r.Columns) < nOut {
		r.Columns = make([]ResultColumn, nOut)
	} else {
		r.Columns = r.Columns[:nOut]
	}
	outRows := 0
	if isAgg && !spec.Grouped && spec.Offset == 0 && (!spec.HasLimit || spec.Limit > 0) {
		outRows = 1
	}
	for ci := 0; ci < nOut; ci++ {
		r.Columns[ci].Header = spec.Outputs[ci].Header
		if cap(r.Columns[ci].Cells) < outRows {
			r.Columns[ci].Cells = make([]Cell, outRows)
		} else {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:outRows]
		}
		if outRows == 1 {
			if spec.Outputs[ci].Kind == JoinOutputCountStar || spec.Outputs[ci].Kind == JoinOutputCountCol {
				r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: 0}
			} else {
				r.Columns[ci].Cells[0] = nullCell()
			}
		}
	}
	r.RowCount = outRows
	sc.compressedStats = CompressedExecStats{}
	e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
	cur, err := NewResultCursor(r)
	return cur, true, err
}
