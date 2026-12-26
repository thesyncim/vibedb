package query

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	fileSmallMaxRows    = 256
	fileSmallAggMaxRows = 4096
)

var errFileSmallDeclined = errors.New("query: small candidate batch exceeded byte target")

// Small indexed reads run on the caller. A certified primary order lets each
// batch go straight into the result and stops scanning at LIMIT. An unordered
// candidate set fits in one batch, so its ordinary sort remains authoritative.
// Large candidate documents decline before evaluation and use the spill path.
type fileSmallScan struct {
	// span filters keys by ownership while a range scan runs.
	span      *FileRangeSource
	work      Workspace
	docs      store.Segment
	slots     [1]fileSlot
	arena     fileArena
	row       func([]byte, []byte) error
	p         *plan
	e         *Exec
	stats     ExecStats
	opts      normalizedFileOptions
	batch     fileBatch
	cells     []Cell
	ordered   bool
	covered   bool
	payload   int64
	vrtSchema *durable.TypedTupleSchema
	vrtBuf    []byte

	// projection is the storage-native scalar projection lane used only for a
	// certified primary range. Its scratch is retained on the Exec so a warm
	// execution reuses the path filter, compact-shape metadata, and JSON value
	// buffer. The storage callback borrows fields only until it returns.
	projection       *durable.ProjectionFilter
	projectionPlan   *plan
	projectionFilter int64
	projectionPaths  []string
	projectionShapes []int
	projectionShape  []storeio.UnifiedProjectionShapeWorkspace
	projectionStream []storeio.UnifiedProjectionStreamWorkspace
	projectionFields []storeio.UnifiedProjectionField
	projectionValues []byte
	// projectionOrdinals maps the storage projector's compact field order back
	// to the plan's deduplicated valuePaths. projectionOutput maps each result
	// column to that field order; filter-only paths therefore never need a late
	// decode or a second scalar slot.
	projectionOrdinals         []int
	projectionOutput           []int
	projectionScalars          []scalar
	projectionSlots            [][]scalar
	projectionFallback         []byte
	projectionFilterCount      int
	projectionTextReserved     int64
	projectionLateTextReserved int64
	projectionFallbackReserved int64

	// Reusable scratch for raw-columnar candidate aggregation/grouping.
	rawAllPaths []compiledPath
	rawAllDst   [][]vibejson.RawValue
	rawNumMap   []int

	// Reusable scratch for direct mask-projected compact-stripe extraction.
	// These two are tens of KiB, so only the plans that use them allocate them:
	// recycling an Exec clears the whole fileSmallScan.
	maskProj         *storeio.MaskProjectScratch
	maskProjPlan     *plan
	maskProjKeys     []string
	maskValColMap    []int
	maskNumColMap    []int
	maskValNeedsRaw  []bool
	maskNumNeedsRaw  []bool
	maskText         []byte
	maskSpans        []maskProjectedSpan
	maskNumSpans     []maskProjectedSpan
	maskRows         int
	maskFellBack     bool
	maskBatchFn      func(sc *storeio.MaskProjectScratch) error
	maskRawFn        func(key, value []byte) error
	maskAggBatchFn   func(sc *storeio.MaskProjectScratch) error
	maskGroupBatchFn func(sc *storeio.MaskProjectScratch) error
	maskGroup        *maskGroupAggState
	maskAgg          maskSingleRowAggPlan
	maskAggCounts    [8]int
	maskAggSums      [8]int64
	maskAggNumN      [8]int
	maskProjCovered  [store.MaxIndexColumns]string
	maskProjCoveredN int
	maskProjMode     uint8 // 0=full, 1=singleRowAgg, 2=groupAgg

	// Reusable scratch for ordered composite-index Top-K early-stop scans.
	orderedTopK     *durable.OrderedTopKScratch
	topKRowVals     [][]scalar
	topKRowSlots    []scalar
	topKOutCells    []scalar
	topKOutSpans    []maskProjectedSpan
	topKOutText     []byte
	topKOutRows     int
	topKOutCols     int
	topKRowFn       func(key []byte, vals []storeio.CompactPointValue) (bool, error)
	topKDirectRowFn func(key []byte, vals []storeio.CompactPointValue) (bool, error)
	topKSubfields   []storeio.MaskSubfieldSpec
	topKConst       []scalar
	topKIsConst     []bool
	topKConstBuf    []byte
	topKPrefixIdx   int
	topKPrefixLen   int
	topKOrderCols   []int
	topKPredNodes   []topKPredNode
	topKPredRoot    int // -1 if none/unsupported, -2 if always true
}

type topKPredOp uint8

const (
	topKPredAnd topKPredOp = iota + 1
	topKPredOr
	topKPredIsNull
	topKPredCmpInt
	topKPredCmpStr
	topKPredCmpBool
	topKPredContains
)

type topKPredNode struct {
	op       topKPredOp
	cmpOp    Op
	colIdx   int // index into vals[] (s.maskValColMap[pred.col])
	firstKid int // for And/Or
	kidCount int // for And/Or
	ival     int64
	bval     bool
	sval     string
	needle   vibejson.Index
	flatKey  string // fast single-pair flat object containment (when hasFlat)
	flatVal  string
	hasFlat  bool
	flatStr  bool // true when flatVal is an unescaped string body (without quotes)
}

func isTopKJSONWS(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// extractTopKFlatSinglePair detects a flat JSON object needle with exactly one
// member whose key is an unescaped string and whose value is either an
// unescaped string, bool, or null. Returns hasFlat=false for everything else.
func extractTopKFlatSinglePair(needle vibejson.Index) (key, val string, isStr, ok bool) {
	raw := needle.Root().Raw().Bytes()
	n := len(raw)
	i := 0
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i >= n || raw[i] != '{' {
		return "", "", false, false
	}
	i++
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i >= n || raw[i] != '"' {
		return "", "", false, false
	}
	i++
	kStart := i
	for i < n && raw[i] != '"' {
		if raw[i] == '\\' || raw[i] < 0x20 {
			return "", "", false, false
		}
		i++
	}
	if i >= n {
		return "", "", false, false
	}
	key = byteview.String(raw[kStart:i])
	i++
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i >= n || raw[i] != ':' {
		return "", "", false, false
	}
	i++
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i >= n {
		return "", "", false, false
	}
	switch raw[i] {
	case '"':
		i++
		vStart := i
		for i < n && raw[i] != '"' {
			if raw[i] == '\\' || raw[i] < 0x20 {
				return "", "", false, false
			}
			i++
		}
		if i >= n {
			return "", "", false, false
		}
		val = byteview.String(raw[vStart:i])
		isStr = true
		i++
	case 't':
		if i+4 <= n && string(raw[i:i+4]) == "true" {
			val = "true"
			i += 4
		} else {
			return "", "", false, false
		}
	case 'f':
		if i+5 <= n && string(raw[i:i+5]) == "false" {
			val = "false"
			i += 5
		} else {
			return "", "", false, false
		}
	case 'n':
		if i+4 <= n && string(raw[i:i+4]) == "null" {
			val = "null"
			i += 4
		} else {
			return "", "", false, false
		}
	default:
		return "", "", false, false
	}
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i >= n || raw[i] != '}' {
		return "", "", false, false
	}
	i++
	for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
		i++
	}
	if i != n {
		return "", "", false, false
	}
	return key, val, isStr, true
}

// matchTopKFlatSinglePair checks whether raw (a JSON object) contains key:val
// at top level without building a tape. Returns ok=false on any escape
// sequence, duplicate target key, or unexpected syntax so the caller falls
// back to the full vibejson containment path.
func matchTopKFlatSinglePair(raw []byte, key, val string, isStr bool) (matched, ok bool) {
	n := len(raw)
	i := 0
	for i < n && isTopKJSONWS(raw[i]) {
		i++
	}
	if i >= n || raw[i] != '{' {
		return false, false
	}
	i++
	seen := false
	for {
		for i < n && isTopKJSONWS(raw[i]) {
			i++
		}
		if i >= n {
			return false, false
		}
		if raw[i] == '}' {
			return matched, true
		}
		if raw[i] != '"' {
			return false, false
		}
		i++
		kStart := i
		for i < n && raw[i] != '"' {
			if raw[i] == '\\' || raw[i] < 0x20 {
				return false, false
			}
			i++
		}
		if i >= n {
			return false, false
		}
		keyMatch := byteview.String(raw[kStart:i]) == key
		i++
		for i < n && isTopKJSONWS(raw[i]) {
			i++
		}
		if i >= n || raw[i] != ':' {
			return false, false
		}
		i++
		for i < n && isTopKJSONWS(raw[i]) {
			i++
		}
		if i >= n {
			return false, false
		}
		if keyMatch {
			if seen {
				return false, false
			}
			seen = true
			if isStr {
				if raw[i] != '"' {
					return false, true
				}
				i++
				vStart := i
				for i < n && raw[i] != '"' {
					if raw[i] == '\\' || raw[i] < 0x20 {
						return false, false
					}
					i++
				}
				if i >= n {
					return false, false
				}
				matched = byteview.String(raw[vStart:i]) == val
				i++
			} else {
				vStart := i
				switch raw[i] {
				case 't', 'f', 'n':
					for i < n && raw[i] >= 'a' && raw[i] <= 'z' {
						i++
					}
					matched = byteview.String(raw[vStart:i]) == val
				case '"':
					i++
					for i < n && raw[i] != '"' {
						if raw[i] == '\\' || raw[i] < 0x20 {
							return false, false
						}
						i++
					}
					if i >= n {
						return false, false
					}
					i++
					matched = false
				case '{', '[':
					depth := 1
					i++
					for i < n && depth > 0 {
						switch raw[i] {
						case '"':
							i++
							for i < n && raw[i] != '"' {
								if raw[i] == '\\' {
									i += 2
									continue
								}
								i++
							}
						case '{', '[':
							depth++
						case '}', ']':
							depth--
						}
						i++
					}
					if depth != 0 {
						return false, false
					}
					matched = false
				default:
					for i < n && raw[i] != ',' && raw[i] != '}' && raw[i] > ' ' {
						i++
					}
					matched = false
				}
			}
		} else {
			switch raw[i] {
			case '"':
				i++
				for i < n && raw[i] != '"' {
					if raw[i] == '\\' {
						i += 2
						continue
					}
					i++
				}
				if i >= n {
					return false, false
				}
				i++
			case '{', '[':
				depth := 1
				i++
				for i < n && depth > 0 {
					switch raw[i] {
					case '"':
						i++
						for i < n && raw[i] != '"' {
							if raw[i] == '\\' {
								i += 2
								continue
							}
							i++
						}
					case '{', '[':
						depth++
					case '}', ']':
						depth--
					}
					i++
				}
				if depth != 0 {
					return false, false
				}
			default:
				for i < n && raw[i] != ',' && raw[i] != '}' && raw[i] > ' ' {
					i++
				}
			}
		}
		for i < n && isTopKJSONWS(raw[i]) {
			i++
		}
		if i >= n {
			return false, false
		}
		if raw[i] == ',' {
			i++
			continue
		}
		if raw[i] == '}' {
			return matched, true
		}
		return false, false
	}
}

func (s *fileSmallScan) maskProject() *storeio.MaskProjectScratch {
	if s.maskProj == nil {
		s.maskProj = new(storeio.MaskProjectScratch)
	}
	return s.maskProj
}

func (s *fileSmallScan) orderedScratch() *durable.OrderedTopKScratch {
	if s.orderedTopK == nil {
		s.orderedTopK = new(durable.OrderedTopKScratch)
	}
	return s.orderedTopK
}

type maskProjectedSpan struct {
	col   int
	row   int
	start int
	end   int
	isStr bool
}

type maskAggPredKind uint8

const (
	maskAggPredInt maskAggPredKind = iota
	maskAggPredStr
	maskAggPredBool
	maskAggPredIsNull
	maskAggPredIsNotNull
)

type maskAggPred struct {
	col  int
	kind maskAggPredKind
	op   Op
	ival int64
	sval string
	bval bool
}

type maskSingleRowAggPlan struct {
	predCount int
	preds     [8]maskAggPred
	colCount  int
	aggKind   [8]aggKind
	aggCol    [8]int // projected column index for SUM/COUNT(col); -1 for COUNT(*)
	isIntSum  [8]bool
}

func compileMaskSingleRowAgg(
	p *plan,
	valMap []int,
	numMap []int,
	coveredEq []string,
) (maskSingleRowAggPlan, bool) {
	var out maskSingleRowAggPlan
	if !p.singleRow || p.grouped || len(p.order) != 0 ||
		p.hasLimit || len(p.columns) == 0 || len(p.columns) > len(out.aggKind) {
		return out, false
	}
	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value >= 0 {
				if col.value >= len(valMap) {
					return out, false
				}
				out.aggCol[c] = valMap[col.value]
			} else {
				out.aggCol[c] = -1
			}
			out.aggKind[c] = aggCount
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(numMap) {
				return out, false
			}
			out.aggKind[c] = aggSum
			out.aggCol[c] = numMap[col.num]
			out.isIntSum[c] = true
		default:
			return out, false
		}
	}
	out.colCount = len(p.columns)
	if p.where != nil {
		if !appendMaskAggPreds(&out, p.where, p.valuePaths, valMap, coveredEq) {
			return out, false
		}
	}
	return out, true
}

func appendMaskAggPreds(out *maskSingleRowAggPlan, node *compiledPredicate, valuePaths []compiledPath, valMap []int, coveredEq []string) bool {
	if node == nil {
		return true
	}
	switch node.kind {
	case predAnd:
		for _, kid := range node.kids {
			if !appendMaskAggPreds(out, kid, valuePaths, valMap, coveredEq) {
				return false
			}
		}
		return true
	case predCmp:
		if node.col < 0 || node.col >= len(valMap) {
			return false
		}
		if node.op == Eq && isSafeCoveredLiteral(node.lit) &&
			isCoveredEqCol(valuePaths[node.col].indexPath(), coveredEq) {
			return true
		}
		if out.predCount >= len(out.preds) {
			return false
		}
		col := valMap[node.col]
		switch node.lit.kind {
		case kindNumber:
			if !node.lit.isInt {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredInt, op: node.op, ival: node.lit.ival}
		case kindString:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredStr, op: node.op, sval: node.lit.sval}
		case kindBool:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredBool, op: node.op, bval: node.lit.bval}
		default:
			return false
		}
		out.predCount++
		return true
	case predIsNull:
		if out.predCount >= len(out.preds) || node.col < 0 || node.col >= len(valMap) {
			return false
		}
		out.preds[out.predCount] = maskAggPred{col: valMap[node.col], kind: maskAggPredIsNull}
		out.predCount++
		return true
	case predNot:
		if len(node.kids) == 1 && node.kids[0] != nil && node.kids[0].kind == predIsNull {
			k := node.kids[0]
			if out.predCount >= len(out.preds) || k.col < 0 || k.col >= len(valMap) {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: valMap[k.col], kind: maskAggPredIsNotNull}
			out.predCount++
			return true
		}
		return false
	default:
		return false
	}
}

func evalMaskAggPred(pred *maskAggPred, cv storeio.CompactPointValue) (match bool, ok bool) {
	switch pred.kind {
	case maskAggPredInt:
		if cv.Kind != storeio.CompactPointInt64 {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
				return false, true
			}
			return false, false
		}
		switch pred.op {
		case Eq:
			return cv.IntVal == pred.ival, true
		case Ne:
			return cv.IntVal != pred.ival, true
		case Lt:
			return cv.IntVal < pred.ival, true
		case Le:
			return cv.IntVal <= pred.ival, true
		case Gt:
			return cv.IntVal > pred.ival, true
		case Ge:
			return cv.IntVal >= pred.ival, true
		default:
			return false, false
		}
	case maskAggPredStr:
		if cv.Kind != storeio.CompactPointString {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointInt64 || cv.Kind == storeio.CompactPointBool {
				return false, true
			}
			return false, false
		}
		s := byteview.String(cv.Text)
		switch pred.op {
		case Eq:
			return s == pred.sval, true
		case Ne:
			return s != pred.sval, true
		case Lt:
			return s < pred.sval, true
		case Le:
			return s <= pred.sval, true
		case Gt:
			return s > pred.sval, true
		case Ge:
			return s >= pred.sval, true
		default:
			return false, false
		}
	case maskAggPredBool:
		if cv.Kind != storeio.CompactPointBool {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointInt64 || cv.Kind == storeio.CompactPointString {
				return false, true
			}
			return false, false
		}
		switch pred.op {
		case Eq:
			return cv.BoolVal == pred.bval, true
		case Ne:
			return cv.BoolVal != pred.bval, true
		default:
			return false, false
		}
	case maskAggPredIsNull:
		return cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing, true
	case maskAggPredIsNotNull:
		return cv.Kind != storeio.CompactPointNull && cv.Kind != storeio.CompactPointMissing, true
	default:
		return false, false
	}
}

func (s *fileSmallScan) onMaskProjectedAggBatch(sc *storeio.MaskProjectScratch) error {
	if err := s.work.checkCanceled(); err != nil {
		return err
	}
	nRows := sc.RowCount()
	if nRows == 0 {
		return nil
	}
	s.maskRows += nRows
	agg := &s.maskAgg
	filterKeys := s.span != nil && s.span.keep.filter != nil
	for ri := range nRows {
		if filterKeys && !s.span.kept(sc.Key(ri)) {
			continue
		}
		matched := true
		for pi := range agg.predCount {
			m, ok := evalMaskAggPred(&agg.preds[pi], sc.Col(agg.preds[pi].col, ri))
			if !ok {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if !m {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		for c := range agg.colCount {
			if agg.aggKind[c] == aggCount {
				colIdx := agg.aggCol[c]
				if colIdx < 0 {
					s.maskAggCounts[c]++
				} else {
					k := sc.Col(colIdx, ri).Kind
					if k != storeio.CompactPointNull && k != storeio.CompactPointMissing {
						s.maskAggCounts[c]++
					}
				}
				continue
			}
			cv := sc.Col(agg.aggCol[c], ri)
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
				continue
			}
			if cv.Kind != storeio.CompactPointInt64 {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if s.maskAggNumN[c] == 0 {
				s.maskAggSums[c] = cv.IntVal
				s.maskAggNumN[c] = 1
			} else {
				sum, ok := checkedAddInt64(s.maskAggSums[c], cv.IntVal)
				if !ok {
					s.maskFellBack = true
					return errFileSmallDeclined
				}
				s.maskAggSums[c] = sum
				s.maskAggNumN[c]++
			}
		}
	}
	return nil
}

func (p *plan) runFileSmall(e *Exec, snapshot *durable.Snapshot, span *FileRangeSource, masks []store.Mask, opts normalizedFileOptions, stats *ExecStats, ordered bool) (bool, error) {
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, ordered,
		ordered && span != nil && span.predicatePath != "" && span.predicatePath == span.orderedPath, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.projectionTextReserved = 0
	s.projectionLateTextReserved = 0
	s.projectionFallbackReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	// ==> rechecks read the bound queries: without this every predMatch
	// evaluates false on the small lane, which is exactly where pruned
	// candidate sets land.
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	defer func() {
		clear(s.arena.heads) // borrowed batch values must not retain old arenas
		clear(s.cells)
		clear(s.projectionScalars)
		clear(s.projectionSlots)
		s.projectionFallback = s.projectionFallback[:0]
		*stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if err := prepareResult(&e.Result, p, 0); err != nil {
		return true, err
	}
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() { s.span = nil; s.vrtSchema = nil }()
	if ordered && masks == nil && (span == nil || span.keep.filter == nil) {
		// The projected reader sees no keys, so a filtered span skips it.
		if handled, runErr := s.tryFileProjected(snapshot, span, opts, &s.stats); handled {
			return true, runErr
		}
	}
	var err error
	if span != nil && masks != nil {
		e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(masks, span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else if span != nil {
		e.file.overflow, err = snapshot.RangeBoundsRawBuffer(span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else {
		e.file.overflow, err = snapshot.RangeMasksRawBuffer(masks, e.file.overflow[:0], s.row)
	}
	if errors.Is(err, errFileSmallDeclined) {
		// No batch has been evaluated on this lane before its complete candidate
		// set fits, so falling back cannot hide predicate errors or partial output.
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if errors.Is(err, errFileExecutionStopped) {
		err = nil
	} else if err == nil {
		err = s.flush()
	}
	if errors.Is(err, errFileExecutionStopped) {
		err = nil
	}
	s.stats.Workers = 1
	if err == nil {
		err = s.work.checkCanceled()
	}
	return true, err
}

// runValidatedRawInto executes one storage-validated point document without
// rebuilding it into a Segment. The same raw-row evaluator used by small
// durable ranges keeps the complete predicate authoritative; its Segment
// fallback covers complex paths and uncommon JSON roots.
func (p *plan) runValidatedRawInto(e *Exec, raw []byte) error {
	if !e.pointMatchesBound {
		if err := rejectTinMatch(p, "a validated raw source"); err != nil {
			return err
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	if p.grouped || p.hasAggregate {
		docs := &e.file.small.docs
		docs.Reset()
		if _, err := docs.Append(raw); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return p.runSegmentInto(&e.Result, docs, &e.Workspace, e.Options.Workers, e.pointMatchesBound)
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, ExecStats{}, normalizedFileOptions{}, false, false, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.projectionFallbackReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	// ==> rechecks read the bound queries: without this every predMatch
	// evaluates false on the small lane, which is exactly where pruned
	// candidate sets land.
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	defer func() {
		s.batch.docs.Reset() // it borrows raw
		s.work.clearBorrowedViews()
		clear(s.arena.heads)
		clear(s.projectionScalars)
		clear(s.projectionSlots)
		s.projectionFallback = s.projectionFallback[:0]
		e.Stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if err := prepareResult(&e.Result, p, 0); err != nil {
		return err
	}
	tableaccess.AppendBorrowed(s.batch.docs, nil, raw)
	s.batch.bytes = int64(len(raw))
	s.stats = ExecStats{
		Workers: 1, RowsTotal: 1, RowsScanned: 1, CandidateRows: 1,
		PeakBatchRows: 1, PeakBatchBytes: s.batch.bytes,
	}
	var err error
	// One nongrouped point already satisfies every requested ordering. Let the raw
	// ordered materializer own the one-row result when its scalar shape is
	// supported; an unsupported shape keeps the established structural flush.
	// LIMIT 0 deliberately stays on that path because the direct materializer
	// receives no row budget to consume and the existing flush truncates it.
	if !p.hasLimit || p.limit > 0 {
		retained, handled, _, appendErr := p.appendFileRawOrderedResult(
			&e.Result, s.batch, &s.work, false, &s.payload, &s.cells,
		)
		if handled {
			s.stats.Batches++
			s.stats.BufferedBytes = max(s.stats.BufferedBytes, retained)
			s.batch.advance()
			err = appendErr
			if err == nil {
				err = s.work.checkCanceled()
			}
			return err
		}
	}
	err = s.flush()
	if err == nil {
		err = s.work.checkCanceled()
	}
	return err
}

func (s *fileSmallScan) appendRow(key, value []byte) error {
	if err := s.work.checkCanceled(); err != nil {
		return err
	}
	if !s.span.kept(key) {
		return nil
	}
	if s.vrtSchema != nil && durable.IsTypedTuple(value) {
		var derr error
		s.vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(s.vrtBuf[:0], s.vrtSchema, value)
		if derr != nil {
			return derr
		}
		value = s.vrtBuf
	}
	// A secondary candidate batch must fit as a whole because its storage order
	// need not agree with ORDER BY. Preserve the general executor for large rows.
	if !s.ordered && s.batch.bytes+int64(len(value)) > s.opts.batchBytes {
		return errFileSmallDeclined
	}
	s.batch.docs.Append(nil, value)
	rows := s.batch.docs.Len()
	s.batch.bytes += int64(len(value))
	s.stats.RowsScanned++
	s.stats.PeakBatchRows = max(s.stats.PeakBatchRows, rows)
	s.stats.PeakBatchBytes = max(s.stats.PeakBatchBytes, s.batch.bytes)
	if s.ordered && (rows >= min(s.opts.batchRows, s.p.fileStreamLimit()-s.e.Result.RowCount) || s.batch.bytes >= s.opts.batchBytes) {
		return s.flush()
	}
	return nil
}

func (s *fileSmallScan) flush() error {
	if s.batch.docs.Len() == 0 {
		return nil
	}
	clear(s.arena.heads)
	s.arena.rewind()
	if s.ordered {
		bytes, handled, stopped, err := s.p.appendFileRawOrderedResult(
			&s.e.Result, s.batch, &s.work, s.covered, &s.payload, &s.cells,
		)
		if handled {
			s.stats.Batches++
			s.stats.BufferedBytes = max(s.stats.BufferedBytes, bytes)
			s.batch.advance()
			if stopped && err == nil {
				return errFileExecutionStopped
			}
			return err
		}
	}
	mode := filePartialBorrowed
	if s.ordered {
		mode = filePartialOrdered
		if s.covered {
			mode = filePartialOrderedCovered
		}
	}
	part := s.p.makeFilePartial(s.batch, &s.work, &s.docs, s.slots[:], &s.arena, &s.e.Workspace.aggregateBudget, mode)
	s.stats.Batches++
	s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
	if part.err != nil {
		return part.err
	}
	if s.ordered {
		result := &s.e.Result
		for i, row := range part.rows {
			if err := cancellationCheckpoint(s.work.cancel, i); err != nil {
				return err
			}
			payload, ok := fileResultPayloadBytes(row)
			if !ok {
				return result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			s.payload = saturatedBytes(s.payload, payload)
			required, err := result.checkResultBudget(len(s.p.columns), result.RowCount+1, s.payload)
			if err != nil {
				return err
			}
			result.resultBytesUsed = required
			for col := range s.p.columns {
				cell := result.ownFileCell(cellFromScalar(row.values[col]))
				result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
			}
			result.RowCount++
			if result.RowCount == s.p.limit {
				return errFileExecutionStopped
			}
		}
	} else {
		var err error
		s.e.Result, err = s.p.fileRowResultInto(s.e.Result, part.rows, s.e.Options.Cancel)
		if err != nil {
			return err
		}
	}
	s.batch.advance()
	return nil
}

// appendFileRawOrderedResult materializes a validated primary-order batch
// straight from classified columns into the retained Result. All documents are
// parsed before the first cell is published, so a complex JSON shape can still
// decline to the structural executor without exposing partial output. This
// removes the intermediate fileRow header arena and its second scalar walk from
// the latency-sensitive 32/64/256-row path.
func (p *plan) appendFileRawOrderedResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	if predicateCovered {
		return p.appendFileRawCoveredResult(result, batch, w, payload, cells)
	}
	ctx, selected, complete, err := p.prepareFileRawRows(batch, w, predicateCovered)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return retained, true, false, err
		}
		rowPayload := int64(0)
		rowRetained := int64(fileRowStructBytes)
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			add := resultCellPayloadBytes(cellFromScalar(value))
			if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
				return retained, true, false,
					result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			rowPayload += add
			rowRetained = saturatedBytes(rowRetained, scalarBytes(value))
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(
			len(p.columns), result.RowCount+1, nextPayload,
		)
		if err != nil {
			return retained, true, false, err
		}
		result.resultBytesUsed = required
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			cell := result.ownFileCell(cellFromScalar(value))
			result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
		}
		*payload = nextPayload
		retained = saturatedBytes(retained, rowRetained)
		result.RowCount++
		if result.RowCount == p.limit {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// appendFileRawCoveredResult projects a batch whose native primary bounds
// already prove the complete predicate. It classifies only the values returned
// to the client and immediately copies each cell into Result ownership, instead
// of building full scalar columns for a predicate that will not run.
func (p *plan) appendFileRawCoveredResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	_, complete, err := p.extractFileRawColumns(batch, w)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	textNeed := 0
	for _, column := range p.columns {
		if column.value < 0 {
			continue
		}
		need, err := escapedTextBytesCancelable(w.raws[column.value], w.cancel)
		if err != nil {
			return 0, true, false, err
		}
		textNeed += need
	}
	if err := w.admitDecodedText(textNeed); err != nil {
		return 0, true, false, err
	}
	w.text = w.text[:0]
	if cap(w.text) < textNeed {
		w.text = make([]byte, 0, growCap(cap(w.text), textNeed))
	}
	rowCells := resize((*cells)[:0], len(p.columns))
	*cells = rowCells
	defer clear(rowCells)
	for row := range batch.docs.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return retained, true, false, err
		}
		rowPayload := int64(0)
		for col, column := range p.columns {
			value := scalar{kind: kindNull}
			if column.value >= 0 {
				value = classifyRawInto(w.raws[column.value][row], &w.text)
			}
			cell := cellFromScalar(value)
			add := resultCellPayloadBytes(cell)
			if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
				return retained, true, false,
					result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			rowPayload += add
			rowCells[col] = cell
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(
			len(p.columns), result.RowCount+1, nextPayload,
		)
		if err != nil {
			return retained, true, false, err
		}
		result.resultBytesUsed = required
		for col, cell := range rowCells {
			result.Columns[col].Cells = append(
				result.Columns[col].Cells, result.ownFileCell(cell),
			)
		}
		*payload = nextPayload
		retained = saturatedBytes(
			retained,
			int64(fileRowStructBytes+len(p.columns)*scalarStructBytes)+rowPayload,
		)
		result.RowCount++
		if result.RowCount == p.limit {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// makeFileRawRowsPartial runs the synchronous small-page lane directly over
// validated JSON bytes when every referenced path is one top-level member. It
// preserves the complete compiled predicate; only the temporary Segment and
// its structural tape are omitted. Unsupported roots and escaped object keys
// decline before any result row is published, so the ordinary path remains
// authoritative for the full JSON Pointer surface.
func (p *plan) makeFileRawRowsPartial(
	batch fileBatch,
	w *Workspace,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
) (filePartial, bool) {
	part := filePartial{seq: batch.seq}
	ctx, selected, complete, err := p.prepareFileRawRows(
		batch, w, mode == filePartialOrderedCovered,
	)
	if !complete {
		return part, false
	}
	if err != nil {
		part.err = err
		return part, true
	}
	return p.makeFileRowsPartial(part, selected, ctx, batch, slot, arena, mode, w), true
}

// prepareFileRawRows extracts and classifies a synchronous validated batch.
// It performs all fallible shape checks before a caller publishes any cells,
// which lets the ordered result lane materialize directly without losing the
// ordinary Segment fallback for uncommon JSON shapes.
func (p *plan) prepareFileRawRows(
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
) (*execCtx, []int, bool, error) {
	ctx, complete, err := p.extractFileRawColumns(batch, w)
	if !complete || err != nil {
		return nil, nil, complete, err
	}
	rows := batch.docs.Len()
	ctx.values = resize(ctx.values, len(p.valuePaths))
	classify := func(cols []int, text *[]byte) error {
		need := 0
		for _, col := range cols {
			escaped, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
			if err != nil {
				return err
			}
			need += escaped
		}
		return ctx.classifyColumns(p, cols, text, need, false, w)
	}
	w.text, w.lateText = w.text[:0], w.lateText[:0]
	if err := classify(p.filterCols, &w.text); err != nil {
		return nil, nil, true, err
	}
	if err := classify(p.lateCols, &w.lateText); err != nil {
		return nil, nil, true, err
	}
	var selected []int
	if predicateCovered {
		selected = w.selected[:0]
		for row := range rows {
			selected = append(selected, row)
		}
		w.selected = selected
	} else {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return nil, nil, true, err
		}
	}
	if err := w.eval.firstError(); err != nil {
		return nil, nil, true, err
	}
	return ctx, selected, true, nil
}

func (p *plan) extractFileRawColumns(
	batch fileBatch,
	w *Workspace,
) (*execCtx, bool, error) {
	if len(p.valuePaths) == 0 {
		return nil, false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return nil, false, nil
		}
	}

	rows := batch.docs.Len()
	w.raws = resize(w.raws, len(p.valuePaths))
	for col := range p.valuePaths {
		raws := resize(w.raws[col], rows)
		clear(raws)
		w.raws[col] = raws
	}
	for row := range rows {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return nil, true, err
		}
		if !rawTopLevelScalars(batch.docs.Doc(row), p.valuePaths, w.raws, row) {
			return nil, false, nil
		}
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, rows
	return ctx, true, nil
}

func (p *plan) makeFileRowsPartial(
	part filePartial,
	selected []int,
	ctx *execCtx,
	batch fileBatch,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
	w *Workspace,
) filePartial {
	if len(p.order) != 0 && mode != filePartialOrdered && mode != filePartialOrderedCovered {
		if p.hasLimit && p.limit < len(selected) {
			var err error
			selected, err = topNFuncCancelable(selected, p.limit, w.cancel, func(a, b int) int {
				if c := p.compareRows(ctx, a, b); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			if err != nil {
				part.err = err
				return part
			}
		} else {
			if err := w.checkCanceled(); err != nil {
				part.err = err
				return part
			}
			slices.SortStableFunc(selected, func(a, b int) int { return p.compareRows(ctx, a, b) })
			if err := w.checkCanceled(); err != nil {
				part.err = err
				return part
			}
		}
	}
	if p.hasLimit {
		keep := p.limit
		if len(p.order) == 0 || part.reader != nil && part.reader.job.orderedLimit {
			keep -= part.before + len(part.rows) // the first rows are the result
		}
		selected = selected[:min(len(selected), max(keep, 0))]
	}
	// Reserve the whole batch's scalar-header slab before handing out the
	// first row. Growing it a row at a time leaves every superseded array live
	// through the rows already pointing into it.
	order := p.order
	if mode != filePartialDetached {
		order = nil
	}
	headsPerRow := len(p.columns) + len(order)
	if headsPerRow != 0 && len(selected) > int(^uint(0)>>1)/headsPerRow {
		part.err = fmt.Errorf("query: durable result scalar arena overflows int")
		return part
	}
	if err := arena.reserveHeads(len(selected) * headsPerRow); err != nil {
		part.err = err
		return part
	}
	prev := slot.rows
	rows := prev[:len(part.rows)]
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			part.err = err
			return part
		}
		r := fileRow{ordinal: batch.base + uint64(row)}
		var used int64
		var arenaErr error
		if mode != filePartialDetached {
			r.values, arenaErr = arena.takeHeads(len(p.columns))
			if arenaErr != nil {
				part.err = arenaErr
				return part
			}
			for col := range p.columns {
				r.values[col] = scalar{}
				if p.columns[col].value >= 0 {
					r.values[col] = ctx.values[p.columns[col].value][row]
				}
				used += scalarBytes(r.values[col])
			}
		} else {
			r.values, used, arenaErr = ownScalars(arena, ctx, row, p.columns, order, nil)
		}
		if arenaErr != nil {
			part.err = arenaErr
			return part
		}
		r.order = r.values[len(p.columns):len(r.values):len(r.values)]
		r.values = r.values[:len(p.columns):len(p.columns)]
		part.bytes += fileRowStructBytes + used
		rows = append(rows, r)
		if part.reader != nil && part.bytes >= part.reader.job.opts.batchBytes && at+1 < len(selected) {
			slot.rows, part.rows = rows, rows
			if err := part.reader.handOver(&part); err != nil {
				part.err = err
				return part
			}
			prev, rows, arena = slot.rows, slot.rows[:0], part.reader.arena
		}
	}
	clearTail(prev, len(rows))
	slot.rows, part.rows = rows, rows
	return part
}

func (p *plan) fileStreamLimit() int {
	if p.hasLimit {
		return p.limit
	}
	return int(^uint(0) >> 1)
}

// runFileSmallAgg executes bounded single-table grouped or scalar aggregate
// queries directly over validated raw JSON candidate rows without building a
// temporary Segment or structural tape. It declines cleanly (before publishing
// any result) when paths are nested, keys are escaped, or the batch exceeds
// byte limits so the general spill-capable executor remains authoritative.
func (p *plan) runFileSmallAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	masks []store.Mask,
	opts normalizedFileOptions,
	stats *ExecStats,
) (bool, error) {
	if len(p.valuePaths)+len(p.numPaths) == 0 {
		return false, nil
	}
	if opts.batchRows > 0 && stats.CandidateRows > uint64(opts.batchRows) {
		return false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	for _, path := range p.numPaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, false, false, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	slot := &s.slots[0]
	slot.byKey.reset()
	clear(slot.groups)
	slot.groups = slot.groups[:0]
	slot.accs = resize(slot.accs, len(p.columns))
	resetAggs(slot.accs)
	s.arena.rewind()
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() {
		s.span = nil
		s.vrtSchema = nil
		slot.byKey.reset()
		clear(slot.groups)
		slot.groups = slot.groups[:0]
		clear(slot.accs)
		s.arena.rewind()
		clear(s.arena.heads)
		for i := range s.rawAllDst {
			clear(s.rawAllDst[i])
			s.rawAllDst[i] = s.rawAllDst[i][:0]
		}
		s.batch.advance()
		*stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if p.hasLimit && p.limit == 0 && p.singleRow {
		s.stats.Workers = 1
		return true, prepareResult(&e.Result, p, 0)
	}
	var err error
	if span != nil && masks != nil {
		e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(masks, span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else if span != nil {
		e.file.overflow, err = snapshot.RangeBoundsRawBuffer(span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else {
		e.file.overflow, err = snapshot.RangeMasksRawBuffer(masks, e.file.overflow[:0], s.row)
	}
	if errors.Is(err, errFileSmallDeclined) {
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if err != nil {
		return true, err
	}
	rows := s.batch.docs.Len()
	if rows > 0 {
		allPaths := append(s.rawAllPaths[:0], p.valuePaths...)
		numMap := resize(s.rawNumMap, len(p.numPaths))
		for i, np := range p.numPaths {
			found := -1
			for j := range allPaths {
				if allPaths[j].name == np.name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(allPaths)
				allPaths = append(allPaths, np)
			}
			numMap[i] = found
		}
		s.rawAllPaths, s.rawNumMap = allPaths, numMap
		allDst := resize(s.rawAllDst, len(allPaths))
		for col := range allPaths {
			dst := resize(allDst[col], rows)
			clear(dst)
			allDst[col] = dst
		}
		s.rawAllDst = allDst
		for row := range rows {
			if err := cancellationCheckpoint(s.work.cancel, row); err != nil {
				return true, err
			}
			if !rawTopLevelScalars(s.batch.docs.Doc(row), allPaths, allDst, row) {
				s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
				return false, nil
			}
		}
		w := &s.work
		ctx := &w.ctx
		ctx.s, ctx.rows = nil, rows
		w.raws = resize(w.raws, len(p.valuePaths))
		for col := range p.valuePaths {
			w.raws[col] = allDst[col][:rows]
		}
		ctx.values = resize(ctx.values, len(p.valuePaths))
		classify := func(cols []int, text *[]byte) error {
			need := 0
			for _, col := range cols {
				escaped, cerr := escapedTextBytesCancelable(w.raws[col], w.cancel)
				if cerr != nil {
					return cerr
				}
				need += escaped
			}
			return ctx.classifyColumns(p, cols, text, need, false, w)
		}
		w.text, w.lateText = w.text[:0], w.lateText[:0]
		if err := classify(p.filterCols, &w.text); err != nil {
			return true, err
		}
		if err := classify(p.lateCols, &w.lateText); err != nil {
			return true, err
		}
		ctx.nums = resize(ctx.nums, len(p.numPaths))
		for i := range p.numPaths {
			ctx.nums[i], err = numericRawsCancelable(ctx.nums[i], allDst[numMap[i]][:rows], w.cancel)
			if err != nil {
				return true, err
			}
		}
		part := filePartial{seq: 0}
		if p.singleRow {
			part.accs = slot.accs
		}
		part = p.reduceFilePartial(part, s.batch, w, slot, &s.arena, &e.Workspace.aggregateBudget, filePartialDetached)
		s.stats.Batches = 1
		s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
		if part.err != nil {
			return true, part.err
		}
		if p.grouped {
			e.Result, err = p.fileGroupResultInto(e.Result, part.groups, &e.Workspace)
			if err != nil {
				return true, err
			}
			s.stats.Workers = 1
			return true, s.work.checkCanceled()
		}
	}
	s.stats.Workers = 1
	if p.grouped {
		e.Result, err = p.fileGroupResultInto(e.Result, nil, &e.Workspace)
		if err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace); err != nil {
		return true, err
	}
	return true, s.work.checkCanceled()
}

// tryRunFileMasksProjected executes a bounded single-table masked query by
// decoding ONLY referenced column streams directly from each
// CompactPrimaryStripeView without reconstructing untouched columns or
// re-parsing JSON documents. Falls back cleanly (before publishing any result)
// when any selected leaf has overlay records, overflow rows, union shapes,
// escaped strings/keys, or duplicate top-level keys.
func readVRT1CompactPointValue(vrt *durable.TypedTupleSchema, raw []byte, colIdx int) (storeio.CompactPointValue, bool) {
	if colIdx < 0 {
		return storeio.CompactPointValue{Kind: storeio.CompactPointMissing}, true
	}
	kind, err := vrt.ColumnKind(colIdx)
	if err != nil {
		return storeio.CompactPointValue{}, false
	}
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v, isNull, rerr := durable.ReadTypedInt64(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointInt64, IntVal: v}, true
	case durable.TypedColBool:
		b, isNull, rerr := durable.ReadTypedBool(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointBool, BoolVal: b}, true
	case durable.TypedColText:
		t, isNull, rerr := durable.ReadTypedText(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointString, Text: t}, true
	default:
		return storeio.CompactPointValue{}, false
	}
}

func (p *plan) tryRunFileMasksProjected(
	e *Exec,
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	masks []store.Mask,
	opts normalizedFileOptions,
	stats *ExecStats,
) (bool, error) {
	vrtSchema := snapshot.TypedTupleSchema()
	if len(p.valuePaths)+len(p.numPaths) == 0 || (p.hasLimit && p.limit == 0) {
		return false, nil
	}
	if opts.batchRows > 0 && stats.CandidateRows > uint64(opts.batchRows) {
		return false, nil
	}
	if !snapshot.HasDocuments() {
		return false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	for _, path := range p.numPaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	if s.maskBatchFn == nil {
		s.maskBatchFn = s.onMaskProjectedBatch
		s.maskAggBatchFn = s.onMaskProjectedAggBatch
		s.maskGroupBatchFn = s.onMaskProjectedGroupAggBatch
		s.maskRawFn = s.onMaskProjectedRaw
	}
	coveredEq := e.Workspace.storeCoveredEqCols
	coveredSame := s.maskProjCoveredN == len(coveredEq)
	if coveredSame {
		for i := range coveredEq {
			if s.maskProjCovered[i] != coveredEq[i] {
				coveredSame = false
				break
			}
		}
	}
	// Decide whether a column can be omitted because an exact index prefix already proved col = const.
	isSkippedPredOnlyCol := func(vpIdx int) bool {
		if !p.singleRow && !p.grouped {
			return false
		}
		if len(coveredEq) == 0 || !isCoveredEqCol(p.valuePaths[vpIdx].indexPath(), coveredEq) {
			return false
		}
		// Never skip a column referenced by SELECT, GROUP BY, or ORDER BY.
		for _, gc := range p.groupCols {
			if gc == vpIdx {
				return false
			}
		}
		for _, col := range p.columns {
			if col.value == vpIdx {
				return false
			}
		}
		// Verify p.where references vpIdx only in top-level AND equality conjuncts with safe literals.
		return predOnlySafeEqOnCol(p.where, vpIdx)
	}
	if s.maskProjPlan != p || !coveredSame || s.maskProjMode != 1 {
		keys := s.maskProjKeys[:0]
		valMap := resize(s.maskValColMap, len(p.valuePaths))
		valRaw := resize(s.maskValNeedsRaw, len(p.valuePaths))
		for i, vp := range p.valuePaths {
			if isSkippedPredOnlyCol(i) {
				valMap[i] = -1
				valRaw[i] = false
				continue
			}
			name := vp.name
			found := -1
			for j := range keys {
				if keys[j] == name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(keys)
				keys = append(keys, name)
			}
			valMap[i] = found
			valRaw[i] = predicateNeedsRaw(p.where, i)
		}
		numMap := resize(s.maskNumColMap, len(p.numPaths))
		numRaw := resize(s.maskNumNeedsRaw, len(p.numPaths))
		for i, np := range p.numPaths {
			name := np.name
			found := -1
			for j := range keys {
				if keys[j] == name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(keys)
				keys = append(keys, name)
			}
			numMap[i] = found
			numRaw[i] = false
		}
		if len(keys) == 0 || len(keys) > 64 {
			return false, nil
		}
		s.maskProjPlan = p
		s.maskProjKeys = keys
		s.maskValColMap = valMap
		s.maskNumColMap = numMap
		s.maskValNeedsRaw = valRaw
		s.maskNumNeedsRaw = numRaw
		s.maskProjCoveredN = len(coveredEq)
		copy(s.maskProjCovered[:], coveredEq)
		s.maskProjMode = 1
	}

	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, false, false, 0
	s.maskText = s.maskText[:0]
	s.maskSpans = s.maskSpans[:0]
	s.maskNumSpans = s.maskNumSpans[:0]
	s.maskRows = 0
	s.maskFellBack = false
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	w := &s.work
	ctx := &w.ctx
	ctx.s = nil
	ctx.values = resize(ctx.values, len(p.valuePaths))
	for i := range ctx.values {
		ctx.values[i] = ctx.values[i][:0]
	}
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for i := range ctx.nums {
		ctx.nums[i].vals = ctx.nums[i].vals[:0]
		ctx.nums[i].i64 = ctx.nums[i].i64[:0]
		ctx.nums[i].nulls = ctx.nums[i].nulls[:0]
		ctx.nums[i].rows = 0
		ctx.nums[i].hasNulls = false
		ctx.nums[i].denseInt = false
	}
	slot := &s.slots[0]
	slot.byKey.reset()
	clear(slot.groups)
	slot.groups = slot.groups[:0]
	slot.accs = resize(slot.accs, len(p.columns))
	resetAggs(slot.accs)
	s.arena.rewind()
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() {
		s.span = nil
		s.vrtSchema = nil
		slot.byKey.reset()
		clear(slot.groups)
		slot.groups = slot.groups[:0]
		clear(slot.accs)
		s.arena.rewind()
		clear(s.arena.heads)
		for i := range ctx.values {
			clear(ctx.values[i])
			ctx.values[i] = ctx.values[i][:0]
		}
		for i := range ctx.nums {
			clear(ctx.nums[i].vals)
			ctx.nums[i].vals = ctx.nums[i].vals[:0]
		}
		*stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()

	var lower, upper []byte
	var lowerExclusive bool
	if span != nil {
		lower, upper, lowerExclusive = span.lower, span.upper, span.lowerExclusive
	}
	withKeys := span != nil && span.keep.filter != nil
	var err error
	if fusedAgg, aggOK := compileMaskSingleRowAgg(p, s.maskValColMap, s.maskNumColMap, coveredEq); aggOK {
		s.maskAgg = fusedAgg
		clear(s.maskAggCounts[:fusedAgg.colCount])
		clear(s.maskAggSums[:fusedAgg.colCount])
		clear(s.maskAggNumN[:fusedAgg.colCount])
		if vrtSchema != nil {
			var vrtCols [64]int
			for i, name := range s.maskProjKeys {
				vrtCols[i] = vrtSchema.ColumnIndex(name)
			}
			agg := &s.maskAgg
			filterKeys := s.span != nil && s.span.keep.filter != nil
			e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(
				masks, lower, upper, e.file.overflow[:0], lowerExclusive,
				func(key, value []byte) error {
					if err := s.work.checkCanceled(); err != nil {
						return err
					}
					if filterKeys && !s.span.kept(key) {
						return nil
					}
					if !durable.IsTypedTuple(value) {
						s.maskFellBack = true
						return errFileSmallDeclined
					}
					s.maskRows++
					for pi := range agg.predCount {
						cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[agg.preds[pi].col])
						if !ok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						m, mok := evalMaskAggPred(&agg.preds[pi], cv)
						if !mok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if !m {
							return nil
						}
					}
					for c := range agg.colCount {
						if agg.aggKind[c] == aggCount {
							colIdx := agg.aggCol[c]
							if colIdx < 0 {
								s.maskAggCounts[c]++
							} else {
								cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[colIdx])
								if !ok {
									s.maskFellBack = true
									return errFileSmallDeclined
								}
								if cv.Kind != storeio.CompactPointNull && cv.Kind != storeio.CompactPointMissing {
									s.maskAggCounts[c]++
								}
							}
							continue
						}
						cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[agg.aggCol[c]])
						if !ok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
							cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
							continue
						}
						if cv.Kind != storeio.CompactPointInt64 {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if s.maskAggNumN[c] == 0 {
							s.maskAggSums[c] = cv.IntVal
							s.maskAggNumN[c] = 1
						} else {
							sum, aok := checkedAddInt64(s.maskAggSums[c], cv.IntVal)
							if !aok {
								s.maskFellBack = true
								return errFileSmallDeclined
							}
							s.maskAggSums[c] = sum
							s.maskAggNumN[c]++
						}
					}
					return nil
				},
			)
		} else {
			e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
				masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
				s.maskProject(), e.file.overflow[:0], s.maskAggBatchFn, s.maskRawFn,
			)
		}
		if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
			s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
			return false, nil
		}
		if err != nil {
			return true, err
		}
		rows := s.maskRows
		s.stats.RowsScanned = uint64(rows)
		s.stats.PeakBatchRows = rows
		s.stats.Workers = 1
		s.stats.Batches = 1
		for c := range fusedAgg.colCount {
			if fusedAgg.aggKind[c] == aggCount {
				slot.accs[c].count = s.maskAggCounts[c]
			} else if s.maskAggNumN[c] > 0 {
				slot.accs[c].flags = aggFlagInlineSum
				slot.accs[c].smallCoeff = s.maskAggSums[c]
				slot.accs[c].smallScale = 0
				slot.accs[c].numN = s.maskAggNumN[c]
			}
		}
		if err := prepareResult(&e.Result, p, 1); err != nil {
			return true, err
		}
		if err := p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace); err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	if vrtSchema != nil {
		return false, nil
	}
	if fusedGrp, grpOK := compileMaskGroupAgg(p, s.maskValColMap, s.maskNumColMap, coveredEq); grpOK {
		if s.maskGroup == nil {
			s.maskGroup = &maskGroupAggState{}
		}
		s.maskGroup.plan = fusedGrp
		s.maskGroup.reset()
		e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
			masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
			s.maskProject(), e.file.overflow[:0], s.maskGroupBatchFn, s.maskRawFn,
		)
		if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
			s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
			return false, nil
		}
		if err != nil {
			return true, err
		}
		s.stats.RowsScanned = uint64(s.maskRows)
		s.stats.PeakBatchRows = s.maskRows
		s.stats.Workers = 1
		s.stats.Batches = 1
		if err := p.fillMaskGroupResult(&e.Result, s.maskGroup, e.Options.Cancel); err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	// If any valuePath was skipped as covered-eq and neither fused path accepted
	// the plan, decline cleanly rather than reading valMap[i] == -1.
	for _, m := range s.maskValColMap {
		if m < 0 {
			return false, nil
		}
	}
	e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
		masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
		s.maskProject(), e.file.overflow[:0], s.maskBatchFn, s.maskRawFn,
	)
	if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if err != nil {
		return true, err
	}

	rows := s.maskRows
	ctx.rows = rows
	s.stats.RowsScanned = uint64(rows)
	s.stats.PeakBatchRows = rows
	s.stats.Workers = 1
	s.stats.Batches = 1

	if rows == 0 {
		switch {
		case p.grouped:
			e.Result, err = p.fileGroupResultInto(e.Result, nil, &e.Workspace)
			return true, err
		case p.singleRow:
			if err := prepareResult(&e.Result, p, 1); err != nil {
				return true, err
			}
			return true, p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace)
		default:
			return true, prepareResult(&e.Result, p, 0)
		}
	}

	// Resolve deferred string/raw spans now that s.maskText has finished growing.
	w.text = w.text[:0]
	for i := range s.maskSpans {
		sp := s.maskSpans[i]
		raw := s.maskText[sp.start:sp.end:sp.end]
		if sp.isStr {
			ctx.values[sp.col][sp.row] = scalar{
				kind: kindString,
				sval: byteview.String(raw[1 : len(raw)-1]),
				raw:  raw,
			}
		} else {
			ctx.values[sp.col][sp.row] = classifyRawInto(vibejson.RawValue{Src: raw}, &w.text)
		}
	}
	for i := range s.maskNumSpans {
		sp := s.maskNumSpans[i]
		raw := s.maskText[sp.start:sp.end:sp.end]
		ctx.nums[sp.col].vals[sp.row] = classifyRawInto(vibejson.RawValue{Src: raw}, &w.text)
	}
	for i := range ctx.nums {
		ctx.nums[i].rows = rows
	}

	mode := filePartialBorrowed
	if p.grouped || p.singleRow {
		mode = filePartialDetached
	}
	part := filePartial{seq: 0}
	if p.singleRow {
		part.accs = slot.accs
	}
	part = p.reduceFilePartial(part, fileBatch{seq: 0}, w, slot, &s.arena, &e.Workspace.aggregateBudget, mode)
	s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
	if part.err != nil {
		return true, part.err
	}
	switch {
	case p.grouped:
		e.Result, err = p.fileGroupResultInto(e.Result, part.groups, &e.Workspace)
	case p.singleRow:
		if err = prepareResult(&e.Result, p, 1); err == nil {
			err = p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace)
		}
	default:
		e.Result, err = p.fileRowResultInto(e.Result, part.rows, e.Options.Cancel)
	}
	if err != nil {
		return true, err
	}
	return true, s.work.checkCanceled()
}

func (s *fileSmallScan) onMaskProjectedRaw(_, _ []byte) error {
	s.maskFellBack = true
	return errFileSmallDeclined
}

func (s *fileSmallScan) onMaskProjectedBatch(sc *storeio.MaskProjectScratch) error {
	if err := s.work.checkCanceled(); err != nil {
		return err
	}
	nRows := sc.RowCount()
	if nRows == 0 {
		return nil
	}
	ctx := &s.work.ctx
	base := s.maskRows
	p := s.p
	filterKeys := s.span != nil && s.span.keep.filter != nil
	if !filterKeys {
		// Fast column-major path: matches sc.Col(col, ri) memory layout and
		// avoids per-cell slice capacity checks.
		end := base + nRows
		for ci := range p.valuePaths {
			dst := resize(ctx.values[ci], end)
			ctx.values[ci] = dst
			colIdx := s.maskValColMap[ci]
			needRaw := s.maskValNeedsRaw[ci]
			for ri := range nRows {
				cv := sc.Col(colIdx, ri)
				switch cv.Kind {
				case storeio.CompactPointInt64:
					if !needRaw {
						dst[base+ri] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
					} else {
						start := len(s.maskText)
						s.maskText = strconv.AppendInt(s.maskText, cv.IntVal, 10)
						s.maskSpans = append(s.maskSpans, maskProjectedSpan{
							col: ci, row: base + ri, start: start, end: len(s.maskText),
						})
						dst[base+ri] = scalar{}
					}
				case storeio.CompactPointString:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskSpans = append(s.maskSpans, maskProjectedSpan{
						col: ci, row: base + ri, start: start, end: len(s.maskText), isStr: true,
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointRaw:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskSpans = append(s.maskSpans, maskProjectedSpan{
						col: ci, row: base + ri, start: start, end: len(s.maskText),
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointNull:
					dst[base+ri] = scalar{kind: kindNull, raw: nullBytes}
				case storeio.CompactPointBool:
					if cv.BoolVal {
						dst[base+ri] = scalar{kind: kindBool, bval: true, raw: trueBytes}
					} else {
						dst[base+ri] = scalar{kind: kindBool, bval: false, raw: falseBytes}
					}
				default:
					dst[base+ri] = scalar{}
				}
			}
		}
		for ni := range p.numPaths {
			dst := resize(ctx.nums[ni].vals, end)
			ctx.nums[ni].vals = dst
			colIdx := s.maskNumColMap[ni]
			for ri := range nRows {
				cv := sc.Col(colIdx, ri)
				switch cv.Kind {
				case storeio.CompactPointInt64:
					dst[base+ri] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
				case storeio.CompactPointString:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
						col: ni, row: base + ri, start: start, end: len(s.maskText), isStr: true,
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointRaw:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
						col: ni, row: base + ri, start: start, end: len(s.maskText),
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointNull:
					dst[base+ri] = scalar{kind: kindNull, raw: nullBytes}
				case storeio.CompactPointBool:
					if cv.BoolVal {
						dst[base+ri] = scalar{kind: kindBool, bval: true, raw: trueBytes}
					} else {
						dst[base+ri] = scalar{kind: kindBool, bval: false, raw: falseBytes}
					}
				default:
					dst[base+ri] = scalar{}
				}
			}
		}
		s.maskRows = end
		return nil
	}
	kept := 0
	for ri := range nRows {
		if !s.span.kept(sc.Key(ri)) {
			continue
		}
		rowIdx := base + kept
		kept++
		for ci := range p.valuePaths {
			cv := sc.Col(s.maskValColMap[ci], ri)
			scVal, needSpan, isStr, spanRaw := convertMaskPointValue(cv, s.maskValNeedsRaw[ci], &s.maskText)
			if needSpan {
				s.maskSpans = append(s.maskSpans, maskProjectedSpan{
					col: ci, row: rowIdx, start: spanRaw.start, end: spanRaw.end, isStr: isStr,
				})
			}
			ctx.values[ci] = append(ctx.values[ci], scVal)
		}
		for ni := range p.numPaths {
			cv := sc.Col(s.maskNumColMap[ni], ri)
			scVal, needSpan, isStr, spanRaw := convertMaskPointValue(cv, false, &s.maskText)
			if needSpan {
				s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
					col: ni, row: rowIdx, start: spanRaw.start, end: spanRaw.end, isStr: isStr,
				})
			}
			ctx.nums[ni].vals = append(ctx.nums[ni].vals, scVal)
		}
	}
	s.maskRows = base + kept
	return nil
}

type rawSpanRange struct{ start, end int }

func convertMaskPointValue(
	cv storeio.CompactPointValue,
	needsRaw bool,
	textBuf *[]byte,
) (scalar, bool, bool, rawSpanRange) {
	switch cv.Kind {
	case storeio.CompactPointMissing:
		return scalar{}, false, false, rawSpanRange{}
	case storeio.CompactPointNull:
		return scalar{kind: kindNull, raw: nullBytes}, false, false, rawSpanRange{}
	case storeio.CompactPointBool:
		if cv.BoolVal {
			return scalar{kind: kindBool, bval: true, raw: trueBytes}, false, false, rawSpanRange{}
		}
		return scalar{kind: kindBool, bval: false, raw: falseBytes}, false, false, rawSpanRange{}
	case storeio.CompactPointInt64:
		if !needsRaw {
			return scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}, false, false, rawSpanRange{}
		}
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, cv.IntVal, 10)
		return scalar{}, true, false, rawSpanRange{start: start, end: len(*textBuf)}
	case storeio.CompactPointString:
		start := len(*textBuf)
		*textBuf = append(*textBuf, cv.Raw...)
		return scalar{}, true, true, rawSpanRange{start: start, end: len(*textBuf)}
	case storeio.CompactPointRaw:
		start := len(*textBuf)
		*textBuf = append(*textBuf, cv.Raw...)
		return scalar{}, true, false, rawSpanRange{start: start, end: len(*textBuf)}
	default:
		return scalar{}, false, false, rawSpanRange{}
	}
}

// tryRunFileOrderedIndexTopK executes single-table ORDER BY ... LIMIT K
// queries directly over a matching composite exact index in ASC or DESC order,
// stopping immediately once K rows satisfy the full predicate. Returns
// handled=false (leaving e.Result untouched) on any ineligible plan, NULL/truncated/mixed-type order key, non-unique tie split, or projection
// fallback.
func (p *plan) tryRunFileOrderedIndexTopK(
	e *Exec,
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	if len(p.valuePaths) == 0 || len(p.order) == 0 || !p.hasLimit || p.limit <= 0 ||
		p.limit > fileSmallMaxRows || p.where == nil || len(p.numPaths) != 0 {
		return Result{}, ExecStats{}, false, nil
	}
	if !snapshot.HasDocuments() {
		return Result{}, ExecStats{}, false, nil
	}
	dir := p.order[0].dir
	for _, ord := range p.order {
		if ord.dir != dir || ord.value < 0 || ord.value >= len(p.valuePaths) {
			return Result{}, ExecStats{}, false, nil
		}
	}
	desc := dir.descending()
	nullsFirst := dir.nullsFirst()
	for _, vp := range p.valuePaths {
		if _, ok := rawTopLevelPathName(vp); !ok {
			return Result{}, ExecStats{}, false, nil
		}
	}
	// Check every output column is a plain value reference (no computed expr).
	for _, col := range p.columns {
		if col.agg != aggNone || col.value >= len(p.valuePaths) {
			return Result{}, ExecStats{}, false, nil
		}
	}

	// Match a ready composite exact index: [m equality cols] + [len(p.order) order cols].
	e.Workspace.storeIndexes = snapshot.AppendIndexes(e.Workspace.storeIndexes[:0])
	indexes := e.Workspace.storeIndexes
	bestIdxPos := -1
	bestPrefixLen := 0
	var bestPrefix [store.MaxIndexColumns]vibejson.Index
	var curPrefix [store.MaxIndexColumns]vibejson.Index
	for ii := range indexes {
		idx := &indexes[ii]
		if idx.Kind != store.IndexExact || idx.State != store.IndexReady || int(idx.ColumnCount) < 1+len(p.order) {
			continue
		}
		maxPrefix := int(idx.ColumnCount) - len(p.order)
		m := 0
		for m < maxPrefix {
			v, _, ok := p.where.findEquality(idx.Columns[m], p.valuePaths, &e.Workspace)
			if !ok {
				break
			}
			curPrefix[m] = v
			m++
		}
		if m == 0 {
			continue
		}
		matchedOrder := true
		for j, ord := range p.order {
			if idx.Columns[m+j] != p.valuePaths[ord.value].indexPath() {
				matchedOrder = false
				break
			}
		}
		if !matchedOrder {
			continue
		}
		if bestIdxPos < 0 || m > bestPrefixLen ||
			(m == bestPrefixLen && idx.ColumnCount < indexes[bestIdxPos].ColumnCount) {
			bestIdxPos = ii
			bestPrefixLen = m
			bestPrefix = curPrefix
		}
	}
	if bestIdxPos < 0 {
		return Result{}, ExecStats{}, false, nil
	}

	// Optional trailing range bound on index.Columns[bestPrefixLen] (includes
	// sound keyset OR upper/lower bounds from candidates_mask.go).
	var idxSpan store.IndexRange
	if bestPrefixLen < int(indexes[bestIdxPos].ColumnCount) {
		if sp, ok := findRangeBoundsNoAlloc(p.where, indexes[bestIdxPos].Columns[bestPrefixLen], p.valuePaths, &e.Workspace); ok {
			idxSpan = sp
		}
	}

	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	if s.topKRowFn == nil {
		s.topKRowFn = s.onOrderedTopKRow
	}
	if s.topKDirectRowFn == nil {
		s.topKDirectRowFn = s.onOrderedTopKRowDirect
	}
	if s.maskProjPlan != p || s.maskProjMode != 2 || s.topKPrefixIdx != bestIdxPos || s.topKPrefixLen != bestPrefixLen ||
		len(s.topKConst) != len(p.valuePaths) || len(s.topKIsConst) != len(p.valuePaths) {
		keys := s.maskProjKeys[:0]
		valMap := resize(s.maskValColMap, len(p.valuePaths))
		valRaw := resize(s.maskValNeedsRaw, len(p.valuePaths))
		isConst := resize(s.topKIsConst, len(p.valuePaths))
		constVals := resize(s.topKConst, len(p.valuePaths))
		clear(isConst)
		clear(constVals)
		for i, vp := range p.valuePaths {
			needRaw := predicateNeedsRaw(p.where, i)
			valRaw[i] = needRaw
			// Columns proven equal to a constant by the matched exact index
			// prefix do not need to be decoded from each compact primary leaf.
			if !needRaw {
				pName := vp.indexPath()
				covered := false
				for m := range bestPrefixLen {
					if indexes[bestIdxPos].Columns[m] == pName {
						isConst[i] = true
						valMap[i] = -1
						covered = true
						break
					}
				}
				if covered {
					continue
				}
			}
			name := vp.name
			found := -1
			for j := range keys {
				if keys[j] == name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(keys)
				keys = append(keys, name)
			}
			valMap[i] = found
		}
		if len(keys) == 0 || len(keys) > 64 {
			return Result{}, ExecStats{}, false, nil
		}
		s.maskProjPlan = p
		s.topKPrefixIdx = bestIdxPos
		s.topKPrefixLen = bestPrefixLen
		s.maskProjKeys = keys
		s.maskValColMap = valMap
		s.maskValNeedsRaw = valRaw
		s.topKIsConst = isConst
		s.topKConst = constVals
		orderKeyCols := resize(s.topKOrderCols, len(keys))
		for ki, kname := range keys {
			orderKeyCols[ki] = -1
			for j := range p.order {
				if indexes[bestIdxPos].Columns[bestPrefixLen+j] == "/"+kname &&
					topKPathHasStringCmp(p.where, p.valuePaths, "/"+kname) {
					orderKeyCols[ki] = j
					break
				}
			}
		}
		s.topKOrderCols = orderKeyCols
		s.maskProjMode = 2
	}
	// Refresh constant scalars on every call so parameterized plans never reuse stale bounds.
	s.topKConstBuf = s.topKConstBuf[:0]
	for i, vp := range p.valuePaths {
		if !s.topKIsConst[i] {
			continue
		}
		pName := vp.indexPath()
		for m := range bestPrefixLen {
			if indexes[bestIdxPos].Columns[m] == pName {
				s.topKConst[i] = classifyRawInto(vibejson.RawValue{Src: bestPrefix[m].Src}, &s.topKConstBuf)
				break
			}
		}
	}
	// Compile flat direct CompactPointValue predicate (dropping prefix-proven
	// equalities and short-circuiting OR/AND branches).
	s.topKPredNodes = s.topKPredNodes[:0]
	s.topKPredRoot = s.compileTopKPred(p.where)

	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, stats, n, false, false, 0
	s.span = span
	s.topKOutRows = 0
	s.topKOutCols = len(p.columns)
	s.topKOutCells = s.topKOutCells[:0]
	s.topKOutSpans = s.topKOutSpans[:0]
	s.topKOutText = s.topKOutText[:0]
	directResult := p.limit > 0 && p.limit <= 1024
	if directResult {
		if err := prepareResult(&e.Result, p, p.limit); err != nil {
			return Result{}, ExecStats{}, true, err
		}
	}
	s.topKRowSlots = resize(s.topKRowSlots, len(p.valuePaths))
	s.topKRowVals = resize(s.topKRowVals, len(p.valuePaths))
	for i := range p.valuePaths {
		s.topKRowVals[i] = s.topKRowSlots[i : i+1 : i+1]
	}
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	defer func() {
		clear(s.topKRowSlots)
		if !directResult {
			clear(s.topKOutCells)
		}
		s.topKOutCells = s.topKOutCells[:0]
		s.topKOutSpans = s.topKOutSpans[:0]
		s.span = nil
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()

	var lower, upper []byte
	var lowerExclusive bool
	if span != nil {
		lower, upper, lowerExclusive = span.lower, span.upper, span.lowerExclusive
	}
	rowFn := s.topKRowFn
	if directResult {
		rowFn = s.topKDirectRowFn
	}
	hasOrderCovered := false
	for _, oc := range s.topKOrderCols {
		if oc >= 0 && oc < len(p.order) {
			hasOrderCovered = true
			break
		}
	}
	s.topKSubfields = s.topKSubfields[:0]
	if s.topKPredRoot >= 0 && !hasOrderCovered {
		var outMask uint64
		for col := range s.topKOutCols {
			vc := p.columns[col].value
			if vc >= 0 && vc < len(s.maskValColMap) {
				if mi := s.maskValColMap[vc]; mi >= 0 && mi < 64 {
					outMask |= uint64(1) << uint(mi)
				}
			}
		}
		var colUses [64]uint8
		var stack [32]int
		sp := 1
		stack[0] = s.topKPredRoot
		var liveLeaves [32]int
		nLeaves := 0
		walkOK := true
		for sp > 0 && walkOK {
			sp--
			ni := stack[sp]
			nd := &s.topKPredNodes[ni]
			if nd.op == topKPredAnd || nd.op == topKPredOr {
				for k := range nd.kidCount {
					if sp >= len(stack) {
						walkOK = false
						break
					}
					stack[sp] = nd.firstKid + k
					sp++
				}
				continue
			}
			if nd.colIdx >= 0 && nd.colIdx < 64 {
				colUses[nd.colIdx]++
			}
			if nLeaves >= len(liveLeaves) {
				walkOK = false
				break
			}
			liveLeaves[nLeaves] = ni
			nLeaves++
		}
		if walkOK {
			for _, ni := range liveLeaves[:nLeaves] {
				nd := &s.topKPredNodes[ni]
				if nd.op != topKPredContains || !nd.hasFlat || nd.colIdx < 0 || nd.colIdx >= 64 {
					continue
				}
				if outMask&(uint64(1)<<uint(nd.colIdx)) != 0 || colUses[nd.colIdx] != 1 {
					continue
				}
				if len(s.topKSubfields) < 4 {
					s.topKSubfields = append(s.topKSubfields, storeio.MaskSubfieldSpec{
						ColIdx: nd.colIdx,
						SubKey: nd.flatKey,
					})
				}
			}
		}
	}
	res, err := snapshot.VisitIndexPrefixOrderedTopKWithOptions(
		indexes[bestIdxPos].Name,
		bestPrefix[:bestPrefixLen],
		idxSpan,
		len(p.order),
		desc,
		nullsFirst,
		s.maskProjKeys,
		p.limit,
		lower, upper, lowerExclusive,
		durable.OrderedTopKOptions{
			SkipPrimaryKeys: span == nil || span.keep.filter == nil,
			OrderKeyCols:    s.topKOrderCols,
			Subfields:       s.topKSubfields,
		},
		s.orderedScratch(),
		rowFn,
	)
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if !res.Supported {
		if directResult {
			clearExecBorrowedViews(e)
		}
		return Result{}, ExecStats{}, false, nil
	}
	if err := s.work.eval.firstError(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	outRows := s.topKOutRows
	if directResult {
		for col := range s.topKOutCols {
			e.Result.Columns[col].Cells = e.Result.Columns[col].Cells[:outRows]
		}
		e.Result.RowCount = outRows
	} else {
		if err := prepareResult(&e.Result, p, outRows); err != nil {
			return Result{}, ExecStats{}, true, err
		}
		// Resolve deferred string/raw spans now that s.topKOutText has finished growing.
		for i := range s.topKOutSpans {
			sp := s.topKOutSpans[i]
			raw := s.topKOutText[sp.start:sp.end:sp.end]
			if sp.isStr {
				s.topKOutCells[sp.row*s.topKOutCols+sp.col] = scalar{
					kind: kindString,
					sval: byteview.String(raw[1 : len(raw)-1]),
					raw:  raw,
				}
			} else {
				s.topKOutCells[sp.row*s.topKOutCols+sp.col] = classifyRawInto(vibejson.RawValue{Src: raw}, &s.work.text)
			}
		}
		numCols := s.topKOutCols
		for row := range outRows {
			base := row * numCols
			for col := range numCols {
				cell := cellFromScalar(s.topKOutCells[base+col])
				if err := e.Result.admitResultCell(cell); err != nil {
					return Result{}, ExecStats{}, true, err
				}
				e.Result.Columns[col].Cells[row] = e.Result.ownFileCell(cell)
			}
		}
	}
	stats.Workers = 1
	stats.IndexBounded = true
	stats.IndexLookups = 1
	stats.IndexPostingPages = res.IndexLeaves
	stats.RowsScanned = uint64(res.Scanned)
	stats.CandidateRows = uint64(res.Scanned)
	stats.CandidateChunks = res.PrimaryBuckets
	stats.Batches = 1
	stats.PeakBatchRows = 1
	return e.Result, stats, true, s.work.checkCanceled()
}

func (s *fileSmallScan) onOrderedTopKRowDirect(key []byte, vals []storeio.CompactPointValue) (bool, error) {
	if err := s.work.checkCanceled(); err != nil {
		return false, err
	}
	if s.span != nil && !s.span.kept(key) {
		return false, nil
	}
	p := s.p
	if !s.evalOrderedTopKRow(p, vals) {
		return false, s.work.eval.firstError()
	}
	if err := s.work.eval.firstError(); err != nil {
		return false, err
	}
	row := s.topKOutRows
	s.topKOutRows++
	numCols := s.topKOutCols
	res := &s.e.Result
	// VisitIndexPrefixOrderedTopK may probe one extra tie row (res.Matched > need)
	// before returning Supported=false; skip writing past the pre-allocated limit.
	if numCols == 0 || row >= len(res.Columns[0].Cells) {
		return true, nil
	}
	for col := range numCols {
		vc := p.columns[col].value
		var cell Cell
		switch {
		case vc < 0:
			cell = Cell{kind: TypeNull}
		case vc < len(s.topKIsConst) && s.topKIsConst[vc]:
			cell = cellFromScalar(s.topKConst[vc])
			if err := res.admitResultCell(cell); err != nil {
				return false, err
			}
			cell = res.ownFileCell(cell)
		default:
			cv := vals[s.maskValColMap[vc]]
			switch cv.Kind {
			case storeio.CompactPointInt64:
				cell = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cv.IntVal)}
			case storeio.CompactPointString:
				raw := res.fileData.appendBytes(cv.Raw)
				var txt string
				if len(raw) == len(cv.Text)+2 {
					txt = byteview.String(raw[1 : len(raw)-1])
				} else {
					txt = byteview.String(res.fileData.appendBytes(cv.Text))
				}
				cell = Cell{kind: TypeString, raw: raw, text: txt}
				if err := res.admitResultCell(cell); err != nil {
					return false, err
				}
			case storeio.CompactPointRaw:
				raw := res.fileData.appendBytes(cv.Raw)
				sc := classifyRawInto(vibejson.RawValue{Src: raw}, &s.work.text)
				cell = cellFromScalar(sc)
				if err := res.admitResultCell(cell); err != nil {
					return false, err
				}
				cell = res.ownFileCell(cell)
			case storeio.CompactPointNull:
				cell = Cell{kind: TypeNull, raw: nullBytes}
			case storeio.CompactPointBool:
				if cv.BoolVal {
					cell = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
				} else {
					cell = Cell{kind: TypeBool, raw: falseBytes}
				}
			}
		}
		res.Columns[col].Cells[row] = cell
	}
	return true, nil
}

func topKPathHasStringCmp(pred *compiledPredicate, paths []compiledPath, indexPath string) bool {
	if pred == nil {
		return false
	}
	switch pred.kind {
	case predCmp:
		return pred.lit.kind == kindString && pred.col >= 0 && pred.col < len(paths) &&
			paths[pred.col].indexPath() == indexPath
	case predAnd, predOr:
		for _, k := range pred.kids {
			if topKPathHasStringCmp(k, paths, indexPath) {
				return true
			}
		}
	}
	return false
}

const maxRangeBoundNoAllocDepth = 16

type rangeBoundVal struct {
	lower    *compiledPredicate
	lowerVal scalar
	lowerInc bool
	upper    *compiledPredicate
	upperVal scalar
	upperInc bool
}

func (rb *rangeBoundVal) mergeLower(cand *compiledPredicate, val scalar, inc bool) {
	if rb.lower == nil {
		rb.lower, rb.lowerVal, rb.lowerInc = cand, val, inc
		return
	}
	if val.kind != rb.lowerVal.kind {
		return
	}
	c := compareScalar(val, rb.lowerVal)
	if c > 0 || (c == 0 && !inc && rb.lowerInc) {
		rb.lower, rb.lowerVal, rb.lowerInc = cand, val, inc
	}
}

func (rb *rangeBoundVal) mergeUpper(cand *compiledPredicate, val scalar, inc bool) {
	if rb.upper == nil {
		rb.upper, rb.upperVal, rb.upperInc = cand, val, inc
		return
	}
	if val.kind != rb.upperVal.kind {
		return
	}
	c := compareScalar(val, rb.upperVal)
	if c < 0 || (c == 0 && !inc && rb.upperInc) {
		rb.upper, rb.upperVal, rb.upperInc = cand, val, inc
	}
}

func collectRangeBoundsVal(
	p *compiledPredicate,
	path string,
	paths []compiledPath,
	w *Workspace,
	allowEq bool,
	depth int,
) (rangeBoundVal, bool) {
	var rb rangeBoundVal
	if p == nil {
		return rb, true
	}
	if depth >= maxRangeBoundNoAllocDepth {
		return rb, false
	}
	switch p.kind {
	case predAnd:
		for _, kid := range p.kids {
			krb, ok := collectRangeBoundsVal(kid, path, paths, w, allowEq, depth+1)
			if !ok {
				return rangeBoundVal{}, false
			}
			if krb.lower != nil {
				rb.mergeLower(krb.lower, krb.lowerVal, krb.lowerInc)
			}
			if krb.upper != nil {
				rb.mergeUpper(krb.upper, krb.upperVal, krb.upperInc)
			}
		}
		return rb, true
	case predOr:
		if len(p.kids) < 2 {
			if len(p.kids) == 1 {
				return collectRangeBoundsVal(p.kids[0], path, paths, w, allowEq, depth+1)
			}
			return rb, true
		}
		var (
			orLo, orHi       *compiledPredicate
			orLoVal, orHiVal scalar
			orLoInc, orHiInc bool
			hasLo, hasHi     = true, true
		)
		for _, kid := range p.kids {
			krb, ok := collectRangeBoundsVal(kid, path, paths, w, true, depth+1)
			if !ok {
				return rangeBoundVal{}, false
			}
			if hasLo {
				if krb.lower == nil {
					hasLo = false
				} else if orLo == nil {
					orLo, orLoVal, orLoInc = krb.lower, krb.lowerVal, krb.lowerInc
				} else if krb.lowerVal.kind != orLoVal.kind {
					hasLo = false
				} else {
					c := compareScalar(krb.lowerVal, orLoVal)
					if c < 0 || (c == 0 && krb.lowerInc && !orLoInc) {
						orLo, orLoVal, orLoInc = krb.lower, krb.lowerVal, krb.lowerInc
					}
				}
			}
			if hasHi {
				if krb.upper == nil {
					hasHi = false
				} else if orHi == nil {
					orHi, orHiVal, orHiInc = krb.upper, krb.upperVal, krb.upperInc
				} else if krb.upperVal.kind != orHiVal.kind {
					hasHi = false
				} else {
					c := compareScalar(krb.upperVal, orHiVal)
					if c > 0 || (c == 0 && krb.upperInc && !orHiInc) {
						orHi, orHiVal, orHiInc = krb.upper, krb.upperVal, krb.upperInc
					}
				}
			}
			if !hasLo && !hasHi {
				return rb, true
			}
		}
		if hasLo && orLo != nil {
			rb.mergeLower(orLo, orLoVal, orLoInc)
		}
		if hasHi && orHi != nil {
			rb.mergeUpper(orHi, orHiVal, orHiInc)
		}
		return rb, true
	case predCmp, predCmpBound:
		if p.indexPath(paths) != path {
			return rb, true
		}
		isRange := orderedRangeOp(p.op)
		if !isRange && !(allowEq && p.op == Eq) {
			return rb, true
		}
		if _, present, bindable := p.comparisonNeedle(w); !bindable || !present {
			return rb, true
		}
		value, present, bindable := p.comparisonScalar(w)
		if !bindable || !present {
			return rb, true
		}
		switch p.op {
		case Gt, Ge:
			rb.mergeLower(p, value, p.op == Ge)
		case Lt, Le:
			rb.mergeUpper(p, value, p.op == Le)
		case Eq:
			rb.mergeLower(p, value, true)
			rb.mergeUpper(p, value, true)
		}
		return rb, true
	default:
		return rb, true
	}
}

func findRangeBoundsNoAlloc(
	p *compiledPredicate,
	path string,
	paths []compiledPath,
	w *Workspace,
) (store.IndexRange, bool) {
	rb, ok := collectRangeBoundsVal(p, path, paths, w, false, 0)
	if !ok {
		return p.findRangeBounds(path, paths, w)
	}
	if rb.lower == nil && rb.upper == nil {
		return store.IndexRange{}, false
	}
	var span store.IndexRange
	if rb.lower != nil {
		needle, present, bindable := rb.lower.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Lower = needle
		span.HasLower = true
		span.LowerInclusive = rb.lowerInc
	}
	if rb.upper != nil {
		needle, present, bindable := rb.upper.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Upper = needle
		span.HasUpper = true
		span.UpperInclusive = rb.upperInc
	}
	return span, span.HasLower || span.HasUpper
}

func (s *fileSmallScan) compileTopKPred(pred *compiledPredicate) int {
	if pred == nil {
		return -2 // always true
	}
	switch pred.kind {
	case predAnd:
		return s.appendTopKBool(topKPredAnd, pred.kids)
	case predOr:
		return s.appendTopKBool(topKPredOr, pred.kids)
	case predIsNull:
		if pred.col < 0 || pred.col >= len(s.maskValColMap) || s.topKIsConst[pred.col] {
			return -1
		}
		idx := len(s.topKPredNodes)
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
			op:     topKPredIsNull,
			colIdx: s.maskValColMap[pred.col],
		})
		return idx
	case predCmp:
		if pred.col < 0 || pred.col >= len(s.maskValColMap) {
			return -1
		}
		if s.topKIsConst[pred.col] {
			if pred.op == Eq && pred.lit.kind != kindNull && compareScalar(s.topKConst[pred.col], pred.lit) == 0 {
				return -2
			}
			return -1
		}
		colIdx := s.maskValColMap[pred.col]
		idx := len(s.topKPredNodes)
		switch {
		case pred.lit.kind == kindNumber && pred.lit.isInt:
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpInt, cmpOp: pred.op, colIdx: colIdx, ival: pred.lit.ival,
			})
			return idx
		case pred.lit.kind == kindString:
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpStr, cmpOp: pred.op, colIdx: colIdx, sval: pred.lit.sval,
			})
			return idx
		case pred.lit.kind == kindBool:
			if pred.op != Eq && pred.op != Ne {
				return -1
			}
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpBool, cmpOp: pred.op, colIdx: colIdx, bval: pred.lit.bval,
			})
			return idx
		}
		return -1
	case predContains:
		if pred.col < 0 || pred.col >= len(s.maskValColMap) || s.topKIsConst[pred.col] {
			return -1
		}
		idx := len(s.topKPredNodes)
		fk, fv, fStr, fOK := extractTopKFlatSinglePair(pred.needle)
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
			op: topKPredContains, colIdx: s.maskValColMap[pred.col], needle: pred.needle,
			flatKey: fk, flatVal: fv, hasFlat: fOK, flatStr: fStr,
		})
		return idx
	default:
		return -1
	}
}

func (s *fileSmallScan) appendTopKBool(op topKPredOp, kids []*compiledPredicate) int {
	// Reserve contiguous slot headers for direct children first; then fill nested
	// children beneath each slot's own index.
	var childIdx [16]int
	if len(kids) == 0 || len(kids) > len(childIdx) {
		return -1
	}
	base := len(s.topKPredNodes)
	for range len(kids) {
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{})
	}
	n := 0
	for _, k := range kids {
		idx := s.compileTopKPred(k)
		if idx == -1 {
			return -1
		}
		if op == topKPredAnd && idx == -2 {
			continue
		}
		if op == topKPredOr && idx == -2 {
			return -2
		}
		childIdx[n] = idx
		n++
	}
	if n == 0 {
		if op == topKPredAnd {
			return -2
		}
		return -1
	}
	if n == 1 {
		return childIdx[0]
	}
	// Copy resolved child headers into the contiguous [base..base+n) slice.
	for i := range n {
		s.topKPredNodes[base+i] = s.topKPredNodes[childIdx[i]]
	}
	idx := len(s.topKPredNodes)
	s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
		op:       op,
		firstKid: base,
		kidCount: n,
	})
	return idx
}

func (s *fileSmallScan) evalTopKNode(idx int, vals []storeio.CompactPointValue) bool {
	nd := &s.topKPredNodes[idx]
	switch nd.op {
	case topKPredAnd:
		for i := range nd.kidCount {
			if !s.evalTopKNode(nd.firstKid+i, vals) {
				return false
			}
		}
		return true
	case topKPredOr:
		for i := range nd.kidCount {
			if s.evalTopKNode(nd.firstKid+i, vals) {
				return true
			}
		}
		return false
	case topKPredIsNull:
		k := vals[nd.colIdx].Kind
		return k == storeio.CompactPointMissing || k == storeio.CompactPointNull
	case topKPredCmpInt:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointInt64 {
			return false
		}
		switch nd.cmpOp {
		case Eq:
			return cv.IntVal == nd.ival
		case Ne:
			return cv.IntVal != nd.ival
		case Lt:
			return cv.IntVal < nd.ival
		case Le:
			return cv.IntVal <= nd.ival
		case Gt:
			return cv.IntVal > nd.ival
		case Ge:
			return cv.IntVal >= nd.ival
		}
	case topKPredCmpStr:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointString {
			return false
		}
		c := cmp.Compare(byteview.String(cv.Text), nd.sval)
		switch nd.cmpOp {
		case Eq:
			return c == 0
		case Ne:
			return c != 0
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		case Ge:
			return c >= 0
		}
	case topKPredCmpBool:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointBool {
			return false
		}
		if nd.cmpOp == Eq {
			return cv.BoolVal == nd.bval
		}
		return cv.BoolVal != nd.bval
	case topKPredContains:
		cv := vals[nd.colIdx]
		if nd.hasFlat {
			switch cv.Kind {
			case storeio.CompactPointString:
				return nd.flatStr && byteview.String(cv.Text) == nd.flatVal
			case storeio.CompactPointBool:
				return !nd.flatStr && ((nd.flatVal == "true" && cv.BoolVal) || (nd.flatVal == "false" && !cv.BoolVal))
			case storeio.CompactPointNull:
				return !nd.flatStr && nd.flatVal == "null"
			case storeio.CompactPointMissing, storeio.CompactPointInt64:
				return false
			case storeio.CompactPointRaw:
				if len(cv.Raw) == 0 {
					return false
				}
				if m, ok := matchTopKFlatSinglePair(cv.Raw, nd.flatKey, nd.flatVal, nd.flatStr); ok {
					return m
				}
			default:
				return false
			}
		} else if cv.Kind != storeio.CompactPointRaw || len(cv.Raw) == 0 {
			return false
		}
		haystack, err := s.work.eval.containsTape(cv.Raw)
		return err == nil && haystack.Root().Contains(nd.needle.Root())
	}
	return false
}

func (s *fileSmallScan) evalOrderedTopKRow(p *plan, vals []storeio.CompactPointValue) bool {
	if s.topKPredRoot == -2 {
		return true
	}
	if s.topKPredRoot >= 0 {
		return s.evalTopKNode(s.topKPredRoot, vals)
	}
	s.maskText = s.maskText[:0]
	for ci := range p.valuePaths {
		if ci < len(s.topKIsConst) && s.topKIsConst[ci] {
			s.topKRowSlots[ci] = s.topKConst[ci]
			continue
		}
		cv := vals[s.maskValColMap[ci]]
		switch cv.Kind {
		case storeio.CompactPointInt64:
			if !s.maskValNeedsRaw[ci] {
				s.topKRowSlots[ci] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
			} else {
				start := len(s.maskText)
				s.maskText = strconv.AppendInt(s.maskText, cv.IntVal, 10)
				raw := s.maskText[start:len(s.maskText):len(s.maskText)]
				s.topKRowSlots[ci] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal, num: raw, raw: raw}
			}
		case storeio.CompactPointString:
			s.topKRowSlots[ci] = scalar{
				kind: kindString,
				sval: byteview.String(cv.Text),
				raw:  cv.Raw,
			}
		case storeio.CompactPointRaw:
			s.topKRowSlots[ci] = classifyRawInto(vibejson.RawValue{Src: cv.Raw}, &s.maskText)
		case storeio.CompactPointNull:
			s.topKRowSlots[ci] = scalar{kind: kindNull, raw: nullBytes}
		case storeio.CompactPointBool:
			if cv.BoolVal {
				s.topKRowSlots[ci] = scalar{kind: kindBool, bval: true, raw: trueBytes}
			} else {
				s.topKRowSlots[ci] = scalar{kind: kindBool, bval: false, raw: falseBytes}
			}
		default:
			s.topKRowSlots[ci] = scalar{}
		}
	}
	return p.where.eval(s.topKRowVals, 0, &s.work.eval)
}

func (s *fileSmallScan) onOrderedTopKRow(key []byte, vals []storeio.CompactPointValue) (bool, error) {
	if err := s.work.checkCanceled(); err != nil {
		return false, err
	}
	if s.span != nil && !s.span.kept(key) {
		return false, nil
	}
	p := s.p
	if !s.evalOrderedTopKRow(p, vals) {
		return false, s.work.eval.firstError()
	}
	if err := s.work.eval.firstError(); err != nil {
		return false, err
	}
	// Copy only accepted output columns into s.topKOutCells/s.topKOutText.
	row := s.topKOutRows
	s.topKOutRows++
	numCols := s.topKOutCols
	for col := range numCols {
		vc := p.columns[col].value
		if vc < 0 {
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNull})
			continue
		}
		if vc < len(s.topKIsConst) && s.topKIsConst[vc] {
			s.topKOutCells = append(s.topKOutCells, s.topKConst[vc])
			continue
		}
		cv := vals[s.maskValColMap[vc]]
		switch cv.Kind {
		case storeio.CompactPointInt64:
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNumber, isInt: true, ival: cv.IntVal})
		case storeio.CompactPointString:
			start := len(s.topKOutText)
			s.topKOutText = append(s.topKOutText, cv.Raw...)
			s.topKOutSpans = append(s.topKOutSpans, maskProjectedSpan{
				col: col, row: row, start: start, end: len(s.topKOutText), isStr: true,
			})
			s.topKOutCells = append(s.topKOutCells, scalar{})
		case storeio.CompactPointRaw:
			start := len(s.topKOutText)
			s.topKOutText = append(s.topKOutText, cv.Raw...)
			s.topKOutSpans = append(s.topKOutSpans, maskProjectedSpan{
				col: col, row: row, start: start, end: len(s.topKOutText),
			})
			s.topKOutCells = append(s.topKOutCells, scalar{})
		case storeio.CompactPointNull:
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNull, raw: nullBytes})
		case storeio.CompactPointBool:
			if cv.BoolVal {
				s.topKOutCells = append(s.topKOutCells, scalar{kind: kindBool, bval: true, raw: trueBytes})
			} else {
				s.topKOutCells = append(s.topKOutCells, scalar{kind: kindBool, bval: false, raw: falseBytes})
			}
		default:
			s.topKOutCells = append(s.topKOutCells, scalar{})
		}
	}
	return true, nil
}
