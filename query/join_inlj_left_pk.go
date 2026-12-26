package query

import (
	"bytes"
	"cmp"
	"errors"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

var errFusedLeftPKDeclined = errors.New("query: fused 3-way left pk join declined")

const maxFusedLeftPKLimit = 1024

// inljLeftPKKeySource describes how one PK column of B or C is populated.
type inljLeftPKKeySource uint8

const (
	leftPKKeyConst inljLeftPKKeySource = iota
	leftPKKeyFromA
	leftPKKeyFromB
)

type inljLeftPKKeySpec struct {
	kind   inljLeftPKKeySource
	idx    int // index in aProjKeys / bProjKeys, or const slot index
	colKey string
}

type inljLeftPKHeapVal struct {
	kind    ValueType
	missing bool
	bval    bool
	ival    int64
	textOff int
	textLen int
}

type inljLeftPKHeapEntry struct {
	sortVal int64
	tieStr  bool
	tieInt  int64
	tieBuf  []byte
	tieLen  int
	cHasRow bool
	cIsNull bool
	cVal    int64
	aVals   [MaxProjectedJoinFields]inljLeftPKHeapVal
	bVals   [MaxProjectedJoinFields]inljLeftPKHeapVal
	aText   []byte
	bText   []byte
}

type inljLeftPKPlan struct {
	valid bool

	aOpIdx int
	bOpIdx int
	cOpIdx int

	matchA inljIndexMatch
	matchB inljIndexMatch
	matchC inljIndexMatch

	aProjKeys []string
	bProjKeys []string
	cProjKeys []string

	aOutKeys []string
	bOutKeys []string
	cOutKeys []string

	aFastPreds     [8]inljFastLocalPred
	aFastPredCount int
	bFastPreds     [8]inljFastLocalPred
	bFastPredCount int

	bKeySpecs [store.MaxIndexColumns]inljLeftPKKeySpec
	cKeySpecs [store.MaxIndexColumns]inljLeftPKKeySpec

	bCmpColIdx int // index in bProjKeys
	bCmpOp     sqlast.CmpOp
	cColKey    string // index 0 in cProjKeys
	cDefault   int64  // COALESCE default

	bSortColIdx int // index in bProjKeys
	bSortDesc   bool
	hasTie      bool
	tieFromA    bool
	tieColIdx   int // index in aProjKeys or bProjKeys
	tieDesc     bool

	limit int

	// Pre-resolved emission recipes mapping each output key to const / A / B / C.
	aEmit [MaxProjectedJoinFields]inljLeftPKEmitSpec
	bEmit [MaxProjectedJoinFields]inljLeftPKEmitSpec
	cEmit [MaxProjectedJoinFields]inljLeftPKEmitSpec
}

type inljLeftPKEmitKind uint8

const (
	leftPKEmitNull inljLeftPKEmitKind = iota
	leftPKEmitConst
	leftPKEmitA
	leftPKEmitB
	leftPKEmitCCol
)

type inljLeftPKEmitSpec struct {
	kind inljLeftPKEmitKind
	idx  int // index into consts, aVals, or bVals
	name string
}

const (
	// leftPKBatchRows is how many rows of A are joined at a time.
	leftPKBatchRows = 1024
	// leftPKFirstRows is the least number of rows C is first asked for.
	leftPKFirstRows = 64
)

// leftPKOrderedRow is a joined row of A and B, and what the result is ordered
// by first.
type leftPKOrderedRow struct {
	sortVal int64
	row     int32
}

type inljFused3WayLeftPKState struct {
	plan   inljLeftPKPlan
	aKeys  [store.MaxIndexColumns]JoinKeyValue
	bKeys  [store.MaxIndexColumns]JoinKeyValue
	cKeys  [store.MaxIndexColumns]JoinKeyValue
	aText  [store.MaxIndexColumns][64]byte
	consts [16]JoinKeyValue
	cTexts [16][64]byte
	nConst int

	// Rows of A gathered from as many leaves as it takes to fill a batch, so
	// that B and C find many rows in each leaf they visit.
	aVals     []storeio.CompactPointValue
	aRowsText []byte
	rows      int
	bAsk      []JoinKeyValue
	keys      []JoinKeyValue
	bVals     []JoinProjectedValue
	bFound    []bool
	cVals     []JoinProjectedValue
	cFound    []bool
	order     []leftPKOrderedRow
	cAt       []int32 // the row's place in cVals, or -1

	// Reusable projection/output key buffers to avoid per-run heap growth.
	aProjKeysBuf []string
	bProjKeysBuf []string
	cProjKeysBuf [1]string
	aOutKeysBuf  []string
	bOutKeysBuf  []string
	cOutKeysBuf  []string

	bBatch BatchJoinKeyProber
	cBatch BatchJoinKeyProber
	cancel *CancelFlag

	heap     []inljLeftPKHeapEntry
	heapLen  int
	declined bool
	probes   uint64
	pairs    int
}

func (s *inljFused3WayLeftPKState) resetRun() {
	s.heapLen = 0
	s.declined = false
	s.probes = 0
	s.pairs = 0
	s.resetBatch()
}

func (s *inljFused3WayLeftPKState) resetBatch() {
	s.aVals, s.aRowsText = s.aVals[:0], s.aRowsText[:0]
	s.rows, s.bAsk = 0, s.bAsk[:0]
}

func (s *inljFused3WayLeftPKState) better(
	sortA int64, tieStrA bool, tieIntA int64, tieBytesA []byte,
	sortB int64, tieStrB bool, tieIntB int64, tieBytesB []byte,
) bool {
	if sortA != sortB {
		if s.plan.bSortDesc {
			return sortA > sortB
		}
		return sortA < sortB
	}
	if !s.plan.hasTie {
		return false
	}
	if tieStrA != tieStrB {
		if s.plan.tieDesc {
			return tieStrA
		}
		return !tieStrA
	}
	var order int
	if tieStrA {
		order = bytes.Compare(tieBytesA, tieBytesB)
	} else {
		switch {
		case tieIntA < tieIntB:
			order = -1
		case tieIntA > tieIntB:
			order = 1
		}
	}
	if s.plan.tieDesc {
		return order > 0
	}
	return order < 0
}

func (s *inljFused3WayLeftPKState) heapWorse(i, j int) bool {
	a, b := &s.heap[i], &s.heap[j]
	var ta, tb []byte
	if a.tieStr {
		ta = a.tieBuf[:a.tieLen]
	}
	if b.tieStr {
		tb = b.tieBuf[:b.tieLen]
	}
	return s.better(b.sortVal, b.tieStr, b.tieInt, tb, a.sortVal, a.tieStr, a.tieInt, ta)
}

func (s *inljFused3WayLeftPKState) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !s.heapWorse(i, parent) {
			break
		}
		s.heap[i], s.heap[parent] = s.heap[parent], s.heap[i]
		i = parent
	}
}

func (s *inljFused3WayLeftPKState) siftDown(i int) {
	n := s.heapLen
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && s.heapWorse(right, left) {
			worst = right
		}
		if !s.heapWorse(worst, i) {
			break
		}
		s.heap[i], s.heap[worst] = s.heap[worst], s.heap[i]
		i = worst
	}
}

func (s *inljFused3WayLeftPKState) OnIndexProjectedRaw(_ []byte) error {
	s.declined = true
	return errFusedLeftPKDeclined
}

func (s *inljFused3WayLeftPKState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	p := &s.plan
	nRows := sc.RowCount()
	aFast := p.aFastPreds[:p.aFastPredCount]
	bArity := p.matchB.arity

	for ri := 0; ri < nRows; ri++ {
		if s.cancel != nil {
			if err := cancellationCheckpoint(s.cancel, ri); err != nil {
				return err
			}
		}
		// 1. Check A fast local predicates.
		keepA := true
		for _, fp := range aFast {
			v := sc.Col(fp.colIdx, ri)
			switch fp.kind {
			case inljFastLocalIsNull:
				if v.Kind != storeio.CompactPointMissing && v.Kind != storeio.CompactPointNull {
					keepA = false
				}
			case inljFastLocalEqInt:
				if v.Kind != storeio.CompactPointInt64 || v.IntVal != fp.ival {
					keepA = false
				}
			case inljFastLocalEqStr:
				if v.Kind != storeio.CompactPointString || byteview.String(v.Text) != fp.sval {
					keepA = false
				}
			case inljFastLocalEqBool:
				if v.Kind != storeio.CompactPointBool || v.BoolVal != fp.bval {
					keepA = false
				}
			default:
				s.declined = true
				return errFusedLeftPKDeclined
			}
			if !keepA {
				break
			}
		}
		if !keepA {
			continue
		}

		// 2. Copy the row, and build its B PK probe key from consts and the copy.
		first, text := len(s.aVals), len(s.aRowsText)
		for ai := range len(p.aProjKeys) {
			cv := sc.Col(ai, ri)
			cv.Raw = nil
			if cv.Kind == storeio.CompactPointString {
				from := len(s.aRowsText)
				s.aRowsText = append(s.aRowsText, cv.Text...)
				cv.Text = s.aRowsText[from:len(s.aRowsText):len(s.aRowsText)]
			}
			s.aVals = append(s.aVals, cv)
		}
		aVals := s.aVals[first:]
		bProbeable := true
		for k := range bArity {
			spec := p.bKeySpecs[k]
			switch spec.kind {
			case leftPKKeyConst:
				s.bKeys[k] = s.consts[spec.idx]
			case leftPKKeyFromA:
				cv := aVals[spec.idx]
				kv, ok := compactPointToJoinKey(cv)
				if !ok {
					if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing {
						bProbeable = false
					} else {
						s.declined = true
						return errFusedLeftPKDeclined
					}
				}
				s.bKeys[k] = kv
			default:
				s.declined = true
				return errFusedLeftPKDeclined
			}
			if !bProbeable {
				break
			}
		}
		if !bProbeable {
			s.aVals, s.aRowsText = s.aVals[:first], s.aRowsText[:text]
			continue
		}

		s.bAsk = append(s.bAsk, s.bKeys[:bArity]...)
		s.rows++
	}
	if s.rows < leftPKBatchRows {
		return nil
	}
	return s.joinBatch()
}

// joinBatch joins the gathered rows of A with B and C, and offers the results
// to the heap.
func (s *inljFused3WayLeftPKState) joinBatch() error {
	if s.rows == 0 {
		return nil
	}
	defer s.resetBatch()
	p := &s.plan
	bFast := p.bFastPreds[:p.bFastPredCount]
	bProj := p.bProjKeys

	// 3. Direct projected PK probes into B.
	s.probes += uint64(s.rows)
	s.bVals = resize(s.bVals, s.rows*len(bProj))
	s.bFound = resize(s.bFound, s.rows)
	if ok, err := s.bBatch.ProbePrimaryProjectedMany(s.bAsk, bProj, s.bVals, s.bFound); err != nil {
		return err
	} else if !ok {
		s.declined = true
		return errFusedLeftPKDeclined
	}

	s.order = s.order[:0]
	for i := range s.rows {
		if s.cancel != nil {
			if err := cancellationCheckpoint(s.cancel, i); err != nil {
				return err
			}
		}
		if !s.bFound[i] {
			continue
		}
		bVals := s.bVals[i*len(bProj) : (i+1)*len(bProj)]

		// 4. Check B fast local predicates.
		keepB := true
		for _, fp := range bFast {
			v := bVals[fp.colIdx]
			switch fp.kind {
			case inljFastLocalIsNull:
				if !v.Missing && v.Kind != TypeNull {
					keepB = false
				}
			case inljFastLocalEqInt:
				if v.Missing || v.Kind != TypeNumber || v.Int64 != fp.ival {
					keepB = false
				}
			case inljFastLocalEqStr:
				if v.Missing || v.Kind != TypeString || byteview.String(v.Text) != fp.sval {
					keepB = false
				}
			case inljFastLocalEqBool:
				if v.Missing || v.Kind != TypeBool || v.Bool != fp.bval {
					keepB = false
				}
			default:
				s.declined = true
				return errFusedLeftPKDeclined
			}
			if !keepB {
				break
			}
		}
		if !keepB {
			continue
		}

		// 5. Read B comparison and sort scalars (NULL drops from strict comparison).
		cmpVal, sortVal := &bVals[p.bCmpColIdx], &bVals[p.bSortColIdx]
		if cmpVal.Missing || cmpVal.Kind == TypeNull {
			continue
		}
		if cmpVal.Kind != TypeNumber || sortVal.Missing || sortVal.Kind != TypeNumber {
			s.declined = true
			return errFusedLeftPKDeclined
		}
		s.order = append(s.order, leftPKOrderedRow{sortVal: sortVal.Int64, row: int32(i)})
	}

	// Only C can still reject a row. Ask it for rows in the order of the
	// result, until those left sort after everything in a full heap.
	if p.bSortDesc {
		slices.SortFunc(s.order, func(a, b leftPKOrderedRow) int { return cmp.Compare(b.sortVal, a.sortVal) })
	} else {
		slices.SortFunc(s.order, func(a, b leftPKOrderedRow) int { return cmp.Compare(a.sortVal, b.sortVal) })
	}
	chunk := max(p.limit, leftPKFirstRows)
	for left := s.order; len(left) != 0; chunk *= 2 {
		n := min(chunk, len(left))
		if s.heapLen >= p.limit {
			worst := s.heap[0].sortVal
			for i := range n {
				if v := left[i].sortVal; v != worst && (v < worst) == p.bSortDesc {
					n, left = i, left[:i]
					break
				}
			}
		}
		if err := s.joinRows(left[:n]); err != nil {
			return err
		}
		left = left[n:]
	}
	return nil
}

// joinRows joins rows of A and B with C, and offers the results to the heap.
func (s *inljFused3WayLeftPKState) joinRows(rows []leftPKOrderedRow) error {
	p := &s.plan
	cArity := p.matchC.arity
	aProj, bProj, cProj := p.aProjKeys, p.bProjKeys, p.cProjKeys
	// Rows of A come in key order, which C's keys mostly follow.
	slices.SortFunc(rows, func(a, b leftPKOrderedRow) int { return cmp.Compare(a.row, b.row) })

	s.keys = s.keys[:0]
	s.cAt = resize(s.cAt, len(rows))
	cRows := 0
	for i := range rows {
		row := int(rows[i].row)
		aVals := s.aVals[row*len(aProj) : (row+1)*len(aProj)]
		bVals := s.bVals[row*len(bProj) : (row+1)*len(bProj)]

		// 6. Build C PK probe keys directly from consts + A + B.
		cProbeable := true
		for k := range cArity {
			spec := p.cKeySpecs[k]
			switch spec.kind {
			case leftPKKeyConst:
				s.cKeys[k] = s.consts[spec.idx]
			case leftPKKeyFromA:
				cv := aVals[spec.idx]
				kv, ok := compactPointToJoinKey(cv)
				if !ok {
					if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing {
						cProbeable = false
					} else {
						s.declined = true
						return errFusedLeftPKDeclined
					}
				}
				s.cKeys[k] = kv
			case leftPKKeyFromB:
				jv := bVals[spec.idx]
				kv, ok := projectedToJoinKey(jv)
				if !ok {
					if jv.Missing || jv.Kind == TypeNull {
						cProbeable = false
					} else {
						s.declined = true
						return errFusedLeftPKDeclined
					}
				}
				s.cKeys[k] = kv
			}
			if !cProbeable {
				break
			}
		}

		s.cAt[i] = -1
		if cProbeable {
			s.keys = append(s.keys, s.cKeys[:cArity]...)
			s.cAt[i] = int32(cRows)
			cRows++
		}
	}

	// 7. Direct 1-column projected PK probes into C.
	s.cVals, s.cFound = resize(s.cVals, cRows), resize(s.cFound, cRows)
	if cRows != 0 {
		s.probes += uint64(cRows)
		if ok, err := s.cBatch.ProbePrimaryProjectedMany(s.keys, cProj, s.cVals, s.cFound); err != nil {
			return err
		} else if !ok {
			s.declined = true
			return errFusedLeftPKDeclined
		}
	}

	for i := range rows {
		row := int(rows[i].row)
		aVals := s.aVals[row*len(aProj) : (row+1)*len(aProj)]
		bVals := s.bVals[row*len(bProj) : (row+1)*len(bProj)]
		bCmpVal, bSortVal := bVals[p.bCmpColIdx].Int64, rows[i].sortVal

		cHasRow := false
		cIsNull := true
		cVal := p.cDefault
		if at := s.cAt[i]; at >= 0 && s.cFound[at] {
			cHasRow = true
			if cv := s.cVals[at]; !cv.Missing && cv.Kind != TypeNull {
				if cv.Kind != TypeNumber {
					s.declined = true
					return errFusedLeftPKDeclined
				}
				cIsNull = false
				cVal = cv.Int64
			}
		}

		// 8. Evaluate B.cmp <op> COALESCE(C.col, default) in registers.
		var matched bool
		switch p.bCmpOp {
		case sqlast.OpGt:
			matched = bCmpVal > cVal
		case sqlast.OpGe:
			matched = bCmpVal >= cVal
		case sqlast.OpLt:
			matched = bCmpVal < cVal
		case sqlast.OpLe:
			matched = bCmpVal <= cVal
		case sqlast.OpEq:
			matched = bCmpVal == cVal
		default:
			s.declined = true
			return errFusedLeftPKDeclined
		}
		if !matched {
			continue
		}
		s.pairs++

		// 9. Compare against bounded top-K heap worst entry before copying bytes.
		var tieStr bool
		var tieInt int64
		var tieBytes []byte
		if p.hasTie {
			if p.tieFromA {
				cv := aVals[p.tieColIdx]
				switch cv.Kind {
				case storeio.CompactPointString:
					tieStr = true
					tieBytes = cv.Text
				case storeio.CompactPointInt64:
					tieInt = cv.IntVal
				default:
					s.declined = true
					return errFusedLeftPKDeclined
				}
			} else {
				jv := bVals[p.tieColIdx]
				if jv.Missing || jv.Kind == TypeNull {
					s.declined = true
					return errFusedLeftPKDeclined
				}
				switch jv.Kind {
				case TypeString:
					tieStr = true
					tieBytes = jv.Text
				case TypeNumber:
					tieInt = jv.Int64
				default:
					s.declined = true
					return errFusedLeftPKDeclined
				}
			}
		}

		if s.heapLen >= p.limit {
			root := &s.heap[0]
			var rootTie []byte
			if root.tieStr {
				rootTie = root.tieBuf[:root.tieLen]
			}
			if !s.better(bSortVal, tieStr, tieInt, tieBytes, root.sortVal, root.tieStr, root.tieInt, rootTie) {
				continue
			}
		}

		// 10. Save winning row into heap slot (copies bytes only on top-K admission).
		var dst *inljLeftPKHeapEntry
		inserting := s.heapLen < p.limit
		if inserting {
			if s.heapLen >= len(s.heap) {
				s.heap = append(s.heap, inljLeftPKHeapEntry{})
			}
			dst = &s.heap[s.heapLen]
		} else {
			dst = &s.heap[0]
		}
		dst.sortVal = bSortVal
		dst.tieStr = tieStr
		dst.tieInt = tieInt
		if tieStr {
			dst.tieBuf = append(dst.tieBuf[:0], tieBytes...)
			dst.tieLen = len(tieBytes)
		} else {
			dst.tieLen = 0
		}
		dst.cHasRow = cHasRow
		dst.cIsNull = cIsNull
		dst.cVal = cVal
		dst.aText = dst.aText[:0]
		for ai := range aVals {
			cv := &aVals[ai]
			switch cv.Kind {
			case storeio.CompactPointMissing:
				dst.aVals[ai] = inljLeftPKHeapVal{missing: true}
			case storeio.CompactPointNull:
				dst.aVals[ai] = inljLeftPKHeapVal{kind: TypeNull}
			case storeio.CompactPointBool:
				dst.aVals[ai] = inljLeftPKHeapVal{kind: TypeBool, bval: cv.BoolVal}
			case storeio.CompactPointInt64:
				dst.aVals[ai] = inljLeftPKHeapVal{kind: TypeNumber, ival: cv.IntVal}
			case storeio.CompactPointString:
				off := len(dst.aText)
				dst.aText = append(dst.aText, cv.Text...)
				dst.aVals[ai] = inljLeftPKHeapVal{kind: TypeString, textOff: off, textLen: len(cv.Text)}
			default:
				s.declined = true
				return errFusedLeftPKDeclined
			}
		}
		dst.bText = dst.bText[:0]
		for bi := range len(bProj) {
			jv := bVals[bi]
			switch {
			case jv.Missing:
				dst.bVals[bi] = inljLeftPKHeapVal{missing: true}
			case jv.Kind == TypeNull:
				dst.bVals[bi] = inljLeftPKHeapVal{kind: TypeNull}
			case jv.Kind == TypeBool:
				dst.bVals[bi] = inljLeftPKHeapVal{kind: TypeBool, bval: jv.Bool}
			case jv.Kind == TypeNumber:
				dst.bVals[bi] = inljLeftPKHeapVal{kind: TypeNumber, ival: jv.Int64}
			case jv.Kind == TypeString:
				off := len(dst.bText)
				dst.bText = append(dst.bText, jv.Text...)
				dst.bVals[bi] = inljLeftPKHeapVal{kind: TypeString, textOff: off, textLen: len(jv.Text)}
			default:
				s.declined = true
				return errFusedLeftPKDeclined
			}
		}
		if inserting {
			s.heapLen++
			s.siftUp(s.heapLen - 1)
		} else {
			s.siftDown(0)
		}
	}
	return nil
}

// acceptsKey reports whether every row found by key satisfies the predicate.
func (fp *inljFastLocalPred) acceptsKey(key *JoinKeyValue) bool {
	switch fp.kind {
	case inljFastLocalEqInt:
		return key.Kind == TypeNumber && key.IsInt && key.Int64 == fp.ival
	case inljFastLocalEqStr:
		return key.Kind == TypeString && key.String == fp.sval
	case inljFastLocalEqBool:
		return key.Kind == TypeBool && key.Bool == fp.bval
	}
	return false
}

func compactPointToJoinKey(cv storeio.CompactPointValue) (JoinKeyValue, bool) {
	switch cv.Kind {
	case storeio.CompactPointInt64:
		return JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: cv.IntVal}, true
	case storeio.CompactPointString:
		return JoinKeyValue{Kind: TypeString, String: byteview.String(cv.Text)}, true
	case storeio.CompactPointBool:
		return JoinKeyValue{Kind: TypeBool, Bool: cv.BoolVal}, true
	default:
		return JoinKeyValue{}, false
	}
}

func projectedToJoinKey(jv JoinProjectedValue) (JoinKeyValue, bool) {
	if jv.Missing {
		return JoinKeyValue{}, false
	}
	switch jv.Kind {
	case TypeNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: jv.Int64}, true
	case TypeString:
		return JoinKeyValue{Kind: TypeString, String: byteview.String(jv.Text)}, true
	case TypeBool:
		return JoinKeyValue{Kind: TypeBool, Bool: jv.Bool}, true
	default:
		return JoinKeyValue{}, false
	}
}

func parseTopLevelScalarPath(expr *sqlast.ScalarExpr) (src int, key string, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarPath || expr.Path == nil || expr.Path.MergedUsing != 0 ||
		len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex || expr.Path.Segments[0].Key == "" {
		return 0, "", false
	}
	return expr.Path.Source, expr.Path.Segments[0].Key, true
}

func parseCoalesceInt64(expr *sqlast.ScalarExpr) (src int, key string, def int64, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarBinary || expr.Op != sqlast.ScalarCoalesce {
		return 0, "", 0, false
	}
	s, k, pok := parseTopLevelScalarPath(expr.Left)
	if !pok || expr.Right == nil || expr.Right.Kind != sqlast.ScalarLiteral ||
		expr.Right.Value.Kind != sqlast.OperandNumber {
		return 0, "", 0, false
	}
	iv, err := strconv.ParseInt(expr.Right.Value.Text, 10, 64)
	if err != nil {
		return 0, "", 0, false
	}
	return s, k, iv, true
}

func reverseCmpOp(op sqlast.CmpOp) (sqlast.CmpOp, bool) {
	switch op {
	case sqlast.OpGt:
		return sqlast.OpLt, true
	case sqlast.OpGe:
		return sqlast.OpLe, true
	case sqlast.OpLt:
		return sqlast.OpGt, true
	case sqlast.OpLe:
		return sqlast.OpGe, true
	case sqlast.OpEq:
		return sqlast.OpEq, true
	default:
		return 0, false
	}
}

func compileFastLocalExprs(j *statementRelationJoin, exprs []*sqlast.Expr, args []any, dst *[8]inljFastLocalPred) (int, bool) {
	if len(exprs) > len(dst) {
		return 0, false
	}
	for i, expr := range exprs {
		if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
			len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
			expr.RightPath != nil || expr.Subquery != nil ||
			expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
			return 0, false
		}
		key := expr.Path.Segments[0].Key
		switch {
		case expr.Kind == sqlast.ExprIsNull:
			dst[i] = inljFastLocalPred{kind: inljFastLocalIsNull, key: key}
		case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
			val, known, err := j.joinOperand(expr.Value, args)
			if err != nil || !known {
				return 0, false
			}
			switch {
			case val.kind == kindNumber && val.isInt:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqInt, key: key, ival: val.ival}
			case val.kind == kindString:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqStr, key: key, sval: val.sval}
			case val.kind == kindBool:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqBool, key: key, bval: val.bval}
			default:
				return 0, false
			}
		default:
			return 0, false
		}
	}
	return len(exprs), true
}

func addUniqueKey(keys []string, k string) ([]string, int, bool) {
	for i, existing := range keys {
		if existing == k {
			return keys, i, true
		}
	}
	if len(keys) >= MaxProjectedJoinFields {
		return keys, -1, false
	}
	return append(keys, k), len(keys), true
}

func trimSlash(s string) string {
	if len(s) > 0 && s[0] == '/' {
		return s[1:]
	}
	return s
}

func (j *statementRelationJoin) tryRunFused3WayLeftPK(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
) (Source, bool, error) {
	if !j.provenDomains || idxSource == nil || owner == nil || owner.tree == nil ||
		len(j.operands) != 3 || len(j.stages) != 2 || j.inlj == nil {
		return Source{}, false, nil
	}
	tree := owner.tree
	if tree.Set != nil || tree.Limit == nil || tree.Offset != nil ||
		tree.Distinct || len(tree.GroupBy) != 0 || tree.Having != nil ||
		selectHasAggregate(tree) || owner.window() != nil ||
		owner.distinctOn != nil || owner.extAgg != nil {
		return Source{}, false, nil
	}
	if len(tree.OrderBy) < 1 || len(tree.OrderBy) > 2 {
		return Source{}, false, nil
	}
	limitVal, err := rowCount(tree.Limit, args, "LIMIT")
	if err != nil || limitVal <= 0 || limitVal > maxFusedLeftPKLimit {
		return Source{}, false, nil
	}

	st := j.inlj
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	aOpIdx, bOpIdx, cOpIdx := 0, 1, 2
	stage0 := &j.stages[0]
	stage1 := &j.stages[1]
	if reordered {
		aOpIdx = j.execPlan.firstOperand
		if len(j.execPlan.stages) > 0 {
			stage0 = &j.execPlan.stages[0]
			bOpIdx = j.execPlan.rightOperand[0]
		}
		if len(j.execPlan.stages) > 1 {
			stage1 = &j.execPlan.stages[1]
			cOpIdx = j.execPlan.rightOperand[1]
		}
	}
	if !j.operands[aOpIdx].physical || !j.operands[bOpIdx].physical || !j.operands[cOpIdx].physical {
		return Source{}, false, nil
	}
	if stage0.ref.Join != sqlast.JoinInner || stage1.ref.Join != sqlast.JoinLeft {
		return Source{}, false, nil
	}
	if len(stage0.using) != 0 || len(stage1.using) != 0 ||
		(stage0.ref.On != nil && stage0.ref.On.Residual) ||
		(stage1.ref.On != nil && stage1.ref.On.Residual) {
		return Source{}, false, nil
	}
	if st.operandFilters[aOpIdx].nullable || st.operandFilters[bOpIdx].nullable ||
		len(st.operandFilters[cOpIdx].exprs) != 0 {
		return Source{}, false, nil
	}

	aProber, okA := idxSource.JoinProber(j.operands[aOpIdx].ref.Name)
	bProber, okB := idxSource.JoinProber(j.operands[bOpIdx].ref.Name)
	cProber, okC := idxSource.JoinProber(j.operands[cOpIdx].ref.Name)
	if !okA || !okB || !okC || aProber == nil || bProber == nil || cProber == nil {
		return Source{}, false, nil
	}
	aProj, hasAProj := aProber.(ProjectedIndexKeyProber)
	bBatch, hasBBatch := bProber.(BatchJoinKeyProber)
	cBatch, hasCBatch := cProber.(BatchJoinKeyProber)
	bExact, hasBExact := bProber.(ExactPrimaryKeyProber)
	cExact, hasCExact := cProber.(ExactPrimaryKeyProber)
	if !hasAProj || !hasBBatch || !hasCBatch ||
		!hasBExact || !bExact.ExactPrimaryKeyMatch() ||
		!hasCExact || !cExact.ExactPrimaryKeyMatch() {
		return Source{}, false, nil
	}

	st.indexesBuf = aProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchA, matchedA := matchLocalFilterIndex(st.indexesBuf, st.operandFilters[aOpIdx].eqs)
	if !matchedA || matchA.index.Primary {
		return Source{}, false, nil
	}
	st.indexesBuf = bProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchB, matchedB := matchStageJoinIndex(stage0, st.indexesBuf, st.operandFilters[bOpIdx].eqs)
	if !matchedB || !matchB.index.Primary || !matchB.fullMatch {
		return Source{}, false, nil
	}
	sp1 := &st.stagePlans[1]
	matchC := sp1.match
	if !sp1.planned || !matchC.index.Primary || !matchC.fullMatch {
		st.indexesBuf = cProber.AppendJoinIndexes(st.indexesBuf[:0])
		var matchedC bool
		matchC, matchedC = matchStageJoinIndex(stage1, st.indexesBuf, nil)
		if !matchedC || !matchC.index.Primary || !matchC.fullMatch {
			return Source{}, false, nil
		}
	}

	// Require exactly one residual WHERE conjunct: B.cmp <op> COALESCE(C.col, intConst).
	var residual *sqlast.Expr
	for _, c := range st.whereConjuncts {
		if c == nil {
			continue
		}
		covered := false
		for _, e := range st.operandFilters[aOpIdx].exprs {
			if e == c {
				covered = true
				break
			}
		}
		if !covered {
			for _, e := range st.operandFilters[bOpIdx].exprs {
				if e == c {
					covered = true
					break
				}
			}
		}
		if covered {
			continue
		}
		if residual != nil {
			return Source{}, false, nil
		}
		residual = c
	}
	if residual == nil || residual.Kind != sqlast.ExprScalarCompare || residual.Negated {
		return Source{}, false, nil
	}
	var bCmpKey, cColKey string
	var bCmpOp sqlast.CmpOp
	var cDefault int64
	if s1, k1, ok := parseTopLevelScalarPath(residual.ScalarLeft); ok && s1 == bOpIdx {
		s2, k2, def, ok2 := parseCoalesceInt64(residual.ScalarRight)
		if !ok2 || s2 != cOpIdx {
			return Source{}, false, nil
		}
		bCmpKey, cColKey, cDefault, bCmpOp = k1, k2, def, residual.Op
	} else if s2, k2, ok := parseTopLevelScalarPath(residual.ScalarRight); ok && s2 == bOpIdx {
		s1, k1, def, ok1 := parseCoalesceInt64(residual.ScalarLeft)
		rop, rok := reverseCmpOp(residual.Op)
		if !ok1 || !rok || s1 != cOpIdx {
			return Source{}, false, nil
		}
		bCmpKey, cColKey, cDefault, bCmpOp = k2, k1, def, rop
	} else {
		return Source{}, false, nil
	}
	switch bCmpOp {
	case sqlast.OpGt, sqlast.OpGe, sqlast.OpLt, sqlast.OpLe, sqlast.OpEq:
	default:
		return Source{}, false, nil
	}

	ord0 := tree.OrderBy[0]
	if ord0.Output != 0 || ord0.Scalar != nil || ord0.Path == nil || ord0.Path.MergedUsing != 0 ||
		ord0.Path.Source != bOpIdx || len(ord0.Path.Segments) != 1 || ord0.Path.Segments[0].IsIndex {
		return Source{}, false, nil
	}
	bSortKey := ord0.Path.Segments[0].Key
	hasTie := len(tree.OrderBy) == 2
	var tieFromA bool
	var tieKey string
	var tieDesc bool
	if hasTie {
		ord1 := tree.OrderBy[1]
		if ord1.Output != 0 || ord1.Scalar != nil || ord1.Path == nil || ord1.Path.MergedUsing != 0 ||
			len(ord1.Path.Segments) != 1 || ord1.Path.Segments[0].IsIndex {
			return Source{}, false, nil
		}
		switch ord1.Path.Source {
		case aOpIdx:
			tieFromA = true
		case bOpIdx:
			tieFromA = false
		default:
			return Source{}, false, nil
		}
		tieKey = ord1.Path.Segments[0].Key
		tieDesc = ord1.Desc
	}

	if st.leftPK == nil {
		st.leftPK = &inljFused3WayLeftPKState{}
	}
	fs := st.leftPK
	fs.resetRun()
	fs.nConst = 0
	fs.bBatch = bBatch
	fs.cBatch = cBatch
	fs.cancel = parent.Options.Cancel

	addConst := func(op sqlast.Operand) (int, bool) {
		val, known, vErr := j.joinOperand(op, args)
		if vErr != nil || !known || val.kind == kindNull {
			return -1, false
		}
		if fs.nConst >= len(fs.consts) {
			return -1, false
		}
		idx := fs.nConst
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) > len(fs.cTexts[idx]) {
				return -1, false
			}
			n := copy(fs.cTexts[idx][:], val.num)
			val.num = fs.cTexts[idx][:n]
		}
		kv := scalarToJoinKeyValue(val)
		if kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
			return -1, false
		}
		fs.consts[idx] = kv
		fs.nConst++
		return idx, true
	}

	findConstForEq := func(eqs []inljLocalEq, key string) (int, bool) {
		for _, eq := range eqs {
			if trimSlash(eq.path) == key {
				return addConst(eq.operand)
			}
		}
		return -1, false
	}

	var plan inljLeftPKPlan
	plan.aOpIdx, plan.bOpIdx, plan.cOpIdx = aOpIdx, bOpIdx, cOpIdx
	plan.matchA, plan.matchB, plan.matchC = matchA, matchB, matchC
	plan.bCmpOp = bCmpOp
	plan.cColKey = cColKey
	plan.cDefault = cDefault
	plan.bSortDesc = ord0.Desc
	plan.hasTie = hasTie
	plan.tieFromA = tieFromA
	plan.tieDesc = tieDesc
	plan.limit = limitVal

	var ok bool
	plan.aFastPredCount, ok = compileFastLocalExprs(j, st.operandFilters[aOpIdx].exprs, args, &plan.aFastPreds)
	if !ok {
		return Source{}, false, nil
	}
	plan.bFastPredCount, ok = compileFastLocalExprs(j, st.operandFilters[bOpIdx].exprs, args, &plan.bFastPreds)
	if !ok {
		return Source{}, false, nil
	}

	aProjKeys := fs.aProjKeysBuf[:0]
	bProjKeys := fs.bProjKeysBuf[:0]
	for i := range plan.aFastPredCount {
		var col int
		aProjKeys, col, ok = addUniqueKey(aProjKeys, plan.aFastPreds[i].key)
		if !ok {
			return Source{}, false, nil
		}
		plan.aFastPreds[i].colIdx = col
	}
	for c := range matchB.arity {
		src := matchB.sources[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := addConst(src.operand)
			if !cok {
				return Source{}, false, nil
			}
			plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchB.index.Columns[c]}
			continue
		}
		jk := stage0.ref.On.Keys[src.joinIdx].Left
		if jk == nil || jk.Source != aOpIdx || len(jk.Segments) != 1 || jk.Segments[0].IsIndex {
			return Source{}, false, nil
		}
		colKey := jk.Segments[0].Key
		if ci, okC := findConstForEq(st.operandFilters[aOpIdx].eqs, colKey); okC {
			plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchB.index.Columns[c]}
			continue
		}
		if ci, okC := findConstForEq(st.operandFilters[bOpIdx].eqs, trimSlash(matchB.index.Columns[c])); okC {
			plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchB.index.Columns[c]}
			continue
		}
		var col int
		aProjKeys, col, ok = addUniqueKey(aProjKeys, colKey)
		if !ok {
			return Source{}, false, nil
		}
		plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: matchB.index.Columns[c]}
	}

	// A row of B has the key it was found by, so its key columns are not read.
	bKeySpec := func(key string) (inljLeftPKKeySpec, bool) {
		for c := range matchB.arity {
			if trimSlash(plan.bKeySpecs[c].colKey) == key {
				return plan.bKeySpecs[c], true
			}
		}
		return inljLeftPKKeySpec{}, false
	}
	preds := plan.bFastPreds[:plan.bFastPredCount]
	plan.bFastPredCount = 0
	for _, pred := range preds {
		if spec, isKey := bKeySpec(pred.key); isKey && spec.kind == leftPKKeyConst &&
			pred.acceptsKey(&fs.consts[spec.idx]) {
			continue
		}
		bProjKeys, pred.colIdx, ok = addUniqueKey(bProjKeys, pred.key)
		if !ok {
			return Source{}, false, nil
		}
		plan.bFastPreds[plan.bFastPredCount] = pred
		plan.bFastPredCount++
	}

	bProjKeys, plan.bCmpColIdx, ok = addUniqueKey(bProjKeys, bCmpKey)
	if !ok {
		return Source{}, false, nil
	}
	bProjKeys, plan.bSortColIdx, ok = addUniqueKey(bProjKeys, bSortKey)
	if !ok {
		return Source{}, false, nil
	}
	if hasTie {
		if spec, isKey := bKeySpec(tieKey); !tieFromA && isKey && spec.kind == leftPKKeyFromA {
			plan.tieFromA, plan.tieColIdx = true, spec.idx
		} else if tieFromA {
			aProjKeys, plan.tieColIdx, ok = addUniqueKey(aProjKeys, tieKey)
		} else {
			bProjKeys, plan.tieColIdx, ok = addUniqueKey(bProjKeys, tieKey)
		}
		if !ok {
			return Source{}, false, nil
		}
	}

	for c := range matchC.arity {
		src := matchC.sources[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := addConst(src.operand)
			if !cok {
				return Source{}, false, nil
			}
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchC.index.Columns[c]}
			continue
		}
		jk := stage1.ref.On.Keys[src.joinIdx].Left
		if jk == nil || len(jk.Segments) != 1 || jk.Segments[0].IsIndex {
			return Source{}, false, nil
		}
		colKey := jk.Segments[0].Key
		switch jk.Source {
		case aOpIdx:
			if ci, okC := findConstForEq(st.operandFilters[aOpIdx].eqs, colKey); okC {
				plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchC.index.Columns[c]}
				continue
			}
			var col int
			aProjKeys, col, ok = addUniqueKey(aProjKeys, colKey)
			if !ok {
				return Source{}, false, nil
			}
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: matchC.index.Columns[c]}
		case bOpIdx:
			remapped := false
			for bk := range matchB.arity {
				if trimSlash(plan.bKeySpecs[bk].colKey) == colKey {
					plan.cKeySpecs[c] = inljLeftPKKeySpec{
						kind:   plan.bKeySpecs[bk].kind,
						idx:    plan.bKeySpecs[bk].idx,
						colKey: matchC.index.Columns[c],
					}
					remapped = true
					break
				}
			}
			if !remapped {
				if ci, okC := findConstForEq(st.operandFilters[bOpIdx].eqs, colKey); okC {
					plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchC.index.Columns[c]}
					continue
				}
				var col int
				bProjKeys, col, ok = addUniqueKey(bProjKeys, colKey)
				if !ok {
					return Source{}, false, nil
				}
				plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromB, idx: col, colKey: matchC.index.Columns[c]}
			}
		default:
			return Source{}, false, nil
		}
	}
	fs.cProjKeysBuf[0] = cColKey
	plan.aProjKeys = aProjKeys
	plan.bProjKeys = bProjKeys
	plan.cProjKeys = fs.cProjKeysBuf[:]
	fs.aProjKeysBuf = aProjKeys
	fs.bProjKeysBuf = bProjKeys

	aOut, okAO := collectLeftPKOperandKeys(owner, j, aOpIdx, fs.aOutKeysBuf[:0])
	bOut, okBO := collectLeftPKOperandKeys(owner, j, bOpIdx, fs.bOutKeysBuf[:0])
	cOut, okCO := collectLeftPKOperandKeys(owner, j, cOpIdx, fs.cOutKeysBuf[:0])
	fs.aOutKeysBuf = aOut
	fs.bOutKeysBuf = bOut
	fs.cOutKeysBuf = cOut
	if !okAO || !okBO || !okCO || len(aOut) > MaxProjectedJoinFields ||
		len(bOut) > MaxProjectedJoinFields || len(cOut) > MaxProjectedJoinFields {
		return Source{}, false, nil
	}
	plan.aOutKeys, plan.bOutKeys, plan.cOutKeys = aOut, bOut, cOut

	findKeyInList := func(list []string, key string) int {
		for i, k := range list {
			if k == key {
				return i
			}
		}
		return -1
	}

	for i, k := range aOut {
		if idx := findKeyInList(aProjKeys, k); idx >= 0 {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitA, idx: idx, name: k}
		} else if ci, okC := findConstForEq(st.operandFilters[aOpIdx].eqs, k); okC {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci, name: k}
		} else {
			return Source{}, false, nil
		}
	}
	for i, k := range bOut {
		if idx := findKeyInList(bProjKeys, k); idx >= 0 {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitB, idx: idx, name: k}
		} else if spec, isKey := bKeySpec(k); isKey {
			kind := leftPKEmitConst
			if spec.kind == leftPKKeyFromA {
				kind = leftPKEmitA
			}
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: kind, idx: spec.idx, name: k}
		} else if ci, okC := findConstForEq(st.operandFilters[bOpIdx].eqs, k); okC {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci, name: k}
		} else {
			return Source{}, false, nil
		}
	}
	for i, k := range cOut {
		if k == cColKey {
			plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitCCol, name: k}
			continue
		}
		matched := false
		for ck := range matchC.arity {
			if trimSlash(plan.cKeySpecs[ck].colKey) != k {
				continue
			}
			spec := plan.cKeySpecs[ck]
			switch spec.kind {
			case leftPKKeyConst:
				plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: spec.idx, name: k}
			case leftPKKeyFromA:
				plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitA, idx: spec.idx, name: k}
			case leftPKKeyFromB:
				plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitB, idx: spec.idx, name: k}
			}
			matched = true
			break
		}
		if !matched {
			return Source{}, false, nil
		}
	}

	for c := range matchA.arity {
		val, known, vErr := j.joinOperand(matchA.sources[c].operand, args)
		if vErr != nil {
			return Source{}, false, vErr
		}
		if !known || val.kind == kindNull {
			return Source{}, false, nil
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) > len(fs.aText[c]) {
				return Source{}, false, nil
			}
			n := copy(fs.aText[c][:], val.num)
			val.num = fs.aText[c][:n]
		}
		fs.aKeys[c] = scalarToJoinKeyValue(val)
	}

	fs.plan = plan

	bBatch.BeginPrimaryBatch()
	defer bBatch.EndPrimaryBatch()
	cBatch.BeginPrimaryBatch()
	defer cBatch.EndPrimaryBatch()

	err = aProj.ProbeIndexProjectedInto(
		matchA.index.Name, fs.aKeys[:matchA.arity], plan.aProjKeys, &st.maskScratch, fs,
	)
	if err == nil && !fs.declined {
		err = fs.joinBatch()
	}
	if err != nil {
		if errors.Is(err, errFusedLeftPKDeclined) || fs.declined {
			return Source{}, false, nil
		}
		return Source{}, false, err
	}
	if fs.declined {
		return Source{}, false, nil
	}

	out := &j.spools[0]
	out.reset()
	if err := out.beginGrow(0, len(j.operands)); err != nil {
		return Source{}, false, err
	}
	opA := &j.operands[aOpIdx]
	opB := &j.operands[bOpIdx]
	opC := &j.operands[cOpIdx]
	opA.spool.reset()
	opB.spool.reset()
	opC.spool.reset()
	opA.active, opB.active, opC.active = 0, 0, 0
	if err := opA.spool.beginGrow(0, 1); err != nil {
		return Source{}, false, err
	}
	if err := opB.spool.beginGrow(0, 1); err != nil {
		return Source{}, false, err
	}
	if err := opC.spool.beginGrow(0, 1); err != nil {
		return Source{}, false, err
	}

	colA := j.sources[aOpIdx].offset
	colB := j.sources[bOpIdx].offset
	colC := j.sources[cOpIdx].offset
	out.columns[colA].owner = &opA.spool
	out.columns[colB].owner = &opB.spool
	out.columns[colC].owner = &opC.spool

	var valsBuf [MaxProjectedJoinFields]JoinProjectedValue
	emitDoc := func(sp *relationSpool, active *int64, specs []inljLeftPKEmitSpec, entry *inljLeftPKHeapEntry, outKeys []string) (spoolCell, error) {
		for i := range len(outKeys) {
			spec := specs[i]
			switch spec.kind {
			case leftPKEmitNull:
				valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
			case leftPKEmitConst:
				kv := fs.consts[spec.idx]
				switch kv.Kind {
				case TypeNumber:
					valsBuf[i] = JoinProjectedValue{Kind: TypeNumber, Int64: kv.Int64}
				case TypeString:
					valsBuf[i] = JoinProjectedValue{Kind: TypeString, Text: byteview.Bytes(kv.String)}
				case TypeBool:
					valsBuf[i] = JoinProjectedValue{Kind: TypeBool, Bool: kv.Bool}
				default:
					valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
				}
			case leftPKEmitA:
				valsBuf[i] = heapValToProjected(entry.aVals[spec.idx], entry.aText)
			case leftPKEmitB:
				valsBuf[i] = heapValToProjected(entry.bVals[spec.idx], entry.bText)
			case leftPKEmitCCol:
				if entry.cIsNull {
					valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
				} else {
					valsBuf[i] = JoinProjectedValue{Kind: TypeNumber, Int64: entry.cVal}
				}
			}
		}
		st.projDocBuf = appendProjectedJSON(st.projDocBuf[:0], outKeys, valsBuf[:len(outKeys)])
		slabID, off, owned, aErr := sp.appendOwnedBytesGrowSpan(
			st.projDocBuf, parent.Options.Cancel, frame,
			"fused left pk join document", active,
		)
		if aErr != nil {
			return spoolCell{}, aErr
		}
		return sp.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))), nil
	}

	for ri := range fs.heapLen {
		entry := &fs.heap[ri]
		cellA, errA := emitDoc(&opA.spool, &opA.active, plan.aEmit[:len(aOut)], entry, aOut)
		if errA != nil {
			j.releaseExecution(frame)
			return Source{}, false, errA
		}
		cellB, errB := emitDoc(&opB.spool, &opB.active, plan.bEmit[:len(bOut)], entry, bOut)
		if errB != nil {
			j.releaseExecution(frame)
			return Source{}, false, errB
		}
		var cellC spoolCell
		if entry.cHasRow {
			var errC error
			cellC, errC = emitDoc(&opC.spool, &opC.active, plan.cEmit[:len(cOut)], entry, cOut)
			if errC != nil {
				j.releaseExecution(frame)
				return Source{}, false, errC
			}
		} else {
			cellC = spoolNullBytesCell()
		}
		out.columns[colA].cells = append(out.columns[colA].cells, cellA)
		out.columns[colB].cells = append(out.columns[colB].cells, cellB)
		out.columns[colC].cells = append(out.columns[colC].cells, cellC)
	}
	out.rows = fs.heapLen
	out.plannedData = out.dataLen
	j.activeBytes[0] = 0
	j.lastPairs[0] = uint64(fs.pairs)
	j.lastPairs[1] = uint64(fs.heapLen)
	j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
	j.lastAlgorithm[1] = joinAlgoIndexNestedLoop
	j.lastProbes[0] = fs.probes
	j.lastProbes[1] = 0
	j.final = out
	j.publishStats(out)
	return fromRelationSpool(out), true, nil
}

func heapValToProjected(hv inljLeftPKHeapVal, text []byte) JoinProjectedValue {
	if hv.missing {
		return JoinProjectedValue{Missing: true}
	}
	switch hv.kind {
	case TypeNull:
		return JoinProjectedValue{Kind: TypeNull}
	case TypeBool:
		return JoinProjectedValue{Kind: TypeBool, Bool: hv.bval}
	case TypeNumber:
		return JoinProjectedValue{Kind: TypeNumber, Int64: hv.ival}
	case TypeString:
		return JoinProjectedValue{Kind: TypeString, Text: text[hv.textOff : hv.textOff+hv.textLen]}
	default:
		return JoinProjectedValue{Kind: TypeNull}
	}
}

type leftPKKeyCollector struct {
	opIdx int
	keys  []string
}

func (c *leftPKKeyCollector) addKey(p *sqlast.PathExpr) bool {
	if p == nil {
		return true
	}
	if p.MergedUsing != 0 {
		return false
	}
	if p.Source != c.opIdx {
		return true
	}
	if len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
		return false
	}
	name := p.Segments[0].Key
	for _, k := range c.keys {
		if k == name {
			return true
		}
	}
	c.keys = append(c.keys, name)
	return len(c.keys) <= MaxProjectedJoinFields
}

func (c *leftPKKeyCollector) walkScalar(sc *sqlast.ScalarExpr) bool {
	if sc == nil {
		return true
	}
	if sc.Subquery() != nil {
		return false
	}
	if !c.addKey(sc.Path) || !c.walkScalar(sc.Left) || !c.walkScalar(sc.Right) || !c.walkScalar(sc.Else) {
		return false
	}
	for i := range sc.Whens {
		if !c.walkScalar(sc.Whens[i].Match) || !c.walkScalar(sc.Whens[i].Result) || !c.walkExpr(sc.Whens[i].Predicate) {
			return false
		}
	}
	return true
}

func (c *leftPKKeyCollector) walkExpr(e *sqlast.Expr) bool {
	if e == nil {
		return true
	}
	if e.Subquery != nil {
		return false
	}
	if !c.addKey(e.Path) || !c.addKey(e.RightPath) || !c.walkScalar(e.ScalarLeft) || !c.walkScalar(e.ScalarRight) {
		return false
	}
	for _, k := range e.Kids {
		if !c.walkExpr(k) {
			return false
		}
	}
	return true
}

// collectLeftPKOperandKeys mirrors collectOperandProjectedKeys(..., stageIdx=-1)
// while reusing dst to avoid per-execution slice allocations.
func collectLeftPKOperandKeys(
	owner *Statement,
	j *statementRelationJoin,
	opIdx int,
	dst []string,
) ([]string, bool) {
	if owner == nil || owner.tree == nil || j == nil {
		return dst, false
	}
	tree := owner.tree
	if tree.Set != nil || owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return dst, false
	}
	c := leftPKKeyCollector{opIdx: opIdx, keys: dst[:0]}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Window != nil || col.AggFilter != nil || len(col.AggOrder) > 0 {
			return c.keys, false
		}
		if !c.addKey(col.Path) || !c.walkScalar(col.Scalar) {
			return c.keys, false
		}
	}
	if !c.walkExpr(tree.Where) || !c.walkExpr(tree.Having) {
		return c.keys, false
	}
	for _, g := range tree.GroupBy {
		if !c.addKey(g) {
			return c.keys, false
		}
	}
	for i := range tree.OrderBy {
		if !c.addKey(tree.OrderBy[i].Path) || !c.walkScalar(tree.OrderBy[i].Scalar) {
			return c.keys, false
		}
	}
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for s := range j.stages {
		st := &j.stages[s]
		if reordered && s < len(j.execPlan.stages) {
			st = &j.execPlan.stages[s]
		}
		if len(st.using) > 0 {
			return c.keys, false
		}
		if st.ref.On != nil {
			for k := range st.ref.On.Keys {
				if !c.addKey(st.ref.On.Keys[k].Left) || !c.addKey(st.ref.On.Keys[k].Right) {
					return c.keys, false
				}
			}
			if !c.walkExpr(st.ref.On.Expr) {
				return c.keys, false
			}
		}
	}
	slices.Sort(c.keys)
	return c.keys, true
}
