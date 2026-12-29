package query

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
			if err := s.cancel.checkpoint(ri); err != nil {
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

func evalFusedFastLocalPreds(vals []JoinProjectedValue, fast []inljFastLocalPred) (keep, supported bool) {
	for _, fp := range fast {
		v := vals[fp.colIdx]
		switch fp.kind {
		case inljFastLocalIsNull:
			if !v.Missing && v.Kind != TypeNull {
				return false, true
			}
		case inljFastLocalEqInt:
			if v.Missing || v.Kind != TypeNumber || v.Int64 != fp.ival {
				return false, true
			}
		case inljFastLocalEqStr:
			if v.Missing || v.Kind != TypeString || byteview.String(v.Text) != fp.sval {
				return false, true
			}
		case inljFastLocalEqBool:
			if v.Missing || v.Kind != TypeBool || v.Bool != fp.bval {
				return false, true
			}
		default:
			return false, false
		}
	}
	return true, true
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
			if err := s.cancel.checkpoint(i); err != nil {
				return err
			}
		}
		if !s.bFound[i] {
			continue
		}
		bVals := s.bVals[i*len(bProj) : (i+1)*len(bProj)]

		// 4. Check B fast local predicates.
		keepB, ok := evalFusedFastLocalPreds(bVals, bFast)
		if !ok {
			s.declined = true
			return errFusedLeftPKDeclined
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
