package query

import (
	"bytes"
	"cmp"
	"errors"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

// --- Unified parameterized fused PK join engine (2-way INNER & 3-way LEFT) ---

var errFusedPKDeclined = errors.New("query: fused pk join declined")

const (
	maxFusedLeftPKLimit = 1024
	leftPKBatchRows     = 1024 // rows of A joined per batch in 3-way mode
	leftPKFirstRows     = 64   // minimum rows C is first asked for
)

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

type inljLeftPKEmitKind uint8

const (
	leftPKEmitConst inljLeftPKEmitKind = iota
	leftPKEmitA
	leftPKEmitB
	leftPKEmitCCol
)

type inljLeftPKEmitSpec struct {
	kind inljLeftPKEmitKind
	idx  int // index into consts, aVals, or bVals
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

func (e *inljLeftPKHeapEntry) tieBytes() []byte {
	if e.tieStr {
		return e.tieBuf[:e.tieLen]
	}
	return nil
}

type inljFusedPKPlan struct {
	twoWay bool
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

	bCmpColIdx int
	bCmpOp     sqlast.CmpOp
	cColKey    string
	cDefault   int64

	// Sort specification: in 2-way mode indexes into aProjKeys; in 3-way mode
	// bSortColIdx indexes into bProjKeys and tieFromA selects aProjKeys vs bProjKeys.
	bSortColIdx int
	bSortDesc   bool
	hasTie      bool
	tieFromA    bool
	tieColIdx   int
	tieDesc     bool
	limit       int

	outSpecs []inljLeftPKEmitSpec
	aEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
	bEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
	cEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
}

type inljFusedPKState struct {
	plan   inljFusedPKPlan
	aKeys  [store.MaxIndexColumns]JoinKeyValue
	bKeys  [store.MaxIndexColumns]JoinKeyValue
	cKeys  [store.MaxIndexColumns]JoinKeyValue
	aText  [store.MaxIndexColumns][64]byte
	consts [16]JoinKeyValue
	cTexts [16][64]byte
	nConst int

	// Buffered rows of A (strings packed as (off<<24)|len in IntVal).
	aVals     []storeio.CompactPointValue
	aRowsText []byte
	rows      int
	twoWayRow []fused2WayRow

	// Batch probe buffers for B and C.
	bAsk   []JoinKeyValue
	keys   []JoinKeyValue
	bVals  []JoinProjectedValue
	bFound []bool
	cVals  []JoinProjectedValue
	cFound []bool
	order  []leftPKOrderedRow
	cAt    []int32

	outSpecs     []inljLeftPKEmitSpec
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

func (s *inljFusedPKState) resetRun() {
	s.heapLen, s.declined, s.probes, s.pairs = 0, false, 0, 0
	s.twoWayRow = s.twoWayRow[:0]
	s.resetBatch()
}

func (s *inljFusedPKState) resetBatch() {
	s.aVals, s.aRowsText = s.aVals[:0], s.aRowsText[:0]
	s.rows, s.bAsk = 0, s.bAsk[:0]
}

func (s *inljFusedPKState) decline() error {
	s.declined = true
	return errFusedPKDeclined
}

func (s *inljFusedPKState) OnIndexProjectedRaw(_ []byte) error {
	return s.decline()
}

func unpackCompactString(cv storeio.CompactPointValue, text []byte) (off, ln int, b []byte) {
	off = int(cv.IntVal >> 24)
	ln = int(cv.IntVal & ((1 << 24) - 1))
	return off, ln, text[off : off+ln]
}

func (s *inljFusedPKState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	p := &s.plan
	nRows, nCols := sc.RowCount(), len(p.aProjKeys)
	aFast := p.aFastPreds[:p.aFastPredCount]
	bArity := p.matchB.arity

	for ri := 0; ri < nRows; ri++ {
		if s.cancel != nil {
			if err := s.cancel.checkpoint(ri); err != nil {
				return err
			}
		}
		keepA, supported := evalFastLocalCompactPreds(sc, ri, aFast)
		if !supported {
			return s.decline()
		}
		if !keepA {
			continue
		}

		var row fused2WayRow
		if p.twoWay {
			var ok bool
			if row.sortStr, row.sortInt, ok = decodeTwoWaySortKey(sc.Col(p.bSortColIdx, ri)); !ok {
				return s.decline()
			}
			if p.hasTie {
				if row.tieStr, row.tieInt, ok = decodeTwoWaySortKey(sc.Col(p.tieColIdx, ri)); !ok {
					return s.decline()
				}
			}
		}

		first, text := len(s.aVals), len(s.aRowsText)
		row.aOff = first
		for ai := 0; ai < nCols; ai++ {
			cv := sc.Col(ai, ri)
			cv.Raw = nil
			switch cv.Kind {
			case storeio.CompactPointInt64, storeio.CompactPointBool, storeio.CompactPointNull, storeio.CompactPointMissing:
				s.aVals = append(s.aVals, cv)
			case storeio.CompactPointString:
				start := len(s.aRowsText)
				if (p.twoWay && !isSimpleJSONText(cv.Text)) || len(cv.Text) >= 1<<24 || uint64(start) >= 1<<40 {
					return s.decline()
				}
				s.aRowsText = append(s.aRowsText, cv.Text...)
				if p.twoWay {
					if ai == p.bSortColIdx {
						row.sortOff, row.sortLen = start, len(cv.Text)
					}
					if p.hasTie && ai == p.tieColIdx {
						row.tieOff, row.tieLen = start, len(cv.Text)
					}
				}
				s.aVals = append(s.aVals, storeio.CompactPointValue{
					Kind:   storeio.CompactPointString,
					IntVal: int64(start)<<24 | int64(len(cv.Text)),
				})
			default:
				return s.decline()
			}
		}

		if p.twoWay {
			s.twoWayRow = append(s.twoWayRow, row)
			s.rows++
			continue
		}

		bProbeable, ok := s.buildPKProbeKeys(bArity, &p.bKeySpecs, s.aVals[first:], nil, &s.bKeys)
		if !ok {
			return s.decline()
		}
		if !bProbeable {
			s.aVals, s.aRowsText = s.aVals[:first], s.aRowsText[:text]
			continue
		}
		s.bAsk = append(s.bAsk, s.bKeys[:bArity]...)
		s.rows++
	}
	if !p.twoWay && s.rows >= leftPKBatchRows {
		return s.joinBatch()
	}
	return nil
}

func (s *inljFusedPKState) buildPKProbeKeys(
	arity int,
	specs *[store.MaxIndexColumns]inljLeftPKKeySpec,
	aVals []storeio.CompactPointValue,
	bVals []JoinProjectedValue,
	dst *[store.MaxIndexColumns]JoinKeyValue,
) (probeable, ok bool) {
	for k := range arity {
		spec := specs[k]
		var kv JoinKeyValue
		var convOK bool
		switch spec.kind {
		case leftPKKeyConst:
			dst[k] = s.consts[spec.idx]
			continue
		case leftPKKeyFromA:
			cv := aVals[spec.idx]
			if kv, convOK = compactPointToJoinKey(cv, s.aRowsText); !convOK {
				return false, cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing
			}
		case leftPKKeyFromB:
			jv := bVals[spec.idx]
			if kv, convOK = projectedToJoinKey(jv); !convOK {
				return false, jv.Missing || jv.Kind == TypeNull
			}
		default:
			return false, false
		}
		dst[k] = kv
	}
	return true, true
}

func (s *inljFusedPKState) probeBProjected(n int) error {
	s.bVals = resize(s.bVals, n*len(s.plan.bProjKeys))
	s.bFound = resize(s.bFound, n)
	if ok, err := s.bBatch.ProbePrimaryProjectedMany(s.bAsk, s.plan.bProjKeys, s.bVals, s.bFound); err != nil {
		return err
	} else if !ok {
		return s.decline()
	}
	s.probes += uint64(n)
	return nil
}

func (s *inljFusedPKState) better(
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
		order = cmp.Compare(tieIntA, tieIntB)
	}
	if s.plan.tieDesc {
		return order > 0
	}
	return order < 0
}

func (s *inljFusedPKState) heapWorse(i, j int) bool {
	a, b := &s.heap[i], &s.heap[j]
	return s.better(b.sortVal, b.tieStr, b.tieInt, b.tieBytes(), a.sortVal, a.tieStr, a.tieInt, a.tieBytes())
}

func (s *inljFusedPKState) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !s.heapWorse(i, parent) {
			break
		}
		s.heap[i], s.heap[parent] = s.heap[parent], s.heap[i]
		i = parent
	}
}

func (s *inljFusedPKState) siftDown(i int) {
	for n := s.heapLen; ; {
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

// --- Shared fused PK planning ---

func (j *statementRelationJoin) planFusedAB(
	twoWay bool,
	idxSource IndexedJoinSource,
	args []any,
	limitVal int,
	cancel *CancelFlag,
	bBatchOut *BatchJoinKeyProber,
) (
	fs *inljFusedPKState,
	aProj ProjectedIndexKeyProber,
	stage0, stage1 *relationJoinStage,
	aProjKeys, bProjKeys []string,
	ok bool,
) {
	st := j.inlj
	aOpIdx, bOpIdx, cOpIdx := 0, 1, 2
	stage0 = &j.stages[0]
	if !twoWay {
		stage1 = &j.stages[1]
	}
	if j.execPlan != nil && len(j.execPlan.stages) > 0 {
		aOpIdx = j.execPlan.firstOperand
		stage0, bOpIdx = &j.execPlan.stages[0], j.execPlan.rightOperand[0]
		if !twoWay && len(j.execPlan.stages) > 1 {
			stage1, cOpIdx = &j.execPlan.stages[1], j.execPlan.rightOperand[1]
		}
	}
	if !j.operands[aOpIdx].physical || !j.operands[bOpIdx].physical ||
		stage0.ref.Join != sqlast.JoinInner || len(stage0.using) != 0 ||
		(stage0.ref.On != nil && stage0.ref.On.Residual) ||
		st.operandFilters[aOpIdx].nullable || st.operandFilters[bOpIdx].nullable {
		return nil, nil, nil, nil, nil, nil, false
	}
	aProj, bBatch, matchA, matchB, ok := j.resolveFusedABProbers(idxSource, aOpIdx, bOpIdx, stage0)
	if !ok {
		return nil, nil, nil, nil, nil, nil, false
	}
	if st.fusedPK == nil {
		st.fusedPK = &inljFusedPKState{}
	}
	fs = st.fusedPK
	fs.resetRun()
	fs.nConst = 0
	fs.bBatch, fs.cancel = bBatch, cancel
	*bBatchOut = bBatch
	fs.plan = inljFusedPKPlan{
		twoWay: twoWay, aOpIdx: aOpIdx, bOpIdx: bOpIdx, cOpIdx: cOpIdx,
		matchA: matchA, matchB: matchB, limit: limitVal,
	}
	plan := &fs.plan
	if plan.aFastPredCount, ok = j.compileFastLocalExprs(st.operandFilters[aOpIdx].exprs, args, &plan.aFastPreds); !ok {
		return nil, nil, nil, nil, nil, nil, false
	}
	if plan.bFastPredCount, ok = j.compileFastLocalExprs(st.operandFilters[bOpIdx].exprs, args, &plan.bFastPreds); !ok {
		return nil, nil, nil, nil, nil, nil, false
	}
	aProjKeys, ok = addFastPredKeys(fs.aProjKeysBuf[:0], plan.aFastPreds[:plan.aFastPredCount])
	if !ok {
		return nil, nil, nil, nil, nil, nil, false
	}
	bProjKeys = fs.bProjKeysBuf[:0]
	if !j.bindFusedKeySpecs(plan.matchB, stage0, plan.aOpIdx, -1, false,
		st.operandFilters[aOpIdx].eqs, st.operandFilters[bOpIdx].eqs,
		args, &aProjKeys, nil, fs, &plan.bKeySpecs) {
		return nil, nil, nil, nil, nil, nil, false
	}
	preds := plan.bFastPreds[:plan.bFastPredCount]
	plan.bFastPredCount = 0
	for _, pred := range preds {
		if spec, isKey := findFusedKeySpec(&plan.bKeySpecs, matchB.arity, pred.key); isKey &&
			spec.kind == leftPKKeyConst && pred.acceptsKey(&fs.consts[spec.idx]) {
			continue
		}
		if bProjKeys, pred.colIdx, ok = addUniqueKey(bProjKeys, pred.key); !ok {
			return nil, nil, nil, nil, nil, nil, false
		}
		plan.bFastPreds[plan.bFastPredCount] = pred
		plan.bFastPredCount++
	}
	return fs, aProj, stage0, stage1, aProjKeys, bProjKeys, true
}

func (j *statementRelationJoin) runFusedAProbe(fs *inljFusedPKState, aProj ProjectedIndexKeyProber, args []any) (bool, error) {
	plan := &fs.plan
	if okA, errA := j.bindFusedAKeys(plan.matchA, args, fs.aKeys[:], fs.aText[:]); errA != nil {
		return false, errA
	} else if !okA {
		return false, nil
	}
	err := aProj.ProbeIndexProjectedInto(
		plan.matchA.index.Name, fs.aKeys[:plan.matchA.arity], plan.aProjKeys, &j.inlj.maskScratch, fs,
	)
	if err == nil && !fs.declined && !plan.twoWay {
		err = fs.joinBatch()
	}
	if err != nil {
		if errors.Is(err, errFusedPKDeclined) || fs.declined {
			return false, nil
		}
		return false, err
	}
	return !fs.declined, nil
}

func (j *statementRelationJoin) bindFusedKeySpecs(
	match inljIndexMatch,
	stage *relationJoinStage,
	aOpIdx, bOpIdx int,
	allowB bool,
	aEqs, bEqs []inljLocalEq,
	args []any,
	aProjKeys, bProjKeys *[]string,
	fs *inljFusedPKState,
	dst *[store.MaxIndexColumns]inljLeftPKKeySpec,
) bool {
	st, plan := j.inlj, &fs.plan
	for c := range match.arity {
		src, colName := match.sources[c], match.index.Columns[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := j.addFusedConst(src.operand, args, fs)
			if !cok {
				return false
			}
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
			continue
		}
		jkSrc, colKey, ok := topLevelPathKey(stage.ref.On.Keys[src.joinIdx].Left)
		if !ok {
			return false
		}
		if allowB && jkSrc == bOpIdx {
			if spec, remapped := findFusedKeySpec(&plan.bKeySpecs, plan.matchB.arity, colKey); remapped {
				dst[c] = inljLeftPKKeySpec{kind: spec.kind, idx: spec.idx, colKey: colName}
				continue
			}
		} else if jkSrc != aOpIdx {
			return false
		}
		if allowB {
			if ci, okC := j.findFusedConstForEq(st.operandFilters[jkSrc].eqs, colKey, args, fs); okC {
				dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
				continue
			}
		} else if ci, okC := j.findFusedConstForEq(aEqs, colKey, args, fs); okC {
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
			continue
		} else if ci, okC := j.findFusedConstForEq(bEqs, trimSlash(colName), args, fs); okC {
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
			continue
		}
		var col int
		if jkSrc == aOpIdx {
			*aProjKeys, col, ok = addUniqueKey(*aProjKeys, colKey)
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: colName}
		} else {
			*bProjKeys, col, ok = addUniqueKey(*bProjKeys, colKey)
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyFromB, idx: col, colKey: colName}
		}
		if !ok {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) bindFusedAKeys(matchA inljIndexMatch, args []any, aKeys []JoinKeyValue, aText [][64]byte) (bool, error) {
	for c := range matchA.arity {
		val, known, vErr := j.joinOperand(matchA.sources[c].operand, args)
		if vErr != nil {
			return false, vErr
		}
		if !known || val.kind == kindNull {
			return false, nil
		}
		val, ok := copyDecimalKeyText(val, &aText[c], false)
		if !ok {
			return false, nil
		}
		aKeys[c] = scalarToJoinKeyValue(val)
	}
	return true, nil
}

func (j *statementRelationJoin) resolveFusedABProbers(
	idxSource IndexedJoinSource,
	aOpIdx, bOpIdx int,
	stage0 *relationJoinStage,
) (ProjectedIndexKeyProber, BatchJoinKeyProber, inljIndexMatch, inljIndexMatch, bool) {
	aProber, okA := idxSource.JoinProber(j.operands[aOpIdx].ref.Name)
	bProber, okB := idxSource.JoinProber(j.operands[bOpIdx].ref.Name)
	if !okA || !okB || aProber == nil || bProber == nil {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	aProj, hasAProj := aProber.(ProjectedIndexKeyProber)
	bBatch, hasBBatch := bProber.(BatchJoinKeyProber)
	bExact, hasBExact := bProber.(ExactPrimaryKeyProber)
	if !hasAProj || !hasBBatch || !hasBExact || !bExact.ExactPrimaryKeyMatch() {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	st := j.inlj
	st.indexesBuf = aProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchA, matchedA := matchLocalFilterIndex(st.indexesBuf, st.operandFilters[aOpIdx].eqs)
	if !matchedA || matchA.index.Primary {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	st.indexesBuf = bProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchB, matchedB := stage0.matchJoinIndex(st.indexesBuf, st.operandFilters[bOpIdx].eqs)
	if !matchedB || !matchB.index.Primary || !matchB.fullMatch {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	return aProj, bBatch, matchA, matchB, true
}
