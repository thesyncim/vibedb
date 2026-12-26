package query

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

var errFused2WayInnerPKDeclined = errors.New("query: fused 2-way inner pk join declined")

const maxFused2WayInnerPKLimit = 1024

type inner2PKOutKind uint8

const (
	inner2PKOutConst inner2PKOutKind = iota
	inner2PKOutA
	inner2PKOutB
)

type inner2PKOutSpec struct {
	kind inner2PKOutKind
	idx  int
}

type inner2PKRow struct {
	sortStr  bool
	sortInt  int64
	sortOff  int
	sortLen  int
	tieStr   bool
	tieInt   int64
	tieOff   int
	tieLen   int
	aOff     int // offset into state.aVals
	aTextOff int // offset into state.aText
}

type inner2PKPlan struct {
	aOpIdx int
	bOpIdx int

	matchA inljIndexMatch
	matchB inljIndexMatch

	aProjKeys []string
	bProjKeys []string

	aFastPreds     [8]inljFastLocalPred
	aFastPredCount int
	bFastPreds     [8]inljFastLocalPred
	bFastPredCount int

	bKeySpecs [store.MaxIndexColumns]inljLeftPKKeySpec

	ord0Idx  int
	ord0Desc bool
	hasTie   bool
	tieIdx   int
	tieDesc  bool

	limit int

	outSpecs []inner2PKOutSpec
}

type inljFused2WayInnerPKState struct {
	plan   inner2PKPlan
	aKeys  [store.MaxIndexColumns]JoinKeyValue
	aKText [store.MaxIndexColumns][64]byte
	consts [16]JoinKeyValue
	cTexts [16][64]byte
	nConst int

	// Buffered rows of A passing local predicates.
	aVals  []storeio.CompactPointValue
	aText  []byte
	rows   []inner2PKRow
	aCount int

	// Batch probe buffers for B.
	bKeys  []JoinKeyValue
	bVals  []JoinProjectedValue
	bFound []bool

	outSpecs []inner2PKOutSpec

	// Reusable projection key slices to avoid per-run heap growth.
	aProjKeysBuf []string
	bProjKeysBuf []string

	cancel   *CancelFlag
	declined bool
	probes   uint64
}

func appendQuotedSimple(arena *byteSlabArena, s string) []byte {
	dst := arena.alloc(len(s) + 2)
	dst[0] = '"'
	copy(dst[1:], s)
	dst[len(s)+1] = '"'
	return dst
}

func isSimpleJSONText(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

func (s *inljFused2WayInnerPKState) resetRun() {
	s.aVals = s.aVals[:0]
	s.aText = s.aText[:0]
	s.rows = s.rows[:0]
	s.aCount = 0
	s.declined = false
	s.probes = 0
}

func (s *inljFused2WayInnerPKState) OnIndexProjectedRaw(_ []byte) error {
	s.declined = true
	return errFused2WayInnerPKDeclined
}

func (s *inljFused2WayInnerPKState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	p := &s.plan
	nRows := sc.RowCount()
	nCols := len(p.aProjKeys)
	aFast := p.aFastPreds[:p.aFastPredCount]

	for ri := 0; ri < nRows; ri++ {
		if s.cancel != nil {
			if err := cancellationCheckpoint(s.cancel, ri); err != nil {
				return err
			}
		}
		keep := true
		for _, fp := range aFast {
			v := sc.Col(fp.colIdx, ri)
			switch fp.kind {
			case inljFastLocalIsNull:
				if v.Kind != storeio.CompactPointMissing && v.Kind != storeio.CompactPointNull {
					keep = false
				}
			case inljFastLocalEqInt:
				if v.Kind != storeio.CompactPointInt64 || v.IntVal != fp.ival {
					keep = false
				}
			case inljFastLocalEqStr:
				if v.Kind != storeio.CompactPointString || byteview.String(v.Text) != fp.sval {
					keep = false
				}
			case inljFastLocalEqBool:
				if v.Kind != storeio.CompactPointBool || v.BoolVal != fp.bval {
					keep = false
				}
			default:
				s.declined = true
				return errFused2WayInnerPKDeclined
			}
			if !keep {
				break
			}
		}
		if !keep {
			continue
		}

		// Require non-NULL Int64 or String sort/tie keys.
		sv := sc.Col(p.ord0Idx, ri)
		var row inner2PKRow
		switch sv.Kind {
		case storeio.CompactPointInt64:
			row.sortInt = sv.IntVal
		case storeio.CompactPointString:
			row.sortStr = true
		default:
			s.declined = true
			return errFused2WayInnerPKDeclined
		}
		if p.hasTie {
			tv := sc.Col(p.tieIdx, ri)
			switch tv.Kind {
			case storeio.CompactPointInt64:
				row.tieInt = tv.IntVal
			case storeio.CompactPointString:
				row.tieStr = true
			default:
				s.declined = true
				return errFused2WayInnerPKDeclined
			}
		}

		aOff := len(s.aVals)
		textOff := len(s.aText)
		row.aOff = aOff
		row.aTextOff = textOff
		for ci := 0; ci < nCols; ci++ {
			v := sc.Col(ci, ri)
			switch v.Kind {
			case storeio.CompactPointInt64, storeio.CompactPointBool, storeio.CompactPointNull, storeio.CompactPointMissing:
				s.aVals = append(s.aVals, v)
			case storeio.CompactPointString:
				if !isSimpleJSONText(v.Text) {
					s.declined = true
					return errFused2WayInnerPKDeclined
				}
				start := len(s.aText)
				if len(v.Text) >= 1<<24 || uint64(start) >= 1<<40 {
					s.declined = true
					return errFused2WayInnerPKDeclined
				}
				s.aText = append(s.aText, v.Text...)
				if ci == p.ord0Idx {
					row.sortOff = start
					row.sortLen = len(v.Text)
				}
				if p.hasTie && ci == p.tieIdx {
					row.tieOff = start
					row.tieLen = len(v.Text)
				}
				s.aVals = append(s.aVals, storeio.CompactPointValue{
					Kind:   storeio.CompactPointString,
					IntVal: int64(start)<<24 | int64(len(v.Text)),
				})
			default:
				s.declined = true
				return errFused2WayInnerPKDeclined
			}
		}
		s.rows = append(s.rows, row)
		s.aCount++
	}
	return nil
}

func (s *inljFused2WayInnerPKState) compareRows(a, b inner2PKRow) int {
	var c int
	if a.sortStr != b.sortStr {
		// Decline mixed types during execution if encountered.
		s.declined = true
		return 0
	}
	if a.sortStr {
		c = bytes.Compare(s.aText[a.sortOff:a.sortOff+a.sortLen], s.aText[b.sortOff:b.sortOff+b.sortLen])
	} else {
		c = cmp.Compare(a.sortInt, b.sortInt)
	}
	if s.plan.ord0Desc {
		c = -c
	}
	if c != 0 || !s.plan.hasTie {
		return c
	}
	if a.tieStr != b.tieStr {
		s.declined = true
		return 0
	}
	if a.tieStr {
		c = bytes.Compare(s.aText[a.tieOff:a.tieOff+a.tieLen], s.aText[b.tieOff:b.tieOff+b.tieLen])
	} else {
		c = cmp.Compare(a.tieInt, b.tieInt)
	}
	if s.plan.tieDesc {
		c = -c
	}
	return c
}

// tryRunFused2WayInnerPK executes eligible 2-table (A INNER JOIN B by full PK)
// ORDER BY (A cols) LIMIT K queries directly into e.Result without building
// intermediate JSON documents, relationSpools, or running extractRelationValues.
func (s *Statement) tryRunFused2WayInnerPK(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Cursor, bool, error) {
	if s.nested == nil || s.nested.window != nil || s.nested.set != nil ||
		s.nested.scalar != nil || s.nested.derived != nil || s.nested.cte != nil ||
		len(s.nested.subqueries) != 0 || len(s.nested.decorrelated) != 0 ||
		s.nested.relationJoin == nil {
		return Cursor{}, false, nil
	}
	j := s.nested.relationJoin
	if !j.provenDomains || len(j.operands) != 2 || len(j.stages) != 1 || s.tree == nil {
		return Cursor{}, false, nil
	}
	tree := s.tree
	if tree.Set != nil || tree.Limit == nil || tree.Offset != nil ||
		tree.Distinct || len(tree.GroupBy) != 0 || tree.Having != nil ||
		selectHasAggregate(tree) || s.window() != nil ||
		s.distinctOn != nil || s.extAgg != nil {
		return Cursor{}, false, nil
	}
	if len(tree.OrderBy) < 1 || len(tree.OrderBy) > 2 || len(tree.Columns) == 0 || len(s.names) != len(tree.Columns) {
		return Cursor{}, false, nil
	}
	limitVal, err := rowCount(tree.Limit, args, "LIMIT")
	if err != nil || limitVal <= 0 || limitVal > maxFused2WayInnerPKLimit {
		return Cursor{}, false, nil
	}
	idxSource := j.resolveJoinIndexSource(e, src)
	if idxSource == nil {
		return Cursor{}, false, nil
	}
	st := j.ensureINLJ()
	clear(st.operandFiltered)
	clear(st.stageFiltered)
	if !st.extraPrepared {
		if !st.configured {
			j.prepareOperandFilters(s)
		}
		j.attachStageExtraWhere(s)
	}

	stage0 := &j.stages[0]
	aOpIdx, bOpIdx := 0, 1
	if j.execPlan != nil && len(j.execPlan.stages) == 1 {
		aOpIdx = j.execPlan.firstOperand
		stage0 = &j.execPlan.stages[0]
		bOpIdx = j.execPlan.rightOperand[0]
	}
	if !j.operands[aOpIdx].physical || !j.operands[bOpIdx].physical {
		return Cursor{}, false, nil
	}
	if stage0.ref.Join != sqlast.JoinInner || len(stage0.using) != 0 ||
		(stage0.ref.On != nil && stage0.ref.On.Residual) {
		return Cursor{}, false, nil
	}
	if st.operandFilters[aOpIdx].nullable || st.operandFilters[bOpIdx].nullable {
		return Cursor{}, false, nil
	}
	// Require every WHERE conjunct to be covered by operandFilters[A] or operandFilters[B].
	for _, c := range st.whereConjuncts {
		if c == nil {
			continue
		}
		covered := false
		for _, expr := range st.operandFilters[aOpIdx].exprs {
			if expr == c {
				covered = true
				break
			}
		}
		if !covered {
			for _, expr := range st.operandFilters[bOpIdx].exprs {
				if expr == c {
					covered = true
					break
				}
			}
		}
		if !covered {
			return Cursor{}, false, nil
		}
	}

	// ORDER BY keys must be 1 or 2 top-level column paths on A.
	ord0 := tree.OrderBy[0]
	if ord0.Output != 0 || ord0.Scalar != nil || ord0.Path == nil || ord0.Path.MergedUsing != 0 ||
		ord0.Path.Source != aOpIdx || len(ord0.Path.Segments) != 1 || ord0.Path.Segments[0].IsIndex {
		return Cursor{}, false, nil
	}
	ord0Key := ord0.Path.Segments[0].Key
	hasTie := len(tree.OrderBy) == 2
	var tieKey string
	var tieDesc bool
	if hasTie {
		ord1 := tree.OrderBy[1]
		if ord1.Output != 0 || ord1.Scalar != nil || ord1.Path == nil || ord1.Path.MergedUsing != 0 ||
			ord1.Path.Source != aOpIdx || len(ord1.Path.Segments) != 1 || ord1.Path.Segments[0].IsIndex {
			return Cursor{}, false, nil
		}
		tieKey = ord1.Path.Segments[0].Key
		tieDesc = ord1.Desc
	}

	// Every projected column must be a simple top-level column path on A or B.
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil ||
			col.Path == nil || col.Path.MergedUsing != 0 ||
			len(col.Path.Segments) != 1 || col.Path.Segments[0].IsIndex {
			return Cursor{}, false, nil
		}
		if col.Path.Source != aOpIdx && col.Path.Source != bOpIdx {
			return Cursor{}, false, nil
		}
	}

	aProber, okA := idxSource.JoinProber(j.operands[aOpIdx].ref.Name)
	bProber, okB := idxSource.JoinProber(j.operands[bOpIdx].ref.Name)
	if !okA || !okB || aProber == nil || bProber == nil {
		return Cursor{}, false, nil
	}
	aProj, hasAProj := aProber.(ProjectedIndexKeyProber)
	bBatch, hasBBatch := bProber.(BatchJoinKeyProber)
	bExact, hasBExact := bProber.(ExactPrimaryKeyProber)
	if !hasAProj || !hasBBatch || !hasBExact || !bExact.ExactPrimaryKeyMatch() {
		return Cursor{}, false, nil
	}

	st.indexesBuf = aProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchA, matchedA := matchLocalFilterIndex(st.indexesBuf, st.operandFilters[aOpIdx].eqs)
	if !matchedA || matchA.index.Primary {
		return Cursor{}, false, nil
	}
	st.indexesBuf = bProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchB, matchedB := matchStageJoinIndex(stage0, st.indexesBuf, st.operandFilters[bOpIdx].eqs)
	if !matchedB || !matchB.index.Primary || !matchB.fullMatch {
		return Cursor{}, false, nil
	}

	if st.inner2PK == nil {
		st.inner2PK = &inljFused2WayInnerPKState{}
	}
	fs := st.inner2PK
	fs.resetRun()
	fs.nConst = 0
	fs.cancel = e.Options.Cancel

	addConst := func(op sqlast.Operand) (int, bool) {
		val, known, vErr := j.joinOperand(op, args)
		if vErr != nil || !known || val.kind == kindNull || fs.nConst >= len(fs.consts) {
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

	var plan inner2PKPlan
	plan.aOpIdx, plan.bOpIdx = aOpIdx, bOpIdx
	plan.matchA, plan.matchB = matchA, matchB
	plan.ord0Desc = ord0.Desc
	plan.hasTie = hasTie
	plan.tieDesc = tieDesc
	plan.limit = limitVal

	var ok bool
	plan.aFastPredCount, ok = compileFastLocalExprs(j, st.operandFilters[aOpIdx].exprs, args, &plan.aFastPreds)
	if !ok {
		return Cursor{}, false, nil
	}
	plan.bFastPredCount, ok = compileFastLocalExprs(j, st.operandFilters[bOpIdx].exprs, args, &plan.bFastPreds)
	if !ok {
		return Cursor{}, false, nil
	}

	aProjKeys := fs.aProjKeysBuf[:0]
	bProjKeys := fs.bProjKeysBuf[:0]
	for i := range plan.aFastPredCount {
		var col int
		aProjKeys, col, ok = addUniqueKey(aProjKeys, plan.aFastPreds[i].key)
		if !ok {
			return Cursor{}, false, nil
		}
		plan.aFastPreds[i].colIdx = col
	}
	for c := range matchB.arity {
		src := matchB.sources[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := addConst(src.operand)
			if !cok {
				return Cursor{}, false, nil
			}
			plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: matchB.index.Columns[c]}
			continue
		}
		jk := stage0.ref.On.Keys[src.joinIdx].Left
		if jk == nil || jk.Source != aOpIdx || len(jk.Segments) != 1 || jk.Segments[0].IsIndex {
			return Cursor{}, false, nil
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
			return Cursor{}, false, nil
		}
		plan.bKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: matchB.index.Columns[c]}
	}
	for i := range plan.bFastPredCount {
		var col int
		bProjKeys, col, ok = addUniqueKey(bProjKeys, plan.bFastPreds[i].key)
		if !ok {
			return Cursor{}, false, nil
		}
		plan.bFastPreds[i].colIdx = col
	}

	aProjKeys, plan.ord0Idx, ok = addUniqueKey(aProjKeys, ord0Key)
	if !ok {
		return Cursor{}, false, nil
	}
	if hasTie {
		aProjKeys, plan.tieIdx, ok = addUniqueKey(aProjKeys, tieKey)
		if !ok {
			return Cursor{}, false, nil
		}
	}

	outSpecs := fs.outSpecs[:0]
	if cap(outSpecs) < len(tree.Columns) {
		outSpecs = make([]inner2PKOutSpec, len(tree.Columns))
	} else {
		outSpecs = outSpecs[:len(tree.Columns)]
	}
	fs.outSpecs = outSpecs
	for i := range tree.Columns {
		col := &tree.Columns[i]
		key := col.Path.Segments[0].Key
		if col.Path.Source == aOpIdx {
			if ci, okC := findConstForEq(st.operandFilters[aOpIdx].eqs, key); okC {
				outSpecs[i] = inner2PKOutSpec{kind: inner2PKOutConst, idx: ci}
				continue
			}
			var idx int
			aProjKeys, idx, ok = addUniqueKey(aProjKeys, key)
			if !ok {
				return Cursor{}, false, nil
			}
			outSpecs[i] = inner2PKOutSpec{kind: inner2PKOutA, idx: idx}
		} else {
			if ci, okC := findConstForEq(st.operandFilters[bOpIdx].eqs, key); okC {
				outSpecs[i] = inner2PKOutSpec{kind: inner2PKOutConst, idx: ci}
				continue
			}
			var idx int
			bProjKeys, idx, ok = addUniqueKey(bProjKeys, key)
			if !ok {
				return Cursor{}, false, nil
			}
			outSpecs[i] = inner2PKOutSpec{kind: inner2PKOutB, idx: idx}
		}
	}
	plan.aProjKeys = aProjKeys
	plan.bProjKeys = bProjKeys
	plan.outSpecs = outSpecs
	fs.aProjKeysBuf = aProjKeys
	fs.bProjKeysBuf = bProjKeys

	for c := range matchA.arity {
		val, known, vErr := j.joinOperand(matchA.sources[c].operand, args)
		if vErr != nil {
			return Cursor{}, false, vErr
		}
		if !known || val.kind == kindNull {
			return Cursor{}, false, nil
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) > len(fs.aKText[c]) {
				return Cursor{}, false, nil
			}
			n := copy(fs.aKText[c][:], val.num)
			val.num = fs.aKText[c][:n]
		}
		fs.aKeys[c] = scalarToJoinKeyValue(val)
	}

	fs.plan = plan
	err = aProj.ProbeIndexProjectedInto(
		matchA.index.Name, fs.aKeys[:matchA.arity], plan.aProjKeys, &st.maskScratch, fs,
	)
	if err != nil {
		if errors.Is(err, errFused2WayInnerPKDeclined) || fs.declined {
			return Cursor{}, false, nil
		}
		return Cursor{}, false, err
	}
	if fs.declined {
		return Cursor{}, false, nil
	}

	if len(fs.rows) > 1 {
		slices.SortFunc(fs.rows, fs.compareRows)
		if fs.declined {
			return Cursor{}, false, nil
		}
	}

	// Probe B in ORDER BY order in chunks up to limit, stopping as soon as
	// limit matching rows are emitted.
	bBatch.BeginPrimaryBatch()
	defer bBatch.EndPrimaryBatch()

	bArity := matchB.arity
	bCols := len(plan.bProjKeys)
	bFast := plan.bFastPreds[:plan.bFastPredCount]
	numOut := len(outSpecs)

	// Prepare Result upfront with capacity limit; trim to emitted after loop.
	s.prepareRouterResult(&e.Result, min(limitVal, len(fs.rows)))
	emitted := 0
	for start := 0; start < len(fs.rows) && emitted < limitVal; {
		need := limitVal - emitted
		end := min(len(fs.rows), start+need)
		batchN := end - start

		if cap(fs.bKeys) < batchN*bArity {
			fs.bKeys = make([]JoinKeyValue, batchN*bArity)
		} else {
			fs.bKeys = fs.bKeys[:batchN*bArity]
		}
		if cap(fs.bVals) < batchN*bCols {
			fs.bVals = make([]JoinProjectedValue, batchN*bCols)
		} else {
			fs.bVals = fs.bVals[:batchN*bCols]
		}
		if cap(fs.bFound) < batchN {
			fs.bFound = make([]bool, batchN)
		} else {
			fs.bFound = fs.bFound[:batchN]
		}

		for bi := 0; bi < batchN; bi++ {
			row := &fs.rows[start+bi]
			keyBase := bi * bArity
			skip := false
			for c := range bArity {
				spec := plan.bKeySpecs[c]
				if spec.kind == leftPKKeyConst {
					fs.bKeys[keyBase+c] = fs.consts[spec.idx]
					continue
				}
				av := fs.aVals[row.aOff+spec.idx]
				switch av.Kind {
				case storeio.CompactPointInt64:
					fs.bKeys[keyBase+c] = JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: av.IntVal}
				case storeio.CompactPointBool:
					fs.bKeys[keyBase+c] = JoinKeyValue{Kind: TypeBool, Bool: av.BoolVal}
				case storeio.CompactPointString:
					off := int(av.IntVal >> 24)
					ln := int(av.IntVal & ((1 << 24) - 1))
					fs.bKeys[keyBase+c] = JoinKeyValue{Kind: TypeString, String: byteview.String(fs.aText[off : off+ln])}
				default:
					skip = true
					break
				}
			}
			if skip {
				clearExecBorrowedViews(e)
				return Cursor{}, false, nil
			}
		}

		projected, pErr := bBatch.ProbePrimaryProjectedMany(fs.bKeys, plan.bProjKeys, fs.bVals, fs.bFound)
		if pErr != nil {
			clearExecBorrowedViews(e)
			return Cursor{}, false, pErr
		}
		if !projected {
			clearExecBorrowedViews(e)
			return Cursor{}, false, nil
		}
		fs.probes += uint64(batchN)

		for bi := 0; bi < batchN && emitted < limitVal; bi++ {
			if !fs.bFound[bi] {
				continue
			}
			bBase := bi * bCols
			keepB := true
			for _, fp := range bFast {
				v := fs.bVals[bBase+fp.colIdx]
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
					clearExecBorrowedViews(e)
					return Cursor{}, false, nil
				}
				if !keepB {
					break
				}
			}
			if !keepB {
				continue
			}

			row := &fs.rows[start+bi]
			for ci := 0; ci < numOut; ci++ {
				spec := outSpecs[ci]
				var cell Cell
				switch spec.kind {
				case inner2PKOutConst:
					kv := fs.consts[spec.idx]
					switch kv.Kind {
					case TypeNumber:
						cell = routerIntCell(uint64(kv.Int64))
					case TypeBool:
						cell = Cell{kind: TypeBool, raw: falseBytes}
						if kv.Bool {
							cell = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
						}
					case TypeString:
						if isSimpleJSONText([]byte(kv.String)) {
							raw := appendQuotedSimple(&e.Result.fileData, kv.String)
							cell = Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
						} else {
							raw := e.Result.fileData.appendJSONString(kv.String)
							cell = Cell{kind: TypeString, raw: raw, text: byteview.String(e.Result.fileData.appendBytes([]byte(kv.String)))}
						}
					default:
						cell = Cell{kind: TypeNull, raw: nullBytes}
					}
				case inner2PKOutA:
					av := fs.aVals[row.aOff+spec.idx]
					switch av.Kind {
					case storeio.CompactPointInt64:
						cell = routerIntCell(uint64(av.IntVal))
					case storeio.CompactPointBool:
						cell = Cell{kind: TypeBool, raw: falseBytes}
						if av.BoolVal {
							cell = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
						}
					case storeio.CompactPointString:
						off := int(av.IntVal >> 24)
						ln := int(av.IntVal & ((1 << 24) - 1))
						txt := byteview.String(fs.aText[off : off+ln])
						raw := appendQuotedSimple(&e.Result.fileData, txt)
						cell = Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
					default:
						cell = Cell{kind: TypeNull, raw: nullBytes}
					}
				case inner2PKOutB:
					bv := fs.bVals[bBase+spec.idx]
					if bv.Missing || bv.Kind == TypeNull {
						cell = Cell{kind: TypeNull, raw: nullBytes}
					} else {
						switch bv.Kind {
						case TypeNumber:
							cell = routerIntCell(uint64(bv.Int64))
						case TypeBool:
							cell = Cell{kind: TypeBool, raw: falseBytes}
							if bv.Bool {
								cell = Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
							}
						case TypeString:
							if !isSimpleJSONText(bv.Text) {
								clearExecBorrowedViews(e)
								return Cursor{}, false, nil
							}
							txt := byteview.String(bv.Text)
							raw := appendQuotedSimple(&e.Result.fileData, txt)
							cell = Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
						default:
							clearExecBorrowedViews(e)
							return Cursor{}, false, nil
						}
					}
				}
				e.Result.Columns[ci].Cells[emitted] = cell
			}
			emitted++
		}
		start = end
	}

	for ci := 0; ci < numOut; ci++ {
		e.Result.Columns[ci].Cells = e.Result.Columns[ci].Cells[:emitted]
	}
	e.Result.RowCount = emitted
	j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
	j.lastProbes[0] = fs.probes
	j.lastPairs[0] = uint64(emitted)
	e.Stats.Workers = 1
	e.Stats.ProjectedRows = uint64(emitted)
	return s.routerCursor(&e.Result, emitted), true, nil
}
