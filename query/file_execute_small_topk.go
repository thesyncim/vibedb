package query

import (
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	colIdx   int // index into vals[] (s.maskValColMap[pred.col])
	firstKid int // for And/Or
	kidCount int // for And/Or
	ival     int64
	sval     string
	needle   vibejson.Index
	flatKey  string // fast single-pair flat object containment (when hasFlat)
	flatVal  string
	op       topKPredOp
	cmpOp    Op
	bval     bool
	hasFlat  bool
	flatStr  bool // true when flatVal is an unescaped string body (without quotes)
}

func isTopKJSONWS(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func skipTopKJSONWS(raw []byte, i int) int {
	for i < len(raw) && isTopKJSONWS(raw[i]) {
		i++
	}
	return i
}

func skipTopKJSONValue(raw []byte, i int) (int, bool) {
	n := len(raw)
	switch raw[i] {
	case '"':
		i++
		for i < n && raw[i] != '"' {
			if raw[i] == '\\' {
				if i+1 >= n {
					return 0, false
				}
				i += 2
				continue
			}
			i++
		}
		if i >= n {
			return 0, false
		}
		return i + 1, true
	case '{', '[':
		depth := 1
		i++
		for i < n && depth > 0 {
			switch raw[i] {
			case '"':
				i++
				for i < n && raw[i] != '"' {
					if raw[i] == '\\' {
						if i+1 >= n {
							return 0, false
						}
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
			return 0, false
		}
		return i, true
	default:
		for i < n && raw[i] != ',' && raw[i] != '}' && raw[i] > ' ' {
			i++
		}
		return i, true
	}
}

// extractTopKFlatSinglePair detects a flat JSON object needle with exactly one
// member whose key is an unescaped string and whose value is either an
// unescaped string, bool, or null. Returns hasFlat=false for everything else.
func extractTopKFlatSinglePair(needle vibejson.Index) (key, val string, isStr, ok bool) {
	raw := needle.Root().Raw().Bytes()
	n := len(raw)
	i := skipTopKJSONWS(raw, 0)
	if i >= n || raw[i] != '{' {
		return "", "", false, false
	}
	i = skipTopKJSONWS(raw, i+1)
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
	i = skipTopKJSONWS(raw, i+1)
	if i >= n || raw[i] != ':' {
		return "", "", false, false
	}
	i = skipTopKJSONWS(raw, i+1)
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
	i = skipTopKJSONWS(raw, i)
	if i >= n || raw[i] != '}' {
		return "", "", false, false
	}
	i = skipTopKJSONWS(raw, i+1)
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
	i := skipTopKJSONWS(raw, 0)
	if i >= n || raw[i] != '{' {
		return false, false
	}
	i++
	seen := false
	for {
		i = skipTopKJSONWS(raw, i)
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
		i = skipTopKJSONWS(raw, i+1)
		if i >= n || raw[i] != ':' {
			return false, false
		}
		i = skipTopKJSONWS(raw, i+1)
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
			} else if raw[i] == 't' || raw[i] == 'f' || raw[i] == 'n' {
				vStart := i
				for i < n && raw[i] >= 'a' && raw[i] <= 'z' {
					i++
				}
				matched = byteview.String(raw[vStart:i]) == val
			} else {
				var vok bool
				i, vok = skipTopKJSONValue(raw, i)
				if !vok {
					return false, false
				}
				matched = false
			}
		} else {
			var vok bool
			i, vok = skipTopKJSONValue(raw, i)
			if !vok {
				return false, false
			}
		}
		i = skipTopKJSONWS(raw, i)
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
		if sp, ok := p.where.findRangeBoundsNoAlloc(indexes[bestIdxPos].Columns[bestPrefixLen], p.valuePaths, &e.Workspace); ok {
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
			needRaw := p.where.needsRaw(i)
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
					p.where.topKPathHasStringCmp(p.valuePaths, "/"+kname) {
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
		if err := e.Result.prepare(p, p.limit); err != nil {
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
			e.clearBorrowedViews()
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
		if err := e.Result.prepare(p, outRows); err != nil {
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
	return e.Result, stats, true, s.work.cancel.err()
}

func (s *fileSmallScan) onOrderedTopKRowDirect(key []byte, vals []storeio.CompactPointValue) (bool, error) {
	if err := s.work.cancel.err(); err != nil {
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
