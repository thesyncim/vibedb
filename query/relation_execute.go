package query

import (
	"fmt"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibejson"
)

// runRelationInto executes the existing immutable plan over a columnar
// relation spool. The dispatch is outside every row loop: ordinary Segment,
// heap, and durable executions never inspect relation state, while relation
// roots are lent directly to the mature predicate/reduction kernels without a
// JSON object encode, parse, or scalar reclassification pass.
func (p *plan) runRelationInto(
	dst *Result,
	spool *relationSpool,
	w *Workspace,
) (err error) {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		return prepareResult(dst, p, 0)
	}
	if spool.pairs.kept {
		// A join's rows count towards JoinPairBytes, column by column as they
		// are read. The selection comes on top.
		if err := spool.admitPairs(int64(unsafe.Sizeof(int(0))), w); err != nil {
			return err
		}
	} else {
		if err := w.activeHeapWorkBudget().admitPlanner(
			p, spool.rows, heapWorkSegment, false, 0,
		); err != nil {
			return err
		}
		if err := w.activeHeapWorkBudget().admitRows(
			p, spool.rows, heapWorkSegment, 1,
		); err != nil {
			return err
		}
	}

	w.candidateUsed = 0
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.groupKey = w.groupKey[:0]
	w.groupOrder = w.groupOrder[:0]
	w.interner.Reset()

	ctx := &w.ctx
	ctx.s = nil
	ctx.rows = spool.rows
	// Root columns below alias spool storage. Unbind only those slice headers
	// before returning so the next generic Workspace cleanup cannot clear the
	// statement-owned relation. Nested-path columns remain Workspace-owned and
	// retain their warmed capacity.
	defer func() {
		p.unbindRelationRoots(ctx)
		if err != nil {
			// Group/order/result-budget failures may happen after scalar views
			// have reached retained Workspace structures. Clear those borrows
			// before a Statement resets or reuses its spool.
			w.clearBorrowedViews()
		}
	}()

	if err := ctx.extractRelationValues(
		p, spool, p.filterCols, &w.text, w,
	); err != nil {
		return err
	}
	selected, err := p.selectRows(ctx, nil, false, w)
	if err != nil {
		return err
	}
	if err := ctx.extractRelationValues(
		p, spool, p.lateCols, &w.lateText, w,
	); err != nil {
		return err
	}
	if err := ctx.extractRelationNums(p, spool, w); err != nil {
		return err
	}
	return p.emit(dst, ctx, selected, w)
}

type relationColMeta struct {
	col     int
	ordinal int
	root    bool
	suffix  vibejson.CompiledPointer
	flatKey string
	isFlat  bool
	grouped bool
}

const relationFlatGroupMaxCols = 8

func (ctx *execCtx) extractRelationValues(
	p *plan,
	spool *relationSpool,
	cols []int,
	text *[]byte,
	w *Workspace,
) error {
	w.raws = resize(w.raws, len(p.valuePaths))
	ctx.values = resize(ctx.values, len(p.valuePaths))
	if len(cols) == 0 {
		return nil
	}

	var metaBuf [16]relationColMeta
	var metas []relationColMeta
	if len(cols) <= len(metaBuf) {
		metas = metaBuf[:len(cols)]
	} else {
		metas = make([]relationColMeta, len(cols))
	}
	for at, column := range cols {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return err
		}
		ctx.invalidateDenseCol(column)
		ordinal, root, suffix, err := relationPath(p.valuePaths[column], spool)
		if err != nil {
			return err
		}
		m := relationColMeta{
			col:     column,
			ordinal: ordinal,
			root:    root,
			suffix:  suffix,
		}
		if !root && len(suffix.Tokens) == 1 {
			m.flatKey = suffix.Tokens[0].Text
			m.isFlat = true
		}
		metas[at] = m
	}

	// Single-pass grouped extraction for >= 2 flat keys sharing the same
	// relation ordinal: parses each row's JSON object once instead of K times.
	var grpIdxBuf [relationFlatGroupMaxCols]int
	var grpKeyBuf [relationFlatGroupMaxCols]string
	var grpDstBuf [relationFlatGroupMaxCols][]vibejson.RawValue
	for i := range metas {
		m := &metas[i]
		if m.root || !m.isFlat || m.grouped {
			continue
		}
		gLen := 0
		for j := i; j < len(metas) && gLen < relationFlatGroupMaxCols; j++ {
			mj := &metas[j]
			if mj.root || !mj.isFlat || mj.grouped || mj.ordinal != m.ordinal {
				continue
			}
			grpIdxBuf[gLen] = j
			grpKeyBuf[gLen] = mj.flatKey
			gLen++
		}
		if gLen < 2 {
			continue
		}
		perCol := int64(unsafe.Sizeof(vibejson.RawValue{}) + unsafe.Sizeof(scalar{}))
		for g := range gLen {
			if err := spool.admitPairs(perCol, w); err != nil {
				return err
			}
			col := metas[grpIdxBuf[g]].col
			grpDstBuf[g] = resize(w.raws[col][:0], spool.rows)
			metas[grpIdxBuf[g]].grouped = true
		}
		if err := extractRelationFlatGroup(
			spool, m.ordinal, grpKeyBuf[:gLen], grpDstBuf[:gLen], metas, grpIdxBuf[:gLen], w.cancel,
		); err != nil {
			return err
		}
		for g := range gLen {
			w.raws[metas[grpIdxBuf[g]].col] = grpDstBuf[g]
		}
	}

	textNeed := 0
	for i := range metas {
		m := &metas[i]
		if err := cancellationCheckpoint(w.cancel, i); err != nil {
			return err
		}
		column := m.col
		if m.root {
			var err error
			if ctx.values[column], err = spool.columnInto(ctx.values[column], m.ordinal, w); err != nil {
				return err
			}
			continue
		}
		if !m.grouped {
			if err := spool.admitPairs(int64(unsafe.Sizeof(vibejson.RawValue{})+unsafe.Sizeof(scalar{})), w); err != nil {
				return err
			}
			raws, err := appendRelationPathColumn(
				w.raws[column][:0], spool, m.ordinal, m.suffix, w.cancel,
			)
			if err != nil {
				return err
			}
			w.raws[column] = raws
		}
		escaped, err := escapedTextBytesCancelable(w.raws[column], w.cancel)
		if err != nil {
			return err
		}
		if escaped > int(^uint(0)>>1)-textNeed {
			return fmt.Errorf("query: relation decoded-text size overflows int")
		}
		textNeed += escaped
	}

	if err := w.joinPairBudget.admitText(textNeed); err != nil {
		return err
	}
	if err := w.admitDecodedText(textNeed); err != nil {
		return err
	}
	if cap(*text) < textNeed {
		*text = make([]byte, 0, growCap(cap(*text), textNeed))
	}
	for i := range metas {
		m := &metas[i]
		if err := cancellationCheckpoint(w.cancel, i); err != nil {
			return err
		}
		if m.root {
			continue
		}
		column := m.col
		raws := w.raws[column]
		values := resize(ctx.values[column], len(raws))
		for row, raw := range raws {
			if err := cancellationCheckpoint(w.cancel, row); err != nil {
				return err
			}
			values[row] = classifyRawInto(raw, text)
		}
		ctx.values[column] = values
	}
	return w.checkCanceled()
}

func (ctx *execCtx) extractRelationNums(
	p *plan,
	spool *relationSpool,
	w *Workspace,
) error {
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for column, path := range p.numPaths {
		if err := cancellationCheckpoint(w.cancel, column); err != nil {
			return err
		}
		ordinal, root, suffix, err := relationPath(path, spool)
		if err != nil {
			return err
		}
		if root {
			if ctx.nums[column].vals, err = spool.columnInto(ctx.nums[column].vals, ordinal, w); err != nil {
				return err
			}
			ctx.nums[column].denseInt = false
			continue
		}
		if err := spool.admitPairs(int64(unsafe.Sizeof(vibejson.RawValue{})+unsafe.Sizeof(scalar{})), w); err != nil {
			return err
		}
		raws, err := appendRelationPathColumn(
			w.numRaws[:0], spool, ordinal, suffix, w.cancel,
		)
		if err != nil {
			return err
		}
		w.numRaws = raws
		ctx.nums[column], err = numericRawsCancelable(
			ctx.nums[column], raws, w.cancel,
		)
		if err != nil {
			return err
		}
	}
	return w.checkCanceled()
}

func relationPath(
	path compiledPath,
	spool *relationSpool,
) (ordinal int, root bool, suffix vibejson.CompiledPointer, err error) {
	tokens := path.pointer.Tokens
	if len(tokens) == 0 {
		return 0, false, vibejson.CompiledPointer{}, fmt.Errorf(
			"query: relation path %q does not name an output ordinal", path.spec,
		)
	}
	ordinal, err = strconv.Atoi(tokens[0].Text)
	if err != nil || ordinal < 0 || ordinal >= len(spool.columns) {
		return 0, false, vibejson.CompiledPointer{}, fmt.Errorf(
			"query: relation path %q names invalid output ordinal %q",
			path.spec, tokens[0].Text,
		)
	}
	if len(tokens) == 1 {
		return ordinal, true, vibejson.CompiledPointer{}, nil
	}
	return ordinal, false, vibejson.CompiledPointer{
		Tokens: tokens[1:],
	}, nil
}

type relationRawCacheEntry struct {
	at    int
	val   vibejson.RawValue
	valid bool
}

type relationGroupCacheEntry struct {
	at    int
	vals  [relationFlatGroupMaxCols]vibejson.RawValue
	valid bool
}

// extractRelationFlatGroup extracts gLen single-token object fields from the
// same relation ordinal in one JSON pass per unique row, with a stack-allocated
// 64-entry direct-mapped cache when join indirection (rows != nil) repeats
// dimension/build row indices. Falls back cleanly to vibejson GetRawTrusted on
// escaped keys, non-object values, or unexpected syntax.
func extractRelationFlatGroup(
	spool *relationSpool,
	ordinal int,
	keys []string,
	dsts [][]vibejson.RawValue,
	metas []relationColMeta,
	grpIdx []int,
	cancel *CancelFlag,
) error {
	values, owner, rows := spool.input(ordinal)
	kCount := len(keys)
	var outBuf [relationFlatGroupMaxCols]vibejson.RawValue
	var cache [64]relationGroupCacheEntry
	useCache := rows != nil
	for row := range spool.rows {
		if cancel != nil && row&1023 == 0 {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
		}
		at := row
		if rows != nil {
			if at = int(rows[row]); at < 0 {
				nv := vibejson.RawValue{Src: nullBytes}
				for g := range kCount {
					dsts[g][row] = nv
				}
				continue
			}
		}
		if useCache {
			slot := &cache[at&63]
			if slot.valid && slot.at == at {
				for g := range kCount {
					dsts[g][row] = slot.vals[g]
				}
				continue
			}
		}
		value := values[at]
		kind := value.kind()
		raw := owner.rawOf(value)
		if kind == kindNull {
			var nv vibejson.RawValue
			if len(raw) != 0 {
				nv = vibejson.RawValue{Src: raw}
			}
			for g := range kCount {
				dsts[g][row] = nv
			}
			if useCache {
				slot := &cache[at&63]
				slot.at = at
				slot.valid = true
				for g := range kCount {
					slot.vals[g] = nv
				}
			}
			continue
		}
		out := outBuf[:kCount]
		if !flatScanMultiKeys(raw, keys, out) {
			for g := range kCount {
				resolved, ok, err := metas[grpIdx[g]].suffix.GetRawTrusted(raw)
				if err != nil {
					return err
				}
				if !ok {
					out[g] = vibejson.RawValue{}
				} else {
					out[g] = resolved
				}
			}
		}
		for g := range kCount {
			dsts[g][row] = out[g]
		}
		if useCache {
			slot := &cache[at&63]
			slot.at = at
			slot.valid = true
			for g := range kCount {
				slot.vals[g] = out[g]
			}
		}
	}
	return cancellationError(cancel)
}

func appendRelationPathColumn(
	dst []vibejson.RawValue,
	spool *relationSpool,
	ordinal int,
	pointer vibejson.CompiledPointer,
	cancel *CancelFlag,
) ([]vibejson.RawValue, error) {
	values, owner, rows := spool.input(ordinal)
	dst = resize(dst, spool.rows)
	flatKey := ""
	useFlat := len(pointer.Tokens) == 1
	if useFlat {
		flatKey = pointer.Tokens[0].Text
	}
	var cache [256]relationRawCacheEntry
	useCache := rows != nil
	for row := range dst {
		if cancel != nil && row&1023 == 0 {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return dst[:row], err
			}
		}
		at := row
		if rows != nil {
			if at = int(rows[row]); at < 0 {
				dst[row] = vibejson.RawValue{Src: nullBytes}
				continue
			}
		}
		if useCache {
			slot := &cache[at&255]
			if slot.valid && slot.at == at {
				dst[row] = slot.val
				continue
			}
		}
		value := values[at]
		kind := value.kind()
		raw := owner.rawOf(value)
		if kind == kindNull {
			var nv vibejson.RawValue
			if len(raw) != 0 {
				// SQL outer extension is an explicit NULL. Propagate it
				// through every suffix instead of turning null.field into a
				// document-missing value.
				nv = vibejson.RawValue{Src: raw}
			}
			dst[row] = nv
			if useCache {
				cache[at&255] = relationRawCacheEntry{at: at, val: nv, valid: true}
			}
			continue
		}
		if useFlat {
			if resolved, found, ok := flatScanSingleKey(raw, flatKey); ok {
				if !found {
					resolved = vibejson.RawValue{}
				}
				dst[row] = resolved
				if useCache {
					cache[at&255] = relationRawCacheEntry{at: at, val: resolved, valid: true}
				}
				continue
			}
		}
		resolved, ok, err := pointer.GetRawTrusted(raw)
		if err != nil {
			return dst[:row], err
		}
		if !ok {
			resolved = vibejson.RawValue{}
		}
		dst[row] = resolved
		if useCache {
			cache[at&255] = relationRawCacheEntry{at: at, val: resolved, valid: true}
		}
	}
	return dst, cancellationError(cancel)
}

func skipFlatWS(raw []byte, i int) int {
	for i < len(raw) {
		switch raw[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func skipFlatString(raw []byte, i int) (end int, escaped bool, ok bool) {
	// raw[i] must be '"'.
	i++
	for i < len(raw) {
		c := raw[i]
		if c == '"' {
			return i + 1, escaped, true
		}
		if c == '\\' {
			escaped = true
			i += 2
			continue
		}
		if c < 0x20 {
			return 0, false, false
		}
		i++
	}
	return 0, false, false
}

func skipFlatValue(raw []byte, i int) (end int, ok bool) {
	if i >= len(raw) {
		return 0, false
	}
	c := raw[i]
	switch c {
	case '"':
		end, _, ok = skipFlatString(raw, i)
		return end, ok
	case '{', '[':
		depth := 1
		i++
		for i < len(raw) {
			b := raw[i]
			switch b {
			case '"':
				i, _, ok = skipFlatString(raw, i)
				if !ok {
					return 0, false
				}
				continue
			case '{', '[':
				depth++
				if depth > 128 {
					return 0, false
				}
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return 0, false
	case ',', '}', ']', ':':
		return 0, false
	default:
		for i < len(raw) {
			b := raw[i]
			if b == ',' || b == '}' || b == ']' || b == ' ' || b == '\t' || b == '\n' || b == '\r' {
				return i, true
			}
			i++
		}
		return i, true
	}
}

// flatScanSingleKey extracts a top-level object member without allocating or
// constructing a generic JSON pointer seeker. Escaped keys, non-objects, deep
// nesting, or malformed syntax return ok=false so callers fall back to
// vibejson.CompiledPointer.GetRawTrusted. Duplicate keys obey last-wins.
func flatScanSingleKey(raw []byte, key string) (val vibejson.RawValue, found bool, ok bool) {
	i := skipFlatWS(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return vibejson.RawValue{}, false, false
	}
	i = skipFlatWS(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		return vibejson.RawValue{}, false, true
	}
	for i < len(raw) {
		if raw[i] != '"' {
			return vibejson.RawValue{}, false, false
		}
		kStart := i + 1
		kEnd, escaped, strOK := skipFlatString(raw, i)
		if !strOK || escaped {
			return vibejson.RawValue{}, false, false
		}
		kBytes := raw[kStart : kEnd-1]
		i = skipFlatWS(raw, kEnd)
		if i >= len(raw) || raw[i] != ':' {
			return vibejson.RawValue{}, false, false
		}
		vStart := skipFlatWS(raw, i+1)
		vEnd, valOK := skipFlatValue(raw, vStart)
		if !valOK {
			return vibejson.RawValue{}, false, false
		}
		if len(kBytes) == len(key) && string(kBytes) == key {
			val = vibejson.RawValue{Src: raw[vStart:vEnd]}
			found = true
		}
		i = skipFlatWS(raw, vEnd)
		if i >= len(raw) {
			return vibejson.RawValue{}, false, false
		}
		if raw[i] == ',' {
			i = skipFlatWS(raw, i+1)
			continue
		}
		if raw[i] == '}' {
			return val, found, true
		}
		return vibejson.RawValue{}, false, false
	}
	return vibejson.RawValue{}, false, false
}

// flatScanMultiKeys extracts multiple top-level object members in a single
// linear pass. Duplicate keys obey last-wins; escaped keys or non-objects
// return false for exact fallback to vibejson.CompiledPointer.GetRawTrusted.
func flatScanMultiKeys(raw []byte, keys []string, out []vibejson.RawValue) bool {
	clear(out)
	i := skipFlatWS(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return false
	}
	i = skipFlatWS(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		return true
	}
	for i < len(raw) {
		if raw[i] != '"' {
			return false
		}
		kStart := i + 1
		kEnd, escaped, strOK := skipFlatString(raw, i)
		if !strOK || escaped {
			return false
		}
		kBytes := raw[kStart : kEnd-1]
		i = skipFlatWS(raw, kEnd)
		if i >= len(raw) || raw[i] != ':' {
			return false
		}
		vStart := skipFlatWS(raw, i+1)
		vEnd, valOK := skipFlatValue(raw, vStart)
		if !valOK {
			return false
		}
		for s, key := range keys {
			if len(kBytes) == len(key) && string(kBytes) == key {
				out[s] = vibejson.RawValue{Src: raw[vStart:vEnd]}
			}
		}
		i = skipFlatWS(raw, vEnd)
		if i >= len(raw) {
			return false
		}
		if raw[i] == ',' {
			i = skipFlatWS(raw, i+1)
			continue
		}
		if raw[i] == '}' {
			return true
		}
		return false
	}
	return false
}

func (p *plan) unbindRelationRoots(ctx *execCtx) {
	for column, path := range p.valuePaths {
		if len(path.pointer.Tokens) == 1 && column < len(ctx.values) {
			clear(ctx.values[column])
			ctx.values[column] = ctx.values[column][:0]
		}
	}
	for column, path := range p.numPaths {
		if len(path.pointer.Tokens) == 1 && column < len(ctx.nums) {
			clear(ctx.nums[column].vals)
			ctx.nums[column].vals = ctx.nums[column].vals[:0]
			ctx.nums[column].denseInt = false
		}
	}
}
