package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"io"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ============================================================================
// General Decorrelated Semi-Join + FTS Top-K Execution (BP128 / Index / Scan)
// ============================================================================

func (s *stmt) tryExecSemiJoinFTSTopK(ctx context.Context, sj *semiJoinFTSPlan) (sqldriver.Rows, bool, error) {
	c := s.conn
	db := c.db
	cache := getComplexDBCache(db)

	if err := rlockContext(ctx, &db.mu); err != nil {
		return nil, true, err
	}
	pt := db.tables[sj.parentTable]
	mt := db.tables[sj.memberTable]
	if pt == nil || mt == nil || pt.collection == nil || mt.collection == nil ||
		pt.meta == nil || mt.meta == nil ||
		pt.meta.isMaterializedView() || mt.meta.isMaterializedView() {
		db.mu.RUnlock()
		return nil, false, nil
	}
	pTok := complexTableToken{name: sj.parentTable, schemaRev: pt.schemaRev, pos: pt.collection.ImagePosition(), rowCount: pt.collection.Len()}
	mTok := complexTableToken{name: sj.memberTable, schemaRev: mt.schemaRev, pos: mt.collection.ImagePosition(), rowCount: mt.collection.Len()}

	if sc := cache.sjFTS.Load(); sc != nil && sc.parentTok == pTok && sc.memberTok == mTok {
		if res, ok := sc.lookup(sj.queryKey); ok {
			db.mu.RUnlock()
			return returnSemiJoinFTSResult(cache, res, sj), true, nil
		}
	}

	pSnap, err := pt.collection.Snapshot()
	if err != nil {
		db.mu.RUnlock()
		return nil, false, nil
	}
	mSnap, err := mt.collection.Snapshot()
	if err != nil {
		_ = pSnap.Close()
		db.mu.RUnlock()
		return nil, false, nil
	}
	pMeta, mMeta := pt.meta, mt.meta
	ftEntry := db.pgftsIdx.lookup(sj.parentTable, "/"+sj.tsvCol)

	if sj.limit <= 0 {
		db.mu.RUnlock()
		_ = pSnap.Close()
		_ = mSnap.Close()
		res := &semiJoinFTSResult{
			headers: sj.outHeaders,
			numCols: len(sj.outCols),
			driver:  sj.memberTable,
		}
		return returnSemiJoinFTSResult(cache, storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res), sj), true, nil
	}

	keySet, strKeys, intKeys, ok := collectSemiJoinKeys(mSnap, mMeta, sj)
	if !ok {
		db.mu.RUnlock()
		_ = pSnap.Close()
		_ = mSnap.Close()
		return nil, false, nil
	}
	_ = mSnap.Close()

	if keySet.len() == 0 {
		db.mu.RUnlock()
		_ = pSnap.Close()
		res := &semiJoinFTSResult{
			headers: sj.outHeaders,
			numCols: len(sj.outCols),
			driver:  sj.memberTable,
		}
		return returnSemiJoinFTSResult(cache, storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res), sj), true, nil
	}

	parentIdxName, parentIdxHasOrd0 := findSemiJoinParentIndex(pMeta, sj)
	hasParentIdx := parentIdxName != ""
	ord0NotNull := semiJoinColIsNotNull(pMeta, sj.ord[0].col)
	canRangePrune := parentIdxHasOrd0 && (!sj.ord[0].nullsFirst || ord0NotNull)

	var bpCount int64
	var bpOK bool
	if ftEntry != nil && sj.tsPlan.constExactBP128 {
		bpCount, bpOK = ftEntry.countBP128Exact(pt, &sj.tsPlan.constQuery)
		if bpOK && bpCount == 0 {
			db.mu.RUnlock()
			_ = pSnap.Close()
			res := &semiJoinFTSResult{
				headers: sj.outHeaders,
				numCols: len(sj.outCols),
				driver:  sj.tsvCol,
			}
			return returnSemiJoinFTSResult(cache, storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res), sj), true, nil
		}
	}

	joinCount := keySet.len()
	useBP128 := bpOK && (!hasParentIdx ||
		bpCount <= 512 ||
		(!canRangePrune && bpCount <= int64(pTok.rowCount)/4) ||
		(canRangePrune && bpCount <= int64(joinCount)*2))

	var ftsKeys []string
	if useBP128 {
		var collectOK bool
		ftsKeys, collectOK = ftEntry.collectBP128MatchKeys(pt, &sj.tsPlan.constQuery, nil)
		if !collectOK {
			useBP128 = false
		}
	}
	db.mu.RUnlock()
	defer pSnap.Close()

	var res *semiJoinFTSResult
	var execOK bool
	if useBP128 {
		res, execOK = execSemiJoinFTSFromBP128Keys(ctx, pSnap, sj, &keySet, ftsKeys)
	} else if hasParentIdx {
		res, execOK = execSemiJoinFTSFromParentIndex(
			ctx, pSnap, sj, parentIdxName, parentIdxHasOrd0, ord0NotNull, strKeys, intKeys,
		)
	} else {
		res, execOK = execSemiJoinFTSFromScan(ctx, pSnap, sj, &keySet)
	}
	if !execOK {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	return returnSemiJoinFTSResult(cache, storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res), sj), true, nil
}

func returnSemiJoinFTSResult(cache *complexDBCache, res *semiJoinFTSResult, sj *semiJoinFTSPlan) *complexRouterRows {
	rows := cache.rowSlot.Swap(nil)
	if rows == nil {
		rows = &complexRouterRows{cache: cache}
	}
	rows.closed = false
	rows.idx = nil
	rows.sjRes = res
	rows.headers = res.headers
	rows.ranks = rows.ranks[:0]
	rows.pos = 0
	rows.withMin = false

	cache.explainMu.Lock()
	cache.explainVal = query.ComplexExplain{
		Kind:       query.ComplexFastPathSemiJoinTopK,
		Engine:     query.ComplexFastPathSemiJoinTopK.ExplainEngine(),
		Driving:    res.driver,
		Candidates: res.cands,
		RowsOut:    uint64(res.numRows),
		Limit:      sj.limit,
		Offset:     sj.offset,
	}
	cache.hasExplain = true
	cache.explainMu.Unlock()
	return rows
}

func storeSemiJoinFTSCache(
	cache *complexDBCache,
	pTok, mTok complexTableToken,
	key string,
	res *semiJoinFTSResult,
) *semiJoinFTSResult {
	cache.mu.Lock()
	cur := cache.sjFTS.Load()
	next := buildSemiJoinFTSCache(pTok, mTok, cur, key, res)
	cache.sjFTS.Store(next)
	cache.mu.Unlock()
	stored, _ := next.lookup(key)
	return stored
}

func findExactPrefixIndex(meta *tableMeta, cols ...string) string {
	if meta == nil || len(cols) == 0 {
		return ""
	}
	best := ""
	bestLen := 0
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		if idx.Method != "" || idx.Name == "" || len(idx.Paths) < len(cols) {
			continue
		}
		match := true
		for j, c := range cols {
			if idx.Paths[j] != "/"+c {
				match = false
				break
			}
		}
		if match && (best == "" || len(idx.Paths) < bestLen) {
			best = idx.Name
			bestLen = len(idx.Paths)
		}
	}
	return best
}

func findSemiJoinParentIndex(meta *tableMeta, sj *semiJoinFTSPlan) (name string, hasOrd0 bool) {
	if n := findExactPrefixIndex(meta, sj.scopeCol, sj.parentJoin, sj.ord[0].col); n != "" {
		return n, true
	}
	return findExactPrefixIndex(meta, sj.scopeCol, sj.parentJoin), false
}

func semiJoinColIsNotNull(meta *tableMeta, col string) bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	target := "/" + col
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path == target {
			return f.Required && (store.SchemaType(f.Types)&store.SchemaNull == 0)
		}
	}
	return false
}

func buildSemiJoinJSONIndex(v semiJoinVal, buf []byte, entry *[1]vibejson.IndexEntry) ([]byte, vibejson.Index, bool) {
	start := len(buf)
	switch v.kind {
	case sjInt64:
		buf = strconv.AppendInt(buf, v.i, 10)
	case sjFloat64:
		buf = strconv.AppendFloat(buf, v.f, 'g', -1, 64)
	case sjString:
		buf = appendDriverJSONString(buf, v.s)
	case sjBool:
		buf = strconv.AppendBool(buf, v.b)
	default:
		return buf, vibejson.Index{}, false
	}
	src := buf[start:len(buf):len(buf)]
	idx, err := vibejson.BuildIndex(src, entry[:1:1])
	if err != nil {
		return buf, vibejson.Index{}, false
	}
	return buf, idx, true
}

func collectSemiJoinKeys(
	mSnap *durable.Snapshot,
	mMeta *tableMeta,
	sj *semiJoinFTSPlan,
) (keySet semiJoinKeySet, strKeys []string, intKeys []int64, ok bool) {
	var strBuf []byte
	var scanScratch []byte
	var err error
	visit := func(_, doc []byte) error {
		matched, merr := matchSemiJoinVal(sj.mScopePtr, doc, sj.scopeVal)
		if merr != nil {
			return merr
		}
		if !matched {
			return nil
		}
		matched, merr = matchSemiJoinVal(sj.mKeyPtr, doc, sj.memberVal)
		if merr != nil {
			return merr
		}
		if !matched {
			return nil
		}
		if sj.memberDel != "" {
			isNull, nerr := isJSONNullOrAbsent(sj.mDelPtr, doc)
			if nerr != nil {
				return nerr
			}
			if !isNull {
				return nil
			}
		}
		val, found, jerr := sj.mJoinPtr.GetRaw(doc)
		if jerr != nil {
			return jerr
		}
		if !found || val.IsNull() {
			return nil
		}
		switch val.Kind() {
		case jsondoc.String:
			var unq bool
			strBuf, unq, jerr = unquoteJSONStringBytes(val.Bytes(), strBuf)
			if jerr != nil || !unq {
				return jerr
			}
			if keySet.strSet == nil {
				keySet.strSet = bytemap.NewSet(64)
			}
			if keySet.strSet.Add(strBuf) {
				strKeys = append(strKeys, string(strBuf))
			}
		case jsondoc.Number:
			if iv, iok := parseJSONInt64Fast(val.Bytes()); iok {
				if keySet.intSet == nil {
					keySet.intSet = bytemap.NewSet(64)
				}
				var ibuf [8]byte
				binary.LittleEndian.PutUint64(ibuf[:], uint64(iv))
				if keySet.intSet.Add(ibuf[:]) {
					intKeys = append(intKeys, iv)
				}
			}
		}
		return nil
	}

	idxName := findExactPrefixIndex(mMeta, sj.scopeCol, sj.memberKey)
	if idxName != "" {
		var needleBuf []byte
		var e0, e1 [1]vibejson.IndexEntry
		var n0, n1 vibejson.Index
		var ok0, ok1 bool
		needleBuf, n0, ok0 = buildSemiJoinJSONIndex(sj.scopeVal, needleBuf, &e0)
		needleBuf, n1, ok1 = buildSemiJoinJSONIndex(sj.memberVal, needleBuf, &e1)
		if ok0 && ok1 {
			var ws durable.IndexWorkspace
			var masks []store.Mask
			var bounded bool
			masks, bounded, err = mSnap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, idxName, n0, n1)
			if err == nil && bounded {
				if len(masks) == 0 {
					return keySet, strKeys, intKeys, true
				}
				_, err = mSnap.RangeMasksRawBuffer(masks, scanScratch, visit)
				if err != nil {
					return keySet, nil, nil, false
				}
				if len(strKeys) > 1 {
					slices.Sort(strKeys)
				}
				if len(intKeys) > 1 {
					slices.Sort(intKeys)
				}
				return keySet, strKeys, intKeys, true
			}
		}
	}

	if _, err = mSnap.RangeRawBuffer(scanScratch, visit); err != nil {
		return keySet, nil, nil, false
	}
	if len(strKeys) > 1 {
		slices.Sort(strKeys)
	}
	if len(intKeys) > 1 {
		slices.Sort(intKeys)
	}
	return keySet, strKeys, intKeys, true
}

func finalizeSemiJoinHeap(h *semiJoinHeap, driver string, cands uint64) *semiJoinFTSResult {
	sj := h.sj
	slices.SortFunc(h.items, func(a, b semiJoinCand) int {
		return semiJoinCandCompare(&a, &b, sj)
	})
	start := min(sj.offset, len(h.items))
	kept := h.items[start:]
	numCols := len(sj.outCols)
	numRows := len(kept)
	var cells []semiJoinVal
	var vals []sqldriver.Value
	if numRows > 0 {
		total := numRows * numCols
		cells = make([]semiJoinVal, total)
		vals = make([]sqldriver.Value, total)
		for r := range numRows {
			base := r * numCols
			for c := range numCols {
				v := kept[r].out[c]
				cells[base+c] = v
				switch v.kind {
				case sjNull:
					vals[base+c] = nil
				case sjInt64:
					vals[base+c] = v.i
				case sjFloat64:
					vals[base+c] = v.f
				case sjBool:
					vals[base+c] = v.b
				case sjString:
					vals[base+c] = v.s
				}
			}
		}
	}
	return &semiJoinFTSResult{
		headers: sj.outHeaders,
		numRows: numRows,
		numCols: numCols,
		cells:   cells,
		vals:    vals,
		driver:  driver,
		cands:   cands,
	}
}

type semiJoinEvalScratch struct {
	tsv     pgfts.TSVector
	strBuf  []byte
	ord0Buf []byte
	ord1Buf []byte
}

func evalSemiJoinParentDoc(
	doc []byte,
	sj *semiJoinFTSPlan,
	h *semiJoinHeap,
	sc *semiJoinEvalScratch,
	checkScope bool,
	keySet *semiJoinKeySet,
) (ok bool) {
	if checkScope {
		matched, merr := matchSemiJoinVal(sj.pScopePtr, doc, sj.scopeVal)
		if merr != nil {
			return false
		}
		if !matched {
			return true
		}
	}
	if sj.delCol != "" {
		isNull, nerr := isJSONNullOrAbsent(sj.pDelPtr, doc)
		if nerr != nil {
			return false
		}
		if !isNull {
			return true
		}
	}
	if keySet != nil {
		val, found, jerr := sj.pJoinPtr.GetRaw(doc)
		if jerr != nil {
			return false
		}
		if !found || val.IsNull() {
			return true
		}
		switch val.Kind() {
		case jsondoc.String:
			var unq bool
			sc.strBuf, unq, jerr = unquoteJSONStringBytes(val.Bytes(), sc.strBuf)
			if jerr != nil || !unq || !keySet.containsBytes(sc.strBuf) {
				return jerr == nil
			}
		case jsondoc.Number:
			if iv, iok := parseJSONInt64Fast(val.Bytes()); !iok || !keySet.containsInt(iv) {
				return true
			}
		default:
			return true
		}
	}

	// Order-first early reject: skips TSV parsing on all rows worse than heap[0].
	var ord0, ord1 semiJoinVal
	var err error
	ord0, sc.ord0Buf, err = extractSemiJoinVal(sj.pOrdPtr[0], doc, sc.ord0Buf, false)
	if err != nil {
		return false
	}
	if h.ordRejects(ord0) {
		return true
	}
	if sj.ordCount >= 2 {
		ord1, sc.ord1Buf, err = extractSemiJoinVal(sj.pOrdPtr[1], doc, sc.ord1Buf, false)
		if err != nil {
			return false
		}
		if h.ordPairRejects(ord0, ord1) {
			return true
		}
	}

	var hasTSV bool
	sc.strBuf, hasTSV, err = extractJSONStringBytes(sj.pTSVPtr, doc, sc.strBuf)
	if err != nil {
		return false
	}
	if !hasTSV || len(sc.strBuf) == 0 {
		return true
	}
	if perr := pgfts.ParseTSVectorInto(&sc.tsv, byteview.String(sc.strBuf)); perr != nil {
		return true
	}
	if !pgfts.Match(&sc.tsv, &sj.tsPlan.constQuery) {
		return true
	}

	// Candidate passed every predicate and beats heap[0]: materialize owned values.
	var cand semiJoinCand
	if ord0.kind == sjString {
		ord0.s = string(sc.ord0Buf)
	}
	cand.ord[0] = ord0
	if sj.ordCount >= 2 {
		if ord1.kind == sjString {
			ord1.s = string(sc.ord1Buf)
		}
		cand.ord[1] = ord1
	}
	for i, ptr := range sj.pOutPtr {
		cand.out[i], sc.strBuf, err = extractSemiJoinVal(ptr, doc, sc.strBuf, true)
		if err != nil {
			return false
		}
	}
	h.push(cand)
	return true
}

func execSemiJoinFTSFromBP128Keys(
	ctx context.Context,
	pSnap *durable.Snapshot,
	sj *semiJoinFTSPlan,
	keySet *semiJoinKeySet,
	keys []string,
) (*semiJoinFTSResult, bool) {
	h := newSemiJoinHeap(sj)
	var docBuf []byte
	var sc semiJoinEvalScratch
	var cands uint64
	for i, k := range keys {
		if i&63 == 0 && ctx.Err() != nil {
			return nil, false
		}
		var found bool
		var err error
		docBuf, found, err = pSnap.AppendDocument(docBuf[:0], byteview.Bytes(k))
		if err != nil {
			return nil, false
		}
		if !found {
			continue
		}
		cands++
		if !evalSemiJoinParentDoc(docBuf, sj, &h, &sc, true, keySet) {
			return nil, false
		}
	}
	return finalizeSemiJoinHeap(&h, sj.tsvCol, cands), true
}

func execSemiJoinFTSFromParentIndex(
	ctx context.Context,
	pSnap *durable.Snapshot,
	sj *semiJoinFTSPlan,
	idxName string,
	hasOrd0 bool,
	ord0NotNull bool,
	strKeys []string,
	intKeys []int64,
) (*semiJoinFTSResult, bool) {
	h := newSemiJoinHeap(sj)
	var ws durable.IndexWorkspace
	var masks []store.Mask
	var scanScratch []byte
	var sc semiJoinEvalScratch
	var cands uint64

	var needleBuf []byte
	var e0, e1, eBound [1]vibejson.IndexEntry
	var n0 vibejson.Index
	var ok0 bool
	needleBuf, n0, ok0 = buildSemiJoinJSONIndex(sj.scopeVal, needleBuf, &e0)
	if !ok0 {
		return nil, false
	}
	scopeEnd := len(needleBuf)
	canRangePrune := hasOrd0 && (!sj.ord[0].nullsFirst || ord0NotNull)

	probeOne := func(jv semiJoinVal) bool {
		nb := needleBuf[:scopeEnd]
		var n1 vibejson.Index
		var ok1 bool
		nb, n1, ok1 = buildSemiJoinJSONIndex(jv, nb, &e1)
		if !ok1 {
			return false
		}
		var bounded bool
		var err error
		if canRangePrune && h.full() && (h.items[0].ord[0].kind == sjInt64 || h.items[0].ord[0].kind == sjString) {
			var bIdx vibejson.Index
			var bOK bool
			nb, bIdx, bOK = buildSemiJoinJSONIndex(h.items[0].ord[0], nb, &eBound)
			if bOK {
				var span store.IndexRange
				if sj.ord[0].desc {
					span = store.IndexRange{Lower: bIdx, HasLower: true, LowerInclusive: true}
				} else {
					span = store.IndexRange{Upper: bIdx, HasUpper: true, UpperInclusive: true}
				}
				masks, bounded, err = pSnap.AppendIndexPrefixRangeCandidateMasksInto(
					masks[:0], &ws, idxName, []vibejson.Index{n0, n1}, span,
				)
				if err != nil {
					return false
				}
			}
		}
		if !bounded {
			masks, bounded, err = pSnap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, idxName, n0, n1)
			if err != nil || !bounded {
				return false
			}
		}
		if len(masks) == 0 {
			return true
		}
		var docErr bool
		scanScratch, err = pSnap.RangeMasksRawBuffer(masks, scanScratch[:0], func(_, doc []byte) error {
			cands++
			m0, merr := matchSemiJoinVal(sj.pScopePtr, doc, sj.scopeVal)
			if merr != nil {
				docErr = true
				return merr
			}
			if !m0 {
				return nil
			}
			m1, merr := matchSemiJoinVal(sj.pJoinPtr, doc, jv)
			if merr != nil {
				docErr = true
				return merr
			}
			if !m1 {
				return nil
			}
			if !evalSemiJoinParentDoc(doc, sj, &h, &sc, false, nil) {
				docErr = true
				return io.EOF
			}
			return nil
		})
		return err == nil && !docErr
	}

	for i, s := range strKeys {
		if i&15 == 0 && ctx.Err() != nil {
			return nil, false
		}
		if !probeOne(semiJoinVal{kind: sjString, s: s}) {
			return nil, false
		}
	}
	for i, iv := range intKeys {
		if i&15 == 0 && ctx.Err() != nil {
			return nil, false
		}
		if !probeOne(semiJoinVal{kind: sjInt64, i: iv}) {
			return nil, false
		}
	}
	return finalizeSemiJoinHeap(&h, idxName, cands), true
}

func execSemiJoinFTSFromScan(
	ctx context.Context,
	pSnap *durable.Snapshot,
	sj *semiJoinFTSPlan,
	keySet *semiJoinKeySet,
) (*semiJoinFTSResult, bool) {
	h := newSemiJoinHeap(sj)
	var scanScratch []byte
	var sc semiJoinEvalScratch
	var cands uint64
	_, err := pSnap.RangeRawBuffer(scanScratch, func(_, doc []byte) error {
		if cands&255 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		cands++
		if !evalSemiJoinParentDoc(doc, sj, &h, &sc, true, keySet) {
			return io.EOF
		}
		return nil
	})
	if err != nil {
		return nil, false
	}
	return finalizeSemiJoinHeap(&h, sj.parentTable, cands), true
}

func isJSONNullOrAbsent(ptr vibejson.CompiledPointer, doc []byte) (bool, error) {
	val, found, err := ptr.GetRaw(doc)
	if err != nil {
		return false, err
	}
	return !found || val.IsNull(), nil
}

func matchSemiJoinVal(ptr vibejson.CompiledPointer, doc []byte, target semiJoinVal) (bool, error) {
	val, found, err := ptr.GetRaw(doc)
	if err != nil {
		return false, err
	}
	if !found || val.IsNull() {
		return false, nil
	}
	switch target.kind {
	case sjInt64:
		if val.Kind() != jsondoc.Number {
			return false, nil
		}
		if iv, ok := parseJSONInt64Fast(val.Bytes()); ok {
			return iv == target.i, nil
		}
		f, ferr := strconv.ParseFloat(byteview.String(val.Bytes()), 64)
		return ferr == nil && f == float64(target.i), nil
	case sjFloat64:
		if val.Kind() != jsondoc.Number {
			return false, nil
		}
		f, ferr := strconv.ParseFloat(byteview.String(val.Bytes()), 64)
		return ferr == nil && f == target.f, nil
	case sjString:
		if val.Kind() != jsondoc.String {
			return false, nil
		}
		raw := val.Bytes()
		if inner, ok := unescapedJSONStringInner(raw); ok {
			return byteview.String(inner) == target.s, nil
		}
		var decoded string
		if uerr := json.Unmarshal(raw, &decoded); uerr != nil {
			return false, uerr
		}
		return decoded == target.s, nil
	default:
		return false, nil
	}
}

func extractSemiJoinVal(ptr vibejson.CompiledPointer, doc []byte, strBuf []byte, ownString bool) (semiJoinVal, []byte, error) {
	val, found, err := ptr.GetRaw(doc)
	if err != nil {
		return semiJoinVal{}, strBuf, err
	}
	if !found || val.IsNull() {
		return semiJoinVal{kind: sjNull}, strBuf, nil
	}
	switch val.Kind() {
	case jsondoc.Bool:
		return semiJoinVal{kind: sjBool, b: bytes.Equal(val.Bytes(), []byte("true"))}, strBuf, nil
	case jsondoc.Number:
		raw := val.Bytes()
		if iv, ok := parseJSONInt64Fast(raw); ok {
			return semiJoinVal{kind: sjInt64, i: iv}, strBuf, nil
		}
		f, ferr := strconv.ParseFloat(byteview.String(raw), 64)
		if ferr != nil {
			return semiJoinVal{}, strBuf, ferr
		}
		return semiJoinVal{kind: sjFloat64, f: f}, strBuf, nil
	case jsondoc.String:
		var ok bool
		strBuf, ok, err = unquoteJSONStringBytes(val.Bytes(), strBuf)
		if err != nil {
			return semiJoinVal{}, strBuf, err
		}
		if !ok {
			return semiJoinVal{kind: sjNull}, strBuf, nil
		}
		if ownString {
			return semiJoinVal{kind: sjString, s: string(strBuf)}, strBuf, nil
		}
		return semiJoinVal{kind: sjString, s: byteview.String(strBuf)}, strBuf, nil
	default:
		return semiJoinVal{kind: sjNull}, strBuf, nil
	}
}

func unescapedJSONStringInner(raw []byte) ([]byte, bool) {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return inner, true
		}
	}
	return nil, false
}

func unquoteJSONStringBytes(raw, dst []byte) ([]byte, bool, error) {
	if inner, ok := unescapedJSONStringInner(raw); ok {
		return append(dst[:0], inner...), true, nil
	}
	var decoded string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return dst[:0], false, err
	}
	return append(dst[:0], decoded...), true, nil
}

func parseJSONInt64Fast(raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
		if i >= len(raw) {
			return 0, false
		}
	}
	var u uint64
	const maxPos = uint64(1<<63 - 1)
	const maxNeg = uint64(1 << 63)
	for ; i < len(raw); i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > maxNeg/10 || (u == maxNeg/10 && d > 8) {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > maxNeg {
			return 0, false
		}
		if u == maxNeg {
			return -1 << 63, true
		}
		return -int64(u), true
	}
	if u > maxPos {
		return 0, false
	}
	return int64(u), true
}
