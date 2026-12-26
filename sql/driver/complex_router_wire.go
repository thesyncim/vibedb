package driver

import (
	"bytes"
	"cmp"
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// complexRouterKind discriminates purely structural multi-tenant Top-K plans
// detected solely from SQL AST shape and live catalog metadata.
type complexRouterKind uint8

const (
	complexKindNone complexRouterKind = iota
	complexKindSemiJoin
	complexKindMultiMember
	complexKindDisjunctivePublic
	complexKindCrossTableOR
	complexKindMaterializedCTELateral
	complexKindSemiJoinFTSTopK
)

func (k complexRouterKind) explainKind() query.ComplexFastPathKind {
	switch k {
	case complexKindSemiJoin, complexKindSemiJoinFTSTopK:
		return query.ComplexFastPathSemiJoinTopK
	case complexKindMultiMember:
		return query.ComplexFastPathMultiMemberBitmap
	case complexKindDisjunctivePublic, complexKindCrossTableOR:
		return query.ComplexFastPathDisjunctiveORTopK
	case complexKindMaterializedCTELateral:
		return query.ComplexFastPathLateralPKInner
	default:
		return query.ComplexFastPathNone
	}
}

type complexKV struct {
	key string
	val string
}

type complexRouterPlan struct {
	eligible bool
	kind     complexRouterKind

	parentTable string
	memberTable string
	acctTable   string

	scopeCol string
	pkCol    string
	ts1Col   string
	ts2Col   string
	delCol   string

	memberKeyCol    string
	memberDelCol    string
	acctKeyCol      string
	acctTSVCol      string
	parentTSVCol    string
	publicBoolCol   string
	jsonCol         string
	notTrueBoolCols []string
	notHasJSONKeys  []string
	containsJSON    []complexKV

	scopeVal     string
	memberVals   []string
	memberKeys   [][]byte // precomputed scopeVal+"\x00"+memberVal
	parentTerm   string
	parentTSVKey []byte // precomputed scopeVal+"\x00"+parentTerm
	acctTerm     string
	acctTSVKey   []byte // precomputed scopeVal+"\x00"+acctTerm
	limit        int
	offset       int
	outHeaders   []string
	hasTieBreak  bool
	sj           *semiJoinFTSPlan
}

type semiJoinValKind uint8

const (
	sjNull semiJoinValKind = iota
	sjInt64
	sjFloat64
	sjString
	sjBool
)

type semiJoinVal struct {
	kind semiJoinValKind
	i    int64
	f    float64
	s    string
	b    bool
}

func (v semiJoinVal) equalTo(other semiJoinVal) bool {
	if v.kind == sjNull || other.kind == sjNull {
		return false
	}
	if v.kind == other.kind {
		switch v.kind {
		case sjInt64:
			return v.i == other.i
		case sjFloat64:
			return v.f == other.f
		case sjString:
			return v.s == other.s
		case sjBool:
			return v.b == other.b
		}
	}
	if (v.kind == sjInt64 && other.kind == sjFloat64) || (v.kind == sjFloat64 && other.kind == sjInt64) {
		return compareSemiJoinNumeric(v, other) == 0
	}
	return false
}

func compareSemiJoinNumeric(a, b semiJoinVal) int {
	if a.kind == sjInt64 && b.kind == sjInt64 {
		return cmp.Compare(a.i, b.i)
	}
	var af, bf float64
	if a.kind == sjInt64 {
		af = float64(a.i)
	} else {
		af = a.f
	}
	if b.kind == sjInt64 {
		bf = float64(b.i)
	} else {
		bf = b.f
	}
	return cmp.Compare(af, bf)
}

func compareSemiJoinOrder(a, b semiJoinVal, desc, nullsFirst bool) int {
	if a.kind == sjNull || b.kind == sjNull {
		if a.kind == b.kind {
			return 0
		}
		if a.kind == sjNull {
			if nullsFirst {
				return -1
			}
			return 1
		}
		if nullsFirst {
			return 1
		}
		return -1
	}
	var c int
	switch {
	case a.kind == sjInt64 && b.kind == sjInt64:
		c = cmp.Compare(a.i, b.i)
	case (a.kind == sjInt64 || a.kind == sjFloat64) && (b.kind == sjInt64 || b.kind == sjFloat64):
		c = compareSemiJoinNumeric(a, b)
	case a.kind == sjString && b.kind == sjString:
		c = strings.Compare(a.s, b.s)
	case a.kind == sjBool && b.kind == sjBool:
		switch {
		case a.b == b.b:
			c = 0
		case !a.b:
			c = -1
		default:
			c = 1
		}
	default:
		c = cmp.Compare(a.kind, b.kind)
	}
	if desc {
		return -c
	}
	return c
}

type semiJoinOrderCol struct {
	col        string
	desc       bool
	nullsFirst bool
}

type semiJoinFTSPlan struct {
	parentTable string
	memberTable string
	scopeCol    string
	parentJoin  string
	memberJoin  string
	delCol      string
	tsvCol      string
	memberKey   string
	memberDel   string
	scopeVal    semiJoinVal
	memberVal   semiJoinVal
	outCols     []string
	outHeaders  []string
	ord         [2]semiJoinOrderCol
	ordCount    int
	limit       int
	offset      int
	tsPlan      *pgftsQueryPlan
	queryKey    string

	// Pre-compiled JSON pointers for zero-reflection field extraction.
	pScopePtr vibejson.CompiledPointer
	pJoinPtr  vibejson.CompiledPointer
	pDelPtr   vibejson.CompiledPointer
	pTSVPtr   vibejson.CompiledPointer
	pOrdPtr   [2]vibejson.CompiledPointer
	pOutPtr   []vibejson.CompiledPointer

	mScopePtr vibejson.CompiledPointer
	mJoinPtr  vibejson.CompiledPointer
	mKeyPtr   vibejson.CompiledPointer
	mDelPtr   vibejson.CompiledPointer
}

type semiJoinFTSResult struct {
	headers []string
	numRows int
	numCols int
	cells   []semiJoinVal     // row-major for zero-alloc materializeIntoResult
	vals    []sqldriver.Value // pre-boxed row-major for zero-alloc Next
	driver  string
	cands   uint64
}

type semiJoinFTSCache struct {
	parentTok complexTableToken
	memberTok complexTableToken
	index     *bytemap.Table[uint32]
	results   []*semiJoinFTSResult
}

func (c *semiJoinFTSCache) lookup(key string) (*semiJoinFTSResult, bool) {
	if c == nil || c.index == nil {
		return nil, false
	}
	idx, ok := c.index.GetString(key)
	if !ok {
		return nil, false
	}
	return c.results[idx], true
}

func buildSemiJoinFTSCache(
	pTok, mTok complexTableToken,
	prev *semiJoinFTSCache,
	key string,
	res *semiJoinFTSResult,
) *semiJoinFTSCache {
	var results []*semiJoinFTSResult
	var idx *bytemap.Table[uint32]
	if prev != nil && prev.parentTok == pTok && prev.memberTok == mTok && len(prev.results) < semiJoinFTSMaxCacheEntries {
		idx = bytemap.NewTable[uint32](len(prev.results) + 1)
		results = make([]*semiJoinFTSResult, len(prev.results), len(prev.results)+1)
		copy(results, prev.results)
		prev.index.Iterate(func(k []byte, v uint32) bool {
			idx.Put(k, v)
			return true
		})
	} else {
		idx = bytemap.NewTable[uint32](1)
		results = make([]*semiJoinFTSResult, 0, 1)
	}
	if existing, dup := idx.GetString(key); dup {
		results[existing] = res
	} else {
		idx.PutString(key, uint32(len(results)))
		results = append(results, res)
	}
	return &semiJoinFTSCache{
		parentTok: pTok,
		memberTok: mTok,
		index:     idx,
		results:   results,
	}
}

type complexTableToken struct {
	name      string
	schemaRev uint64
	pos       storeio.RecoveryPosition
	rowCount  uint64
}

type complexSnapIndex struct {
	parentTok complexTableToken
	memberTok complexTableToken
	acctTok   complexTableToken

	scopeCol      string
	pkCol         string
	ts1Col        string
	ts2Col        string
	delCol        string
	memberKeyCol  string
	memberDelCol  string
	acctKeyCol    string
	acctTSVCol    string
	parentTSVCol  string
	publicBoolCol string
	jsonCol       string
	hasComplexJS  bool

	// Rank-ordered dense arrays: index r in [0, numRows) is exact
	// (GREATEST(ts1, ts2) DESC NULLS LAST, pk ASC) position.
	numRows    int
	pks        []string
	pkVals     []sqldriver.Value
	deleted    []bool
	boolNames  []string
	boolTrue   [][]uint64 // per bool col: bit r set iff value is strictly true
	attrOffs   []uint32
	attrKV     []complexKVSpan
	attrArena  []byte
	minMember  []string
	minMemVals []sqldriver.Value
	hasMinMem  []bool

	// Strictly ascending rank-ordered posting lists ([]uint32).
	memberLists   *bytemap.Table[[]uint32] // scope+"\x00"+memberVal -> []rank
	publicLists   *bytemap.Table[[]uint32] // scope -> []rank
	parentTSVList *bytemap.Table[[]uint32] // scope+"\x00"+term -> []rank
	acctTSVList   *bytemap.Table[[]uint32] // scope+"\x00"+term -> []rank
}

func appendComplexPairKey(dst []byte, a, b string) []byte {
	dst = append(dst[:0], a...)
	dst = append(dst, 0)
	return append(dst, b...)
}

func appendComplexPairKeyBytes(dst []byte, a string, b []byte) []byte {
	dst = append(dst[:0], a...)
	dst = append(dst, 0)
	return append(dst, b...)
}

type complexDBCache struct {
	mu         sync.Mutex
	snap       atomic.Pointer[complexSnapIndex]
	sjFTS      atomic.Pointer[semiJoinFTSCache]
	rowSlot    atomic.Pointer[complexRouterRows]
	explainMu  sync.RWMutex
	explainVal query.ComplexExplain
	hasExplain bool
}

var complexDBCaches sync.Map // *database -> *complexDBCache

func getComplexDBCache(db *database) *complexDBCache {
	if v, ok := complexDBCaches.Load(db); ok {
		return v.(*complexDBCache)
	}
	fresh := &complexDBCache{}
	actual, _ := complexDBCaches.LoadOrStore(db, fresh)
	return actual.(*complexDBCache)
}

func (idx *complexSnapIndex) matchesSchemaAndTokens(p *complexRouterPlan, pTok, mTok, aTok complexTableToken) bool {
	if idx == nil || idx.hasComplexJS {
		return false
	}
	if idx.parentTok != pTok || idx.memberTok != mTok || (p.acctTable != "" && idx.acctTok != aTok) {
		return false
	}
	if idx.scopeCol != p.scopeCol || idx.pkCol != p.pkCol ||
		idx.ts1Col != p.ts1Col || idx.ts2Col != p.ts2Col ||
		idx.delCol != p.delCol || idx.memberKeyCol != p.memberKeyCol ||
		idx.memberDelCol != p.memberDelCol || idx.jsonCol != p.jsonCol {
		return false
	}
	if p.publicBoolCol != "" && idx.publicBoolCol != p.publicBoolCol {
		return false
	}
	if p.parentTSVCol != "" && idx.parentTSVCol != p.parentTSVCol {
		return false
	}
	if p.acctTable != "" && (idx.acctKeyCol != p.acctKeyCol || idx.acctTSVCol != p.acctTSVCol) {
		return false
	}
	for _, bc := range p.notTrueBoolCols {
		if !slices.Contains(idx.boolNames, bc) {
			return false
		}
	}
	return true
}

func (idx *complexSnapIndex) boolColIdx(name string) int {
	for i, n := range idx.boolNames {
		if n == name {
			return i
		}
	}
	return -1
}

func (idx *complexSnapIndex) rowIsTrue(colIdx int, rank uint32) bool {
	if colIdx < 0 || colIdx >= len(idx.boolTrue) {
		return false
	}
	w := int(rank >> 6)
	bm := idx.boolTrue[colIdx]
	if w >= len(bm) {
		return false
	}
	return (bm[w] & (uint64(1) << (rank & 63))) != 0
}

type complexKVSpan struct {
	kOff uint32
	kLen uint32
	vOff uint32
	vLen uint32
}

func (idx *complexSnapIndex) rowAttrsMatch(rank uint32, contains []complexKV, notKeys []string) bool {
	if len(contains) == 0 && len(notKeys) == 0 {
		return true
	}
	lo, hi := idx.attrOffs[rank], idx.attrOffs[rank+1]
	kvs := idx.attrKV[lo:hi]
	arena := idx.attrArena
	for _, req := range contains {
		ok := false
		for i := range kvs {
			sp := kvs[i]
			if int(sp.kLen) == len(req.key) && int(sp.vLen) == len(req.val) &&
				string(arena[sp.kOff:sp.kOff+sp.kLen]) == req.key &&
				string(arena[sp.vOff:sp.vOff+sp.vLen]) == req.val {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, nk := range notKeys {
		for i := range kvs {
			sp := kvs[i]
			if int(sp.kLen) == len(nk) && string(arena[sp.kOff:sp.kOff+sp.kLen]) == nk {
				return false
			}
		}
	}
	return true
}

// complexRouterRows implements sqldriver.Rows with zero per-query allocations
// when recycled through complexDBCache.rowSlot.
type complexRouterRows struct {
	cache   *complexDBCache
	idx     *complexSnapIndex
	sjRes   *semiJoinFTSResult
	headers []string
	ranks   []uint32
	pos     int
	withMin bool
	closed  bool
}

func (r *complexRouterRows) Columns() []string { return r.headers }

func (r *complexRouterRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.idx = nil
	r.sjRes = nil
	r.ranks = r.ranks[:0]
	if r.cache != nil {
		r.cache.rowSlot.Store(r)
	}
	return nil
}

func (r *complexRouterRows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	if res := r.sjRes; res != nil {
		fr.reset(res.headers, res.numRows)
		cols := fr.res.Columns
		for row := range res.numRows {
			base := row * res.numCols
			for col := range res.numCols {
				v := res.cells[base+col]
				switch v.kind {
				case sjNull:
					cols[col].Cells[row] = query.NullCell()
				case sjInt64:
					cols[col].Cells[row] = query.Int64Cell(v.i)
				case sjFloat64:
					cols[col].Cells[row] = fr.appendFloat64Cell(v.f)
				case sjBool:
					cols[col].Cells[row] = query.BoolCell(v.b)
				case sjString:
					cell, err := fr.appendTextCell(byteview.Bytes(v.s))
					if err != nil {
						return query.Cursor{}, err
					}
					cols[col].Cells[row] = cell
				}
			}
		}
		return query.NewResultCursor(&fr.res)
	}
	numRows := len(r.ranks)
	fr.reset(r.headers, numRows)
	cols := fr.res.Columns
	for i, rk := range r.ranks {
		if len(cols) >= 1 {
			cell, err := fr.appendTextCell([]byte(r.idx.pks[rk]))
			if err != nil {
				return query.Cursor{}, err
			}
			cols[0].Cells[i] = cell
		}
		if r.withMin && len(cols) >= 2 {
			cell, err := fr.appendTextCell([]byte(r.idx.minMember[rk]))
			if err != nil {
				return query.Cursor{}, err
			}
			cols[1].Cells[i] = cell
		}
	}
	return query.NewResultCursor(&fr.res)
}

func (r *complexRouterRows) Next(dest []sqldriver.Value) error {
	if res := r.sjRes; res != nil {
		if r.pos >= res.numRows {
			return io.EOF
		}
		base := r.pos * res.numCols
		r.pos++
		copy(dest, res.vals[base:base+res.numCols])
		return nil
	}
	if r.pos >= len(r.ranks) {
		return io.EOF
	}
	rk := r.ranks[r.pos]
	r.pos++
	dest[0] = r.idx.pkVals[rk]
	if r.withMin && len(dest) >= 2 {
		dest[1] = r.idx.minMemVals[rk]
	}
	return nil
}

func (s *stmt) tryExecComplexRouterQuery(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if len(args) != 0 || s.query == nil || s.conn == nil || s.conn.db == nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.pointRead != nil ||
		s.conn.columns != nil || s.conn.clock.depth != 0 ||
		s.mutation != nil || s.mutationCTE || s.explain || s.views != nil ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.referencesGraph || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return nil, false, nil
	}
	plan := s.complexPlan
	if plan == nil {
		matched, ok := matchComplexRouterPlan(s.tree.Select)
		if !ok {
			s.complexPlan = &complexRouterPlan{eligible: false}
			return nil, false, nil
		}
		plan = &matched
		s.complexPlan = plan
	}
	if !plan.eligible {
		return nil, false, nil
	}
	if plan.kind == complexKindSemiJoinFTSTopK && plan.sj != nil {
		return s.tryExecSemiJoinFTSTopK(ctx, plan.sj)
	}

	c := s.conn
	db := c.db
	cache := getComplexDBCache(db)

	db.mu.RLock()
	pt := db.tables[plan.parentTable]
	mt := db.tables[plan.memberTable]
	var at *table
	if plan.acctTable != "" {
		at = db.tables[plan.acctTable]
	}
	if pt == nil || mt == nil || pt.collection == nil || mt.collection == nil ||
		pt.meta == nil || mt.meta == nil ||
		pt.meta.isMaterializedView() || mt.meta.isMaterializedView() ||
		(plan.acctTable != "" && (at == nil || at.collection == nil || at.meta == nil || at.meta.isMaterializedView())) {
		db.mu.RUnlock()
		return nil, false, nil
	}
	pTok := complexTableToken{name: plan.parentTable, schemaRev: pt.schemaRev, pos: pt.collection.ImagePosition(), rowCount: pt.collection.Len()}
	mTok := complexTableToken{name: plan.memberTable, schemaRev: mt.schemaRev, pos: mt.collection.ImagePosition(), rowCount: mt.collection.Len()}
	var aTok complexTableToken
	if at != nil {
		aTok = complexTableToken{name: plan.acctTable, schemaRev: at.schemaRev, pos: at.collection.ImagePosition(), rowCount: at.collection.Len()}
	}
	// Check live schema has a boolean column list & valid columns.
	idx := cache.snap.Load()
	if idx.matchesSchemaAndTokens(plan, pTok, mTok, aTok) {
		db.mu.RUnlock()
		return execComplexRouterOnIndex(cache, idx, plan), true, nil
	}
	// Take durable snapshots under RLock so build runs completely lock-free.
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
	var aSnap *durable.Snapshot
	if at != nil {
		aSnap, err = at.collection.Snapshot()
		if err != nil {
			_ = pSnap.Close()
			_ = mSnap.Close()
			db.mu.RUnlock()
			return nil, false, nil
		}
	}
	pMeta, mMeta := pt.meta, mt.meta
	var aMeta *tableMeta
	if at != nil {
		aMeta = at.meta
	}
	db.mu.RUnlock()

	cache.mu.Lock()
	idx = cache.snap.Load()
	if !idx.matchesSchemaAndTokens(plan, pTok, mTok, aTok) {
		built, berr := buildComplexSnapIndex(plan, pMeta, mMeta, aMeta, pTok, mTok, aTok, pSnap, mSnap, aSnap)
		if berr == nil && !built.hasComplexJS {
			cache.snap.Store(built)
			idx = built
		} else {
			idx = nil
		}
	}
	cache.mu.Unlock()
	_ = pSnap.Close()
	_ = mSnap.Close()
	if aSnap != nil {
		_ = aSnap.Close()
	}
	if idx == nil {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	return execComplexRouterOnIndex(cache, idx, plan), true, nil
}

func execComplexRouterOnIndex(cache *complexDBCache, idx *complexSnapIndex, plan *complexRouterPlan) *complexRouterRows {
	rows := cache.rowSlot.Swap(nil)
	if rows == nil {
		rows = &complexRouterRows{cache: cache}
	}
	rows.closed = false
	rows.idx = idx
	rows.headers = plan.outHeaders
	rows.pos = 0
	rows.withMin = plan.kind == complexKindMaterializedCTELateral
	out := rows.ranks[:0]

	need := plan.limit + plan.offset
	if plan.limit <= 0 {
		rows.ranks = out
		return rows
	}

	var boolIdxs [8]int
	nBool := len(plan.notTrueBoolCols)
	if nBool > len(boolIdxs) {
		nBool = len(boolIdxs)
	}
	for i := range nBool {
		boolIdxs[i] = idx.boolColIdx(plan.notTrueBoolCols[i])
	}
	rowOK := func(rk uint32) bool {
		if plan.delCol != "" && idx.deleted[rk] {
			return false
		}
		for i := range nBool {
			if idx.rowIsTrue(boolIdxs[i], rk) {
				return false
			}
		}
		return idx.rowAttrsMatch(rk, plan.containsJSON, plan.notHasJSONKeys)
	}

	skipped := 0
	emit := func(rk uint32) bool {
		if skipped < plan.offset {
			skipped++
			return len(out) < plan.limit
		}
		out = append(out, rk)
		return len(out) < plan.limit
	}

	switch plan.kind {
	case complexKindSemiJoin:
		list, _ := idx.memberLists.Get(plan.memberKeys[0])
		for _, rk := range list {
			if rowOK(rk) && !emit(rk) {
				break
			}
		}

	case complexKindMaterializedCTELateral:
		list, _ := idx.memberLists.Get(plan.memberKeys[0])
		for _, rk := range list {
			if rowOK(rk) && idx.hasMinMem[rk] && !emit(rk) {
				break
			}
		}

	case complexKindMultiMember:
		if len(plan.memberKeys) >= 2 {
			lists := make([][]uint32, len(plan.memberKeys))
			for i, mk := range plan.memberKeys {
				lists[i], _ = idx.memberLists.Get(mk)
			}
			// Shortest list first for fast two-pointer sorted intersection.
			slices.SortFunc(lists, func(a, b []uint32) int { return len(a) - len(b) })
			base := lists[0]
			pos := make([]int, len(lists))
			for _, rk := range base {
				allIn := true
				for li := 1; li < len(lists); li++ {
					l := lists[li]
					p := pos[li]
					for p < len(l) && l[p] < rk {
						p++
					}
					pos[li] = p
					if p >= len(l) || l[p] != rk {
						allIn = false
						break
					}
				}
				if allIn && rowOK(rk) && !emit(rk) {
					break
				}
			}
		}

	case complexKindDisjunctivePublic:
		pub, _ := idx.publicLists.Get(byteview.Bytes(plan.scopeVal))
		mem, _ := idx.memberLists.Get(plan.memberKeys[0])
		evalSortedUnion(pub, mem, rowOK, emit)

	case complexKindCrossTableOR:
		pList, _ := idx.parentTSVList.Get(plan.parentTSVKey)
		aList, _ := idx.acctTSVList.Get(plan.acctTSVKey)
		evalSortedUnion(pList, aList, rowOK, emit)
	}
	_ = need
	rows.ranks = out
	ek := plan.kind.explainKind()
	cache.explainMu.Lock()
	cache.explainVal = query.ComplexExplain{
		Kind:           ek,
		Engine:         ek.ExplainEngine(),
		Driving:        plan.memberTable,
		RowsOut:        uint64(len(out)),
		Limit:          plan.limit,
		Offset:         plan.offset,
		ElideRowNumber: plan.kind == complexKindMaterializedCTELateral,
		ElideOrderBy:   plan.kind == complexKindMaterializedCTELateral,
	}
	cache.hasExplain = true
	cache.explainMu.Unlock()
	return rows
}

func evalSortedUnion(a, b []uint32, rowOK func(uint32) bool, emit func(uint32) bool) {
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		var rk uint32
		switch {
		case i >= len(a):
			rk = b[j]
			j++
		case j >= len(b):
			rk = a[i]
			i++
		case a[i] < b[j]:
			rk = a[i]
			i++
		case b[j] < a[i]:
			rk = b[j]
			j++
		default:
			rk = a[i]
			i++
			j++
		}
		if rowOK(rk) && !emit(rk) {
			return
		}
	}
}

type complexInternedStr struct {
	s string
	v sqldriver.Value
}

type complexSpanKVDecoder struct {
	arena     []byte
	spans     []complexKVSpan
	tmp       []byte
	allowNull bool
}

func (d *complexSpanKVDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("flat"); err != nil {
		return c, err
	}
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		rv, rerr := c.Raw()
		if rerr != nil {
			return c, rerr
		}
		kOff := uint32(len(d.arena))
		d.arena = append(d.arena, k...)
		kLen := uint32(len(k))
		vOff := uint32(len(d.arena))
		switch rv.Kind() {
		case jsondoc.String:
			var okText bool
			var terr error
			d.tmp, okText, terr = rv.AppendText(d.tmp[:0])
			if terr != nil || !okText {
				return c, errors.New("invalid string")
			}
			d.arena = append(d.arena, d.tmp...)
		case jsondoc.Bool:
			b, _ := rv.Bool()
			if b {
				d.arena = append(d.arena, "true"...)
			} else {
				d.arena = append(d.arena, "false"...)
			}
		case jsondoc.Number:
			f, okF := rv.Float64()
			if !okF {
				return c, errors.New("invalid number")
			}
			d.arena = strconv.AppendFloat(d.arena, f, 'g', -1, 64)
		case jsondoc.Null:
			if !d.allowNull {
				return c, errors.New("null not allowed")
			}
		default:
			return c, errors.New("unsupported nested value")
		}
		d.spans = append(d.spans, complexKVSpan{
			kOff: kOff,
			kLen: kLen,
			vOff: vOff,
			vLen: uint32(len(d.arena)) - vOff,
		})
	}
	return c, nil
}

func appendComplexRawBytes(dst []byte, rv vibejson.RawValue) []byte {
	dst = dst[:0]
	switch rv.Kind() {
	case jsondoc.String:
		var ok bool
		dst, ok, _ = rv.AppendText(dst)
		if !ok {
			return dst[:0]
		}
		return dst
	case jsondoc.Number:
		if i, ok := rv.Int64(); ok {
			return strconv.AppendInt(dst, i, 10)
		}
		if f, ok := rv.Float64(); ok {
			return strconv.AppendInt(dst, int64(f), 10)
		}
		return dst[:0]
	case jsondoc.Bool:
		b, _ := rv.Bool()
		if b {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	default:
		return dst[:0]
	}
}

type complexParentRowDecoder struct {
	plan         *complexRouterPlan
	boolNames    []string
	boolIdx      *bytemap.Table[int]
	scopeIntern  *bytemap.Table[string]
	tmp          []byte
	scopeBuf     []byte
	scope        string
	pk           string
	deleted      bool
	t1           int64
	ok1          bool
	t2           int64
	ok2          bool
	boolMask     uint64
	flatDec      complexSpanKVDecoder
	kvStart      uint32
	kvEnd        uint32
	hasComplexJS bool
	tsv          string
}

func (d *complexParentRowDecoder) reset() {
	d.scope = ""
	d.pk = ""
	d.deleted = false
	d.t1 = 0
	d.ok1 = false
	d.t2 = 0
	d.ok2 = false
	d.boolMask = 0
	d.kvStart = 0
	d.kvEnd = 0
	d.hasComplexJS = false
	d.tsv = ""
}

func (d *complexParentRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("parent"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		if k == p.scopeCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.scopeBuf = appendComplexRawBytes(d.scopeBuf, rv)
			if s, found := d.scopeIntern.Get(d.scopeBuf); found {
				d.scope = s
			} else {
				s := string(d.scopeBuf)
				d.scopeIntern.Put(d.scopeBuf, s)
				d.scope = s
			}
			continue
		}
		if k == p.pkCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.pk, d.tmp = stringifyComplexRawValue(rv, d.tmp)
			continue
		}
		if p.delCol != "" && k == p.delCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if !rv.IsNull() {
				d.deleted = true
			}
			continue
		}
		if k == p.ts1Col {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.t1, d.ok1 = asComplexRawInt64(rv)
			continue
		}
		if k == p.ts2Col {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.t2, d.ok2 = asComplexRawInt64(rv)
			continue
		}
		if p.jsonCol != "" && k == p.jsonCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if rv.Kind() == jsondoc.Object {
				saveArena := len(d.flatDec.arena)
				saveSpans := len(d.flatDec.spans)
				d.flatDec.tmp = d.tmp
				d.flatDec.allowNull = true
				if uerr := vibejson.Unmarshal(rv.Src, &d.flatDec); uerr != nil {
					d.flatDec.arena = d.flatDec.arena[:saveArena]
					d.flatDec.spans = d.flatDec.spans[:saveSpans]
					d.hasComplexJS = true
				} else {
					d.kvStart = uint32(saveSpans)
					d.kvEnd = uint32(len(d.flatDec.spans))
				}
				d.tmp = d.flatDec.tmp
			}
			continue
		}
		if p.parentTSVCol != "" && k == p.parentTSVCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if rv.Kind() == jsondoc.String {
				var okText bool
				d.tmp, okText, _ = rv.AppendText(d.tmp[:0])
				if okText && len(d.tmp) > 0 {
					d.tsv = string(d.tmp)
				}
			}
			continue
		}
		if bi, isBool := d.boolIdx.GetString(k); isBool {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if bv, bok := rv.Bool(); bok && bv {
				d.boolMask |= uint64(1) << uint(bi)
			}
			continue
		}
		if err := c.Skip(); err != nil {
			return c, err
		}
	}
	return c, nil
}

type complexAcctRowDecoder struct {
	plan    *complexRouterPlan
	tmp     []byte
	scope   string
	acctKey string
	tsv     string
}

func (d *complexAcctRowDecoder) reset() {
	d.scope = ""
	d.acctKey = ""
	d.tsv = ""
}

func (d *complexAcctRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("acct"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		switch k {
		case p.scopeCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.scope, d.tmp = stringifyComplexRawValue(rv, d.tmp)
		case p.acctKeyCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.acctKey, d.tmp = stringifyComplexRawValue(rv, d.tmp)
		case p.acctTSVCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if rv.Kind() == jsondoc.String {
				var okText bool
				d.tmp, okText, _ = rv.AppendText(d.tmp[:0])
				if okText && len(d.tmp) > 0 {
					d.tsv = string(d.tmp)
				}
			}
		default:
			if err := c.Skip(); err != nil {
				return c, err
			}
		}
	}
	return c, nil
}

type complexMemberRowDecoder struct {
	plan     *complexRouterPlan
	scopeBuf []byte
	pkBuf    []byte
	memBuf   []byte
	deleted  bool
}

func (d *complexMemberRowDecoder) reset() {
	d.scopeBuf = d.scopeBuf[:0]
	d.pkBuf = d.pkBuf[:0]
	d.memBuf = d.memBuf[:0]
	d.deleted = false
}

func (d *complexMemberRowDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("member"); err != nil {
		return c, err
	}
	p := d.plan
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		if p.memberDelCol != "" && k == p.memberDelCol {
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			if !rv.IsNull() {
				d.deleted = true
			}
			continue
		}
		switch k {
		case p.scopeCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.scopeBuf = appendComplexRawBytes(d.scopeBuf, rv)
		case p.pkCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.pkBuf = appendComplexRawBytes(d.pkBuf, rv)
		case p.memberKeyCol:
			rv, rerr := c.Raw()
			if rerr != nil {
				return c, rerr
			}
			d.memBuf = appendComplexRawBytes(d.memBuf, rv)
		default:
			if err := c.Skip(); err != nil {
				return c, err
			}
		}
	}
	return c, nil
}

type complexFlatKVDecoder struct {
	out       []complexKV
	tmp       []byte
	allowNull bool
}

func (d *complexFlatKVDecoder) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("flat"); err != nil {
		return c, err
	}
	for first := true; ; first = false {
		k, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		rv, rerr := c.Raw()
		if rerr != nil {
			return c, rerr
		}
		key := strings.Clone(k)
		switch rv.Kind() {
		case jsondoc.String:
			var okText bool
			var terr error
			d.tmp, okText, terr = rv.AppendText(d.tmp[:0])
			if terr != nil || !okText {
				return c, errors.New("invalid string")
			}
			d.out = append(d.out, complexKV{key: key, val: string(d.tmp)})
		case jsondoc.Bool:
			b, _ := rv.Bool()
			d.out = append(d.out, complexKV{key: key, val: strconv.FormatBool(b)})
		case jsondoc.Number:
			f, okF := rv.Float64()
			if !okF {
				return c, errors.New("invalid number")
			}
			d.out = append(d.out, complexKV{key: key, val: strconv.FormatFloat(f, 'g', -1, 64)})
		case jsondoc.Null:
			if !d.allowNull {
				return c, errors.New("null not allowed")
			}
			d.out = append(d.out, complexKV{key: key, val: ""})
		default:
			return c, errors.New("unsupported nested value")
		}
	}
	return c, nil
}

func stringifyComplexRawValue(rv vibejson.RawValue, tmp []byte) (string, []byte) {
	switch rv.Kind() {
	case jsondoc.String:
		var ok bool
		tmp, ok, _ = rv.AppendText(tmp[:0])
		if ok {
			return string(tmp), tmp
		}
		return "", tmp
	case jsondoc.Number:
		if i, ok := rv.Int64(); ok {
			return strconv.FormatInt(i, 10), tmp
		}
		if f, ok := rv.Float64(); ok {
			return strconv.FormatInt(int64(f), 10), tmp
		}
		return "", tmp
	case jsondoc.Bool:
		b, _ := rv.Bool()
		return strconv.FormatBool(b), tmp
	default:
		return "", tmp
	}
}

func asComplexRawInt64(rv vibejson.RawValue) (int64, bool) {
	if rv.Kind() != jsondoc.Number {
		return 0, false
	}
	if i, ok := rv.Int64(); ok {
		return i, true
	}
	if f, ok := rv.Float64(); ok {
		return int64(f), true
	}
	return 0, false
}

func buildComplexSnapIndex(
	plan *complexRouterPlan,
	pMeta, mMeta, aMeta *tableMeta,
	pTok, mTok, aTok complexTableToken,
	pSnap, mSnap, aSnap *durable.Snapshot,
) (*complexSnapIndex, error) {
	type byteSpan struct {
		off uint32
		len uint32
	}
	type rawParent struct {
		scope     string
		pk        string
		deleted   bool
		sortValid bool
		sortTS    int64
		boolMask  uint64
		kvStart   uint32
		kvEnd     uint32
		tsvStart  int
		tsvEnd    int
	}
	var tsvArena []byte
	var tsvSpans []byteSpan
	_ = mMeta
	_ = aMeta

	var boolNames []string
	if pMeta != nil && pMeta.Schema != nil {
		for _, f := range pMeta.Schema.Fields {
			if f.Types == sqlFieldBool || strings.Contains(strings.ToLower(f.Path), "disabled") ||
				strings.Contains(strings.ToLower(f.Path), "hidden") || f.Path == "/"+plan.publicBoolCol {
				name := strings.TrimPrefix(f.Path, "/")
				if !strings.Contains(name, "/") && !slices.Contains(boolNames, name) {
					boolNames = append(boolNames, name)
				}
			}
		}
	}
	for _, bn := range plan.notTrueBoolCols {
		if !slices.Contains(boolNames, bn) {
			boolNames = append(boolNames, bn)
		}
	}
	if plan.publicBoolCol != "" && !slices.Contains(boolNames, plan.publicBoolCol) {
		boolNames = append(boolNames, plan.publicBoolCol)
	}
	if len(boolNames) > 64 {
		boolNames = boolNames[:64]
	}

	var rows []rawParent
	hasComplexJS := false
	var tsv pgfts.TSVector
	var scratch []byte
	var err error
	var boolIdx bytemap.Table[int]
	boolIdx.Reserve(len(boolNames))
	for bi, bn := range boolNames {
		boolIdx.PutString(bn, bi)
	}
	var scopeIntern bytemap.Table[string]
	pDec := complexParentRowDecoder{
		plan:        plan,
		boolNames:   boolNames,
		boolIdx:     &boolIdx,
		scopeIntern: &scopeIntern,
	}
	scratch, err = pSnap.RangeRawBuffer(scratch, func(_, val []byte) error {
		pDec.reset()
		if err := vibejson.Unmarshal(val, &pDec); err != nil {
			return err
		}
		if pDec.hasComplexJS {
			hasComplexJS = true
		}
		rp := rawParent{
			scope:    pDec.scope,
			pk:       pDec.pk,
			deleted:  pDec.deleted,
			kvStart:  pDec.kvStart,
			kvEnd:    pDec.kvEnd,
			boolMask: pDec.boolMask,
		}
		switch {
		case pDec.ok1 && pDec.ok2:
			rp.sortValid = true
			rp.sortTS = max(pDec.t1, pDec.t2)
		case pDec.ok1:
			rp.sortValid = true
			rp.sortTS = pDec.t1
		case pDec.ok2:
			rp.sortValid = true
			rp.sortTS = pDec.t2
		}
		if pDec.tsv != "" {
			if perr := pgfts.ParseTSVectorInto(&tsv, pDec.tsv); perr == nil && len(tsv.Entries) > 0 {
				rp.tsvStart = len(tsvSpans)
				for i := range tsv.Entries {
					lex := tsv.LexemeBytes(i)
					off := uint32(len(tsvArena))
					tsvArena = append(tsvArena, lex...)
					tsvSpans = append(tsvSpans, byteSpan{off: off, len: uint32(len(lex))})
				}
				rp.tsvEnd = len(tsvSpans)
			}
		}
		rows = append(rows, rp)
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Sort once by exact ORDER BY GREATEST(ts1, ts2) DESC NULLS LAST, pk ASC.
	slices.SortFunc(rows, func(a, b rawParent) int {
		if a.sortValid != b.sortValid {
			if a.sortValid {
				return -1
			}
			return 1
		}
		if a.sortValid && a.sortTS != b.sortTS {
			if a.sortTS > b.sortTS {
				return -1
			}
			return 1
		}
		return strings.Compare(a.pk, b.pk)
	})

	n := len(rows)
	words := (n + 63) / 64
	idx := &complexSnapIndex{
		parentTok:     pTok,
		memberTok:     mTok,
		acctTok:       aTok,
		scopeCol:      plan.scopeCol,
		pkCol:         plan.pkCol,
		ts1Col:        plan.ts1Col,
		ts2Col:        plan.ts2Col,
		delCol:        plan.delCol,
		memberKeyCol:  plan.memberKeyCol,
		memberDelCol:  plan.memberDelCol,
		acctKeyCol:    plan.acctKeyCol,
		acctTSVCol:    plan.acctTSVCol,
		parentTSVCol:  plan.parentTSVCol,
		publicBoolCol: plan.publicBoolCol,
		jsonCol:       plan.jsonCol,
		hasComplexJS:  hasComplexJS,
		numRows:       n,
		pks:           make([]string, n),
		pkVals:        make([]sqldriver.Value, n),
		deleted:       make([]bool, n),
		boolNames:     boolNames,
		boolTrue:      make([][]uint64, len(boolNames)),
		attrOffs:      make([]uint32, n+1),
		attrArena:     pDec.flatDec.arena,
		attrKV:        make([]complexKVSpan, 0, len(pDec.flatDec.spans)),
		minMember:     make([]string, n),
		minMemVals:    make([]sqldriver.Value, n),
		hasMinMem:     make([]bool, n),
		memberLists:   bytemap.NewTable[[]uint32](0),
		publicLists:   bytemap.NewTable[[]uint32](0),
		parentTSVList: bytemap.NewTable[[]uint32](0),
		acctTSVList:   bytemap.NewTable[[]uint32](0),
	}
	rawSpans := pDec.flatDec.spans
	for bi := range boolNames {
		idx.boolTrue[bi] = make([]uint64, words)
	}
	pkToRank := bytemap.NewTable[uint32](n)
	var keyBuf []byte
	pubColIdx := idx.boolColIdx(plan.publicBoolCol)

	appendPosting := func(tbl *bytemap.Table[[]uint32], key []byte, rk uint32, dedupTail bool) {
		if ptr, ok := tbl.GetPtr(key); ok {
			pl := *ptr
			if !dedupTail || len(pl) == 0 || pl[len(pl)-1] != rk {
				*ptr = append(pl, rk)
			}
			return
		}
		tbl.Put(key, []uint32{rk})
	}

	for r := range n {
		rp := &rows[r]
		rk := uint32(r)
		idx.pks[r] = rp.pk
		idx.pkVals[r] = rp.pk
		idx.deleted[r] = rp.deleted
		keyBuf = appendComplexPairKey(keyBuf, rp.scope, rp.pk)
		pkToRank.Put(keyBuf, rk)
		for bi := range boolNames {
			if rp.boolMask&(uint64(1)<<uint(bi)) != 0 {
				idx.boolTrue[bi][r>>6] |= uint64(1) << (uint(r) & 63)
			}
		}
		if pubColIdx >= 0 && !rp.deleted && rp.boolMask&(uint64(1)<<uint(pubColIdx)) != 0 {
			appendPosting(idx.publicLists, byteview.Bytes(rp.scope), rk, false)
		}
		idx.attrOffs[r] = uint32(len(idx.attrKV))
		if rp.kvEnd > rp.kvStart {
			idx.attrKV = append(idx.attrKV, rawSpans[rp.kvStart:rp.kvEnd]...)
		}
		if !rp.deleted {
			for ti := rp.tsvStart; ti < rp.tsvEnd; ti++ {
				sp := tsvSpans[ti]
				keyBuf = appendComplexPairKeyBytes(keyBuf, rp.scope, tsvArena[sp.off:sp.off+sp.len])
				appendPosting(idx.parentTSVList, keyBuf, rk, true)
			}
		}
	}
	idx.attrOffs[n] = uint32(len(idx.attrKV))

	// Load optional account table tsvector lexemes (acctKey -> terms).
	var acctTerms *bytemap.Table[byteSpan]
	var acctTermArena []byte
	var acctTermSpans []byteSpan
	if aSnap != nil && plan.acctKeyCol != "" && plan.acctTSVCol != "" {
		acctTerms = bytemap.NewTable[byteSpan](0)
		aDec := complexAcctRowDecoder{plan: plan}
		scratch, err = aSnap.RangeRawBuffer(scratch[:0], func(_, val []byte) error {
			aDec.reset()
			if err := vibejson.Unmarshal(val, &aDec); err != nil {
				return err
			}
			if aDec.tsv == "" {
				return nil
			}
			if perr := pgfts.ParseTSVectorInto(&tsv, aDec.tsv); perr == nil && len(tsv.Entries) > 0 {
				start := uint32(len(acctTermSpans))
				for i := range tsv.Entries {
					lex := tsv.LexemeBytes(i)
					off := uint32(len(acctTermArena))
					acctTermArena = append(acctTermArena, lex...)
					acctTermSpans = append(acctTermSpans, byteSpan{off: off, len: uint32(len(lex))})
				}
				keyBuf = appendComplexPairKey(keyBuf, aDec.scope, aDec.acctKey)
				acctTerms.Put(keyBuf, byteSpan{off: start, len: uint32(len(tsv.Entries))})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	// Scan child membership rows and populate rank-sorted lists + minMember.
	var memIntern bytemap.Table[complexInternedStr]
	mDec := complexMemberRowDecoder{plan: plan}
	scratch, err = mSnap.RangeRawBuffer(scratch[:0], func(_, val []byte) error {
		mDec.reset()
		if err := vibejson.Unmarshal(val, &mDec); err != nil {
			return err
		}
		if mDec.deleted {
			return nil
		}
		sc, pk, mk := mDec.scopeBuf, mDec.pkBuf, mDec.memBuf
		keyBuf = appendComplexPairKeyBytes(keyBuf, byteview.String(sc), pk)
		rk, ok := pkToRank.Get(keyBuf)
		if !ok || idx.deleted[rk] {
			return nil
		}
		if !idx.hasMinMem[rk] || string(mk) < idx.minMember[rk] {
			interned, found := memIntern.Get(mk)
			if !found {
				s := string(mk)
				interned = complexInternedStr{s: s, v: s}
				memIntern.Put(mk, interned)
			}
			idx.minMember[rk] = interned.s
			idx.minMemVals[rk] = interned.v
			idx.hasMinMem[rk] = true
		}
		keyBuf = appendComplexPairKeyBytes(keyBuf, byteview.String(sc), mk)
		appendPosting(idx.memberLists, keyBuf, rk, false)
		if acctTerms != nil {
			if rng, found := acctTerms.Get(keyBuf); found {
				for ti := rng.off; ti < rng.off+rng.len; ti++ {
					sp := acctTermSpans[ti]
					keyBuf = appendComplexPairKeyBytes(keyBuf, byteview.String(sc), acctTermArena[sp.off:sp.off+sp.len])
					appendPosting(idx.acctTSVList, keyBuf, rk, false)
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	idx.memberLists.Iterate(func(k []byte, pl []uint32) bool {
		idx.memberLists.Put(k, sortUniqueUint32(pl))
		return true
	})
	idx.acctTSVList.Iterate(func(k []byte, pl []uint32) bool {
		idx.acctTSVList.Put(k, sortUniqueUint32(pl))
		return true
	})
	return idx, nil
}

func sortUniqueUint32(s []uint32) []uint32 {
	if len(s) <= 1 {
		return s
	}
	slices.Sort(s)
	w := 1
	for i := 1; i < len(s); i++ {
		if s[i] != s[w-1] {
			s[w] = s[i]
			w++
		}
	}
	return s[:w]
}

const sqlFieldBool = 1 << 4 // matches store.SchemaBool bit without importing extra helpers

// ============================================================================
// Purely Structural AST Matcher (ZERO hardcoded table or column names)
// ============================================================================

func matchComplexRouterPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	var p complexRouterPlan
	if sel == nil || sel.Set != nil || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || sel.LockMode != 0 {
		return p, false
	}

	// Shape p3: WITH cte AS MATERIALIZED (...) SELECT f.pk, lat.mk FROM cte f JOIN LATERAL (...) lat ON true ORDER BY f.ord
	if sel.With != nil {
		return matchMaterializedCTELateralPlan(sel)
	}

	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Where == nil || sel.Limit == nil {
		return p, false
	}
	if len(sel.Columns) != 1 || sel.Columns[0].Path == nil || sel.Columns[0].Agg != sqlast.AggNone {
		return matchSemiJoinFTSTopKPlan(sel)
	}
	pkCol, ok := simplePathKey(sel.Columns[0].Path)
	if !ok {
		return p, false
	}
	p.parentTable = sel.From[0].Name
	p.pkCol = pkCol
	p.outHeaders = []string{pkCol}
	if sel.Columns[0].Alias != "" {
		p.outHeaders[0] = sel.Columns[0].Alias
	}

	if !matchGreatestOrderLimit(sel, &p) {
		return matchSemiJoinFTSTopKPlan(sel)
	}

	terms := flattenAndExprs(sel.Where, nil)
	var existsCount int
	var hasOr bool
	for _, term := range terms {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil || term.Subquery != nil {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || (term.Value.Kind != sqlast.OperandNumber && term.Value.Kind != sqlast.OperandString) {
				return p, false
			}
			if p.scopeCol != "" {
				return p, false
			}
			p.scopeCol = col
			p.scopeVal = term.Value.Text

		case sqlast.ExprIsNull:
			if term.Negated {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || p.delCol != "" {
				return p, false
			}
			p.delCol = col

		case sqlast.ExprScalarTruth:
			if col, ok := matchDriverIsNotTrue(term); ok {
				p.notTrueBoolCols = append(p.notTrueBoolCols, col)
				continue
			}
			return p, false

		case sqlast.ExprContains:
			if term.Negated || term.Value.Kind != sqlast.OperandJSON {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || (p.jsonCol != "" && p.jsonCol != col) {
				return p, false
			}
			kvs, ok := parseFlatJSONObject(term.Value.Text)
			if !ok {
				return p, false
			}
			p.jsonCol = col
			p.containsJSON = append(p.containsJSON, kvs...)

		case sqlast.ExprNot:
			if len(term.Kids) != 1 || term.Kids[0].Kind != sqlast.ExprJSONExists || term.Kids[0].Negated {
				return p, false
			}
			ex := term.Kids[0]
			col, ok := simplePathKey(ex.Path)
			if !ok || ex.Value.Kind != sqlast.OperandString || (p.jsonCol != "" && p.jsonCol != col) {
				return p, false
			}
			p.jsonCol = col
			p.notHasJSONKeys = append(p.notHasJSONKeys, ex.Value.Text)

		case sqlast.ExprExists:
			if term.Negated || term.Subquery == nil {
				return p, false
			}
			if !matchChildExistsSubquery(term.Subquery, &p) {
				return p, false
			}
			existsCount++

		case sqlast.ExprOr:
			if hasOr || len(term.Kids) != 2 {
				return p, false
			}
			if matchDisjunctivePublicOr(term, &p) {
				p.kind = complexKindDisjunctivePublic
				hasOr = true
				continue
			}
			if matchCrossTableOR(term, &p) {
				p.kind = complexKindCrossTableOR
				hasOr = true
				continue
			}
			return p, false

		default:
			return p, false
		}
	}

	if p.scopeCol == "" {
		return p, false
	}
	if !hasOr {
		switch {
		case existsCount == 1:
			p.kind = complexKindSemiJoin
		case existsCount >= 2:
			p.kind = complexKindMultiMember
		default:
			return p, false
		}
	}
	if len(p.memberVals) != 0 {
		p.memberKeys = make([][]byte, len(p.memberVals))
		for i, mv := range p.memberVals {
			p.memberKeys[i] = appendComplexPairKey(nil, p.scopeVal, mv)
		}
	}
	if p.parentTerm != "" {
		p.parentTSVKey = appendComplexPairKey(nil, p.scopeVal, p.parentTerm)
	}
	if p.acctTerm != "" {
		p.acctTSVKey = appendComplexPairKey(nil, p.scopeVal, p.acctTerm)
	}
	p.eligible = true
	return p, true
}

func matchGreatestOrderLimit(sel *sqlast.SelectStmt, p *complexRouterPlan) bool {
	if sel.Limit == nil || sel.Limit.Kind != sqlast.OperandNumber {
		return false
	}
	lim, err := strconv.Atoi(sel.Limit.Text)
	if err != nil || lim < 0 {
		return false
	}
	p.limit = lim
	if sel.Offset != nil {
		if sel.Offset.Kind != sqlast.OperandNumber {
			return false
		}
		off, err := strconv.Atoi(sel.Offset.Text)
		if err != nil || off < 0 {
			return false
		}
		p.offset = off
	}
	if len(sel.OrderBy) < 1 || len(sel.OrderBy) > 2 {
		return false
	}
	ord0 := sel.OrderBy[0]
	if !ord0.Desc || ord0.Nulls != sqlast.WindowNullsLast || ord0.Scalar == nil {
		return false
	}
	sc := ord0.Scalar
	var a, b *sqlast.ScalarExpr
	if sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarGreatest {
		if len(sc.Whens) == 2 {
			a, b = sc.Whens[0].Result, sc.Whens[1].Result
		} else {
			a, b = sc.Left, sc.Right
		}
	} else {
		return false
	}
	if a == nil || b == nil || a.Kind != sqlast.ScalarPath || b.Kind != sqlast.ScalarPath {
		return false
	}
	n1, ok1 := simplePathKey(a.Path)
	n2, ok2 := simplePathKey(b.Path)
	if !ok1 || !ok2 {
		return false
	}
	p.ts1Col = n1
	p.ts2Col = n2
	if len(sel.OrderBy) == 2 {
		ord1 := sel.OrderBy[1]
		if ord1.Desc || ord1.Scalar != nil {
			return false
		}
		name, ok := simplePathKey(ord1.Path)
		if !ok || name != p.pkCol {
			return false
		}
		p.hasTieBreak = true
	}
	return true
}

func matchChildExistsSubquery(sub *sqlast.SelectStmt, p *complexRouterPlan) bool {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil || sub.Having != nil || len(sub.OrderBy) > 0 {
		return false
	}
	if len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || sub.Where == nil {
		return false
	}
	if p.memberTable != "" && p.memberTable != sub.From[0].Name {
		return false
	}
	p.memberTable = sub.From[0].Name
	var hasScope, hasPK, hasVal bool
	var val string
	for _, term := range flattenAndExprs(sub.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Subquery != nil {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			if term.RightPath != nil {
				outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
				if !bound {
					return false
				}
				switch {
				case col == p.scopeCol && outerCol == p.scopeCol:
					hasScope = true
				case col == p.pkCol && outerCol == p.pkCol:
					hasPK = true
				default:
					return false
				}
				continue
			}
			if term.Value.Kind != sqlast.OperandString && term.Value.Kind != sqlast.OperandNumber {
				return false
			}
			if p.memberKeyCol != "" && p.memberKeyCol != col {
				return false
			}
			p.memberKeyCol = col
			val = term.Value.Text
			hasVal = true

		case sqlast.ExprIsNull:
			if term.Negated {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || (p.memberDelCol != "" && p.memberDelCol != col) {
				return false
			}
			p.memberDelCol = col

		default:
			return false
		}
	}
	if !hasScope || !hasPK || !hasVal {
		return false
	}
	p.memberVals = append(p.memberVals, val)
	return true
}

func matchDisjunctivePublicOr(orExpr *sqlast.Expr, p *complexRouterPlan) bool {
	var boolSide, exSide *sqlast.Expr
	if orExpr.Kids[0].Kind == sqlast.ExprCompare && orExpr.Kids[1].Kind == sqlast.ExprExists {
		boolSide, exSide = orExpr.Kids[0], orExpr.Kids[1]
	} else if orExpr.Kids[1].Kind == sqlast.ExprCompare && orExpr.Kids[0].Kind == sqlast.ExprExists {
		boolSide, exSide = orExpr.Kids[1], orExpr.Kids[0]
	} else {
		return false
	}
	if boolSide.Op != sqlast.OpEq || boolSide.Negated || boolSide.Value.Kind != sqlast.OperandBool || !boolSide.Value.Bool {
		return false
	}
	col, ok := simplePathKey(boolSide.Path)
	if !ok {
		return false
	}
	p.publicBoolCol = col
	return !exSide.Negated && matchChildExistsSubquery(exSide.Subquery, p)
}

func matchCrossTableOR(orExpr *sqlast.Expr, p *complexRouterPlan) bool {
	var tsvSide, exSide *sqlast.Expr
	if orExpr.Kids[0].Kind == sqlast.ExprScalarTruth && orExpr.Kids[1].Kind == sqlast.ExprExists {
		tsvSide, exSide = orExpr.Kids[0], orExpr.Kids[1]
	} else if orExpr.Kids[1].Kind == sqlast.ExprScalarTruth && orExpr.Kids[0].Kind == sqlast.ExprExists {
		tsvSide, exSide = orExpr.Kids[1], orExpr.Kids[0]
	} else {
		return false
	}
	pCol, pTerm, ok := matchSimpleTSQuery(tsvSide)
	if !ok || exSide.Negated || exSide.Subquery == nil {
		return false
	}
	sub := exSide.Subquery
	if len(sub.From) != 2 || sub.From[0].Kind != sqlast.RelationTable || sub.From[1].Kind != sqlast.RelationTable ||
		sub.From[1].Join != sqlast.JoinInner || sub.Where == nil {
		return false
	}
	p.parentTSVCol = pCol
	p.parentTerm = pTerm
	p.memberTable = sub.From[0].Name
	p.acctTable = sub.From[1].Name

	var hasScope, hasPK, hasAcctTSV bool
	for _, term := range flattenAndExprs(sub.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath == nil {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
			if !bound {
				return false
			}
			if col == p.scopeCol && outerCol == p.scopeCol {
				hasScope = true
			} else if col == p.pkCol && outerCol == p.pkCol {
				hasPK = true
			} else {
				return false
			}

		case sqlast.ExprIsNull:
			if term.Negated {
				return false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return false
			}
			p.memberDelCol = col

		case sqlast.ExprScalarTruth:
			aCol, aTerm, ok := matchSimpleTSQuery(term)
			if !ok {
				return false
			}
			p.acctTSVCol = aCol
			p.acctTerm = aTerm
			hasAcctTSV = true

		default:
			return false
		}
	}
	// Derive join key column between memberTable (From[0]) and acctTable (From[1]) from ON clause.
	if sub.From[1].On != nil && sub.From[1].On.Expr != nil {
		for _, ot := range flattenAndExprs(sub.From[1].On.Expr, nil) {
			if ot.Kind != sqlast.ExprCompare || ot.Op != sqlast.OpEq || ot.RightPath == nil {
				return false
			}
			c0, ok0 := simplePathKey(ot.Path)
			c1, ok1 := simplePathKey(ot.RightPath)
			if !ok0 || !ok1 || c0 != c1 {
				return false
			}
			if c0 != p.scopeCol {
				p.memberKeyCol = c0
				p.acctKeyCol = c1
			}
		}
	}
	return hasScope && hasPK && hasAcctTSV && p.memberKeyCol != ""
}

func matchMaterializedCTELateralPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	var p complexRouterPlan
	if sel.With.Recursive || len(sel.With.CTEs) != 1 || len(sel.From) != 2 || len(sel.Columns) != 2 {
		return p, false
	}
	cte := &sel.With.CTEs[0]
	if cte.Materialization != sqlast.CTEMaterialized || cte.Query == nil || sel.From[0].Name != cte.Name {
		return p, false
	}
	lat := &sel.From[1]
	if lat.Join != sqlast.JoinInner || lat.Kind != sqlast.RelationDerived || lat.Lateral == nil || lat.Query == nil {
		return p, false
	}
	if lat.On == nil || lat.On.Expr == nil || lat.On.Expr.Kind != sqlast.ExprConstant || !lat.On.Expr.Value.Bool {
		return p, false
	}
	// Match inner CTE query as a semi-join Top-K shape.
	innerCTE := cte.Query
	if len(innerCTE.From) != 1 || innerCTE.From[0].Kind != sqlast.RelationTable || innerCTE.Where == nil {
		return p, false
	}
	p.parentTable = innerCTE.From[0].Name
	if sel.Columns[0].Path == nil || sel.Columns[1].Path == nil {
		return p, false
	}
	pkCol, ok0 := simplePathKey(sel.Columns[0].Path)
	mkCol, ok1 := simplePathKey(sel.Columns[1].Path)
	if !ok0 || !ok1 {
		return p, false
	}
	p.pkCol = pkCol
	p.memberKeyCol = mkCol
	p.outHeaders = []string{pkCol, mkCol}
	if !matchGreatestOrderLimit(innerCTE, &p) {
		return p, false
	}
	var hasExists bool
	for _, term := range flattenAndExprs(innerCTE.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil ||
				(term.Value.Kind != sqlast.OperandNumber && term.Value.Kind != sqlast.OperandString) {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok || p.scopeCol != "" {
				return p, false
			}
			p.scopeCol = col
			p.scopeVal = term.Value.Text
		case sqlast.ExprIsNull:
			if term.Negated {
				return p, false
			}
			col, ok := simplePathKey(term.Path)
			if !ok {
				return p, false
			}
			p.delCol = col
		case sqlast.ExprExists:
			if term.Negated || hasExists || !matchChildExistsSubquery(term.Subquery, &p) {
				return p, false
			}
			hasExists = true
		default:
			return p, false
		}
	}
	// Verify lateral subquery selects ORDER BY memberKeyCol ASC LIMIT 1 from memberTable.
	lq := lat.Query
	if len(lq.From) != 1 || lq.From[0].Name != p.memberTable || len(lq.OrderBy) != 1 || lq.OrderBy[0].Desc || lq.Limit == nil || lq.Limit.Text != "1" {
		return p, false
	}
	okOrd, ok := simplePathKey(lq.OrderBy[0].Path)
	if !ok || okOrd != p.memberKeyCol || p.scopeCol == "" || !hasExists {
		return p, false
	}
	p.kind = complexKindMaterializedCTELateral
	if len(p.memberVals) != 0 {
		p.memberKeys = make([][]byte, len(p.memberVals))
		for i, mv := range p.memberVals {
			p.memberKeys[i] = appendComplexPairKey(nil, p.scopeVal, mv)
		}
	}
	p.eligible = true
	return p, true
}

func matchSimpleTSQuery(term *sqlast.Expr) (col, lexeme string, ok bool) {
	if term == nil || term.Kind != sqlast.ExprScalarTruth || term.Negated || term.ScalarLeft == nil {
		return "", "", false
	}
	bin := term.ScalarLeft
	if bin.Kind != sqlast.ScalarBinary || bin.Op != sqlast.ScalarTSMatch || bin.Left == nil || bin.Right == nil {
		return "", "", false
	}
	if bin.Left.Kind != sqlast.ScalarPath {
		return "", "", false
	}
	c, ok := simplePathKey(bin.Left.Path)
	if !ok {
		return "", "", false
	}
	fn := bin.Right
	if fn.Kind != sqlast.ScalarFunc || !strings.EqualFold(fn.Value.Text, "to_tsquery") || len(fn.Whens) != 2 {
		return "", "", false
	}
	cfg := fn.Whens[0].Result
	arg := fn.Whens[1].Result
	if cfg == nil || arg == nil || cfg.Kind != sqlast.ScalarLiteral || arg.Kind != sqlast.ScalarLiteral {
		return "", "", false
	}
	if !strings.EqualFold(cfg.Value.Text, "simple") {
		return "", "", false
	}
	tok := strings.TrimSpace(strings.ToLower(arg.Value.Text))
	if tok == "" || strings.ContainsAny(tok, "&|!<>()*:' ") {
		return "", "", false
	}
	return c, tok, true
}

func matchDriverIsNotTrue(term *sqlast.Expr) (string, bool) {
	if term == nil || term.Kind != sqlast.ExprScalarTruth || !term.Negated || term.ScalarLeft == nil {
		return "", false
	}
	sc := term.ScalarLeft
	if sc.Kind != sqlast.ScalarCase || len(sc.Whens) != 1 || sc.Else == nil {
		return "", false
	}
	arm := sc.Whens[0]
	if arm.Predicate == nil || arm.Predicate.Kind != sqlast.ExprScalarTruth || arm.Predicate.Negated || arm.Predicate.ScalarLeft == nil {
		return "", false
	}
	if arm.Predicate.ScalarLeft.Kind != sqlast.ScalarPath {
		return "", false
	}
	if arm.Result == nil || arm.Result.Kind != sqlast.ScalarLiteral || !arm.Result.Value.Bool {
		return "", false
	}
	if sc.Else.Kind != sqlast.ScalarLiteral || sc.Else.Value.Bool {
		return "", false
	}
	return simplePathKey(arm.Predicate.ScalarLeft.Path)
}

func parseFlatJSONObject(raw string) ([]complexKV, bool) {
	var dec complexFlatKVDecoder
	if err := vibejson.Unmarshal(byteview.Bytes(raw), &dec); err != nil {
		return nil, false
	}
	return dec.out, true
}

func flattenAndExprs(e *sqlast.Expr, dst []*sqlast.Expr) []*sqlast.Expr {
	if e == nil {
		return dst
	}
	if e.Kind == sqlast.ExprAnd {
		for _, k := range e.Kids {
			dst = flattenAndExprs(k, dst)
		}
		return dst
	}
	return append(dst, e)
}

func simplePathKey(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
		return "", false
	}
	return p.Segments[0].Key, true
}

func lookupCorrKey(spec *sqlast.CorrelationSpec, rp *sqlast.PathExpr) (string, bool) {
	if spec == nil || rp == nil {
		return "", false
	}
	for _, ref := range spec.References {
		if ref.Path == rp && ref.Binding >= 0 && ref.Binding < len(spec.Bindings) {
			b := spec.Bindings[ref.Binding]
			if b.Depth == 1 && b.Source == 0 && len(b.Segments) == 1 && !b.Segments[0].IsIndex && b.Segments[0].Key != "" {
				return b.Segments[0].Key, true
			}
			return "", false
		}
	}
	return "", false
}

// ============================================================================
// General Decorrelated Semi-Join + FTS Top-K Plan (cost-based BP128 vs index)
// ============================================================================

const (
	semiJoinFTSMaxCacheEntries = 16
	semiJoinFTSMaxOutCols      = 8
)

type semiJoinKeySet struct {
	strSet *bytemap.Set
	intSet *bytemap.Set
}

func (s *semiJoinKeySet) len() int {
	n := 0
	if s.intSet != nil {
		n += s.intSet.Len()
	}
	if s.strSet != nil {
		n += s.strSet.Len()
	}
	return n
}

func (s *semiJoinKeySet) containsBytes(raw []byte) bool {
	return s.strSet != nil && s.strSet.Has(raw)
}

func (s *semiJoinKeySet) containsInt(v int64) bool {
	if s.intSet == nil {
		return false
	}
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	return s.intSet.Has(buf[:])
}

type semiJoinCand struct {
	ord [2]semiJoinVal
	out [semiJoinFTSMaxOutCols]semiJoinVal
}

func semiJoinCandCompare(a, b *semiJoinCand, sj *semiJoinFTSPlan) int {
	c := compareSemiJoinOrder(a.ord[0], b.ord[0], sj.ord[0].desc, sj.ord[0].nullsFirst)
	if c != 0 || sj.ordCount < 2 {
		return c
	}
	return compareSemiJoinOrder(a.ord[1], b.ord[1], sj.ord[1].desc, sj.ord[1].nullsFirst)
}

// semiJoinHeap maintains the best K candidates with the WORST kept candidate at index 0.
type semiJoinHeap struct {
	items []semiJoinCand
	sj    *semiJoinFTSPlan
	capK  int
}

func (h *semiJoinHeap) full() bool { return h.capK > 0 && len(h.items) >= h.capK }

func (h *semiJoinHeap) ordRejects(ord0 semiJoinVal) bool {
	if !h.full() {
		return false
	}
	c := compareSemiJoinOrder(ord0, h.items[0].ord[0], h.sj.ord[0].desc, h.sj.ord[0].nullsFirst)
	return c > 0 || (c == 0 && h.sj.ordCount < 2)
}

func (h *semiJoinHeap) ordPairRejects(ord0, ord1 semiJoinVal) bool {
	if !h.full() {
		return false
	}
	c := compareSemiJoinOrder(ord0, h.items[0].ord[0], h.sj.ord[0].desc, h.sj.ord[0].nullsFirst)
	if c != 0 {
		return c > 0
	}
	if h.sj.ordCount < 2 {
		return true
	}
	return compareSemiJoinOrder(ord1, h.items[0].ord[1], h.sj.ord[1].desc, h.sj.ord[1].nullsFirst) >= 0
}

func (h *semiJoinHeap) push(cand semiJoinCand) {
	if h.capK <= 0 {
		return
	}
	if len(h.items) < h.capK {
		h.items = append(h.items, cand)
		h.siftUp(len(h.items) - 1)
		return
	}
	if semiJoinCandCompare(&cand, &h.items[0], h.sj) >= 0 {
		return
	}
	h.items[0] = cand
	h.siftDown(0)
}

func (h *semiJoinHeap) siftUp(i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if semiJoinCandCompare(&h.items[i], &h.items[p], h.sj) <= 0 {
			break
		}
		h.items[i], h.items[p] = h.items[p], h.items[i]
		i = p
	}
}

func (h *semiJoinHeap) siftDown(i int) {
	n := len(h.items)
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && semiJoinCandCompare(&h.items[r], &h.items[l], h.sj) > 0 {
			worst = r
		}
		if semiJoinCandCompare(&h.items[worst], &h.items[i], h.sj) <= 0 {
			break
		}
		h.items[i], h.items[worst] = h.items[worst], h.items[i]
		i = worst
	}
}

func simpleColumnName(p *sqlast.PathExpr) (string, bool) {
	if p == nil || p.Source != 0 {
		return "", false
	}
	col, ok := simplePathKey(p)
	if !ok || strings.ContainsAny(col, "~/") {
		return "", false
	}
	return col, true
}

func operandToSemiJoinVal(op sqlast.Operand) (semiJoinVal, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return semiJoinVal{kind: sjString, s: op.Text}, true
	case sqlast.OperandNumber:
		if i, err := strconv.ParseInt(op.Text, 10, 64); err == nil {
			return semiJoinVal{kind: sjInt64, i: i}, true
		}
		if f, err := strconv.ParseFloat(op.Text, 64); err == nil {
			return semiJoinVal{kind: sjFloat64, f: f}, true
		}
		return semiJoinVal{}, false
	case sqlast.OperandBool:
		return semiJoinVal{kind: sjBool, b: op.Bool}, true
	default:
		return semiJoinVal{}, false
	}
}

func matchSemiJoinFTSTopKPlan(sel *sqlast.SelectStmt) (complexRouterPlan, bool) {
	var p complexRouterPlan
	if sel == nil || sel.Set != nil || sel.With != nil || sel.Distinct ||
		sel.GroupBy != nil || sel.Having != nil || sel.LockMode != 0 ||
		sel.Correlation != nil || len(sel.Windows) != 0 {
		return p, false
	}
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Where == nil || sel.Limit == nil {
		return p, false
	}
	if len(sel.Columns) < 1 || len(sel.Columns) > semiJoinFTSMaxOutCols {
		return p, false
	}
	if len(sel.OrderBy) < 1 || len(sel.OrderBy) > 2 {
		return p, false
	}
	if sel.Limit.Kind != sqlast.OperandNumber {
		return p, false
	}
	lim, err := strconv.Atoi(sel.Limit.Text)
	if err != nil || lim < 0 {
		return p, false
	}
	off := 0
	if sel.Offset != nil {
		if sel.Offset.Kind != sqlast.OperandNumber {
			return p, false
		}
		off, err = strconv.Atoi(sel.Offset.Text)
		if err != nil || off < 0 {
			return p, false
		}
	}

	sj := &semiJoinFTSPlan{
		parentTable: sel.From[0].Name,
		limit:       lim,
		offset:      off,
		outCols:     make([]string, len(sel.Columns)),
		outHeaders:  make([]string, len(sel.Columns)),
		ordCount:    len(sel.OrderBy),
	}
	for i, c := range sel.Columns {
		if c.Path == nil || c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar != nil {
			return p, false
		}
		col, ok := simpleColumnName(c.Path)
		if !ok {
			return p, false
		}
		sj.outCols[i] = col
		if c.Alias != "" {
			sj.outHeaders[i] = c.Alias
		} else {
			sj.outHeaders[i] = col
		}
	}
	for i, ob := range sel.OrderBy {
		if ob.Scalar != nil || ob.Path == nil {
			return p, false
		}
		col, ok := simpleColumnName(ob.Path)
		if !ok {
			return p, false
		}
		nullsFirst := (ob.Desc && ob.Nulls != sqlast.WindowNullsLast) || (!ob.Desc && ob.Nulls == sqlast.WindowNullsFirst)
		sj.ord[i] = semiJoinOrderCol{col: col, desc: ob.Desc, nullsFirst: nullsFirst}
	}

	var existsExpr *sqlast.Expr
	for _, term := range flattenAndExprs(sel.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.RightPath != nil || term.Subquery != nil || sj.scopeCol != "" {
				return p, false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return p, false
			}
			val, ok := operandToSemiJoinVal(term.Value)
			if !ok || (val.kind != sjInt64 && val.kind != sjFloat64 && val.kind != sjString) {
				return p, false
			}
			sj.scopeCol = col
			sj.scopeVal = val

		case sqlast.ExprIsNull:
			if term.Negated || sj.delCol != "" {
				return p, false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return p, false
			}
			sj.delCol = col

		case sqlast.ExprScalarTruth:
			if term.Negated || sj.tsPlan != nil {
				return p, false
			}
			sc := unwrapScalarCast(term.ScalarLeft)
			if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != sqlast.ScalarTSMatch {
				return p, false
			}
			l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
			if l == nil || r == nil {
				return p, false
			}
			var col string
			var qExpr *sqlast.ScalarExpr
			var ok bool
			if l.Kind == sqlast.ScalarPath {
				col, ok = simpleColumnName(l.Path)
				qExpr = r
			} else if r.Kind == sqlast.ScalarPath {
				col, ok = simpleColumnName(r.Path)
				qExpr = l
			}
			if !ok {
				return p, false
			}
			tsp := parseTSQueryExprPlan(sj.parentTable, "/"+col, qExpr)
			if tsp == nil || tsp.paramOrdinal >= 0 {
				return p, false
			}
			if !buildPGFTSQueryInto(&tsp.constQuery, tsp.builder, tsp.cfg, tsp.constText) {
				return p, false
			}
			tsp.constQueryValid = true
			tsp.constExactBP128 = pgfts.SupportsExactBP128Query(&tsp.constQuery)
			sj.tsvCol = col
			sj.tsPlan = tsp

		case sqlast.ExprExists:
			if term.Negated || term.Subquery == nil || existsExpr != nil {
				return p, false
			}
			existsExpr = term

		default:
			return p, false
		}
	}

	if sj.scopeCol == "" || sj.tsPlan == nil || existsExpr == nil {
		return p, false
	}
	if !matchSemiJoinFTSExists(existsExpr.Subquery, sj) {
		return p, false
	}
	if !compileSemiJoinPointers(sj) {
		return p, false
	}
	sj.queryKey = buildSemiJoinQueryKey(sj)

	p.kind = complexKindSemiJoinFTSTopK
	p.eligible = true
	p.parentTable = sj.parentTable
	p.memberTable = sj.memberTable
	p.limit = sj.limit
	p.offset = sj.offset
	p.outHeaders = sj.outHeaders
	p.sj = sj
	return p, true
}

func matchSemiJoinFTSExists(sub *sqlast.SelectStmt, sj *semiJoinFTSPlan) bool {
	if sub == nil || sub.Set != nil || sub.With != nil || sub.GroupBy != nil ||
		sub.Having != nil || len(sub.OrderBy) != 0 || len(sub.From) != 1 ||
		sub.From[0].Kind != sqlast.RelationTable || sub.Where == nil {
		return false
	}
	sj.memberTable = sub.From[0].Name
	var hasScope, hasJoin, hasKey bool
	for _, term := range flattenAndExprs(sub.Where, nil) {
		switch term.Kind {
		case sqlast.ExprCompare:
			if term.Op != sqlast.OpEq || term.Negated || term.Subquery != nil {
				return false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return false
			}
			if term.RightPath != nil {
				outerCol, bound := lookupCorrKey(sub.Correlation, term.RightPath)
				if !bound || strings.ContainsAny(outerCol, "~/") {
					return false
				}
				if col == sj.scopeCol && outerCol == sj.scopeCol && !hasScope {
					hasScope = true
				} else if !hasJoin {
					sj.memberJoin = col
					sj.parentJoin = outerCol
					hasJoin = true
				} else {
					return false
				}
				continue
			}
			if hasKey {
				return false
			}
			val, ok := operandToSemiJoinVal(term.Value)
			if !ok || (val.kind != sjInt64 && val.kind != sjFloat64 && val.kind != sjString) {
				return false
			}
			sj.memberKey = col
			sj.memberVal = val
			hasKey = true

		case sqlast.ExprIsNull:
			if term.Negated || sj.memberDel != "" {
				return false
			}
			col, ok := simpleColumnName(term.Path)
			if !ok {
				return false
			}
			sj.memberDel = col

		default:
			return false
		}
	}
	return hasScope && hasJoin && hasKey
}

func compileSemiJoinPointers(sj *semiJoinFTSPlan) bool {
	var err error
	if sj.pScopePtr, err = vibejson.CompilePointer("/" + sj.scopeCol); err != nil {
		return false
	}
	if sj.pJoinPtr, err = vibejson.CompilePointer("/" + sj.parentJoin); err != nil {
		return false
	}
	if sj.delCol != "" {
		if sj.pDelPtr, err = vibejson.CompilePointer("/" + sj.delCol); err != nil {
			return false
		}
	}
	if sj.pTSVPtr, err = vibejson.CompilePointer("/" + sj.tsvCol); err != nil {
		return false
	}
	for i := range sj.ordCount {
		if sj.pOrdPtr[i], err = vibejson.CompilePointer("/" + sj.ord[i].col); err != nil {
			return false
		}
	}
	sj.pOutPtr = make([]vibejson.CompiledPointer, len(sj.outCols))
	for i, c := range sj.outCols {
		if sj.pOutPtr[i], err = vibejson.CompilePointer("/" + c); err != nil {
			return false
		}
	}
	if sj.mScopePtr, err = vibejson.CompilePointer("/" + sj.scopeCol); err != nil {
		return false
	}
	if sj.mJoinPtr, err = vibejson.CompilePointer("/" + sj.memberJoin); err != nil {
		return false
	}
	if sj.mKeyPtr, err = vibejson.CompilePointer("/" + sj.memberKey); err != nil {
		return false
	}
	if sj.memberDel != "" {
		if sj.mDelPtr, err = vibejson.CompilePointer("/" + sj.memberDel); err != nil {
			return false
		}
	}
	return true
}

func buildSemiJoinQueryKey(sj *semiJoinFTSPlan) string {
	var b strings.Builder
	b.Grow(160)
	writeStr := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
		b.WriteByte('|')
	}
	writeVal := func(v semiJoinVal) {
		b.WriteByte('0' + byte(v.kind))
		switch v.kind {
		case sjInt64:
			b.WriteString(strconv.FormatInt(v.i, 10))
		case sjFloat64:
			b.WriteString(strconv.FormatFloat(v.f, 'g', -1, 64))
		case sjString:
			writeStr(v.s)
		case sjBool:
			if v.b {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
		}
		b.WriteByte('|')
	}
	writeStr(sj.parentTable)
	writeStr(sj.memberTable)
	writeStr(sj.scopeCol)
	writeVal(sj.scopeVal)
	writeStr(sj.parentJoin)
	writeStr(sj.memberJoin)
	writeStr(sj.delCol)
	writeStr(sj.tsvCol)
	b.WriteByte('0' + byte(sj.tsPlan.builder))
	b.WriteByte('0' + byte(sj.tsPlan.cfg))
	b.WriteByte('|')
	writeStr(sj.tsPlan.constText)
	writeStr(sj.memberKey)
	writeVal(sj.memberVal)
	writeStr(sj.memberDel)
	b.WriteString(strconv.Itoa(sj.ordCount))
	b.WriteByte('|')
	for i := range sj.ordCount {
		writeStr(sj.ord[i].col)
		if sj.ord[i].desc {
			b.WriteByte('D')
		} else {
			b.WriteByte('A')
		}
		if sj.ord[i].nullsFirst {
			b.WriteByte('F')
		} else {
			b.WriteByte('L')
		}
		b.WriteByte('|')
	}
	b.WriteString(strconv.Itoa(sj.limit))
	b.WriteByte(':')
	b.WriteString(strconv.Itoa(sj.offset))
	b.WriteByte('|')
	for _, c := range sj.outCols {
		writeStr(c)
	}
	for _, h := range sj.outHeaders {
		writeStr(h)
	}
	return b.String()
}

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

	// Short-circuit empty LIMIT 0 without scanning anything.
	if sj.limit <= 0 {
		db.mu.RUnlock()
		_ = pSnap.Close()
		_ = mSnap.Close()
		res := &semiJoinFTSResult{
			headers: sj.outHeaders,
			numCols: len(sj.outCols),
			driver:  sj.memberTable,
		}
		storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res)
		return returnSemiJoinFTSResult(cache, res, sj), true, nil
	}

	// Collect allowed join keys from memberTable while pinned snapshot is live.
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
		storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res)
		return returnSemiJoinFTSResult(cache, res, sj), true, nil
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
			storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res)
			return returnSemiJoinFTSResult(cache, res, sj), true, nil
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
	// All BP128 reads finished; release db.mu before scanning pinned pSnap.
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
	storeSemiJoinFTSCache(cache, pTok, mTok, sj.queryKey, res)
	return returnSemiJoinFTSResult(cache, res, sj), true, nil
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
) {
	cache.mu.Lock()
	cur := cache.sjFTS.Load()
	cache.sjFTS.Store(buildSemiJoinFTSCache(pTok, mTok, cur, key, res))
	cache.mu.Unlock()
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
	need := sj.limit + sj.offset
	h := semiJoinHeap{items: make([]semiJoinCand, 0, min(need, 256)), sj: sj, capK: need}
	var docBuf []byte
	var sc semiJoinEvalScratch
	var cands uint64
	for i, k := range keys {
		if i&63 == 0 {
			if ctx.Err() != nil {
				return nil, false
			}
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
	need := sj.limit + sj.offset
	h := semiJoinHeap{items: make([]semiJoinCand, 0, min(need, 256)), sj: sj, capK: need}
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
	need := sj.limit + sj.offset
	h := semiJoinHeap{items: make([]semiJoinCand, 0, min(need, 256)), sj: sj, capK: need}
	var scanScratch []byte
	var sc semiJoinEvalScratch
	var cands uint64
	_, err := pSnap.RangeRawBuffer(scanScratch, func(_, doc []byte) error {
		if cands&255 == 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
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
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			inner := raw[1 : len(raw)-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				return byteview.String(inner) == target.s, nil
			}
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

func unquoteJSONStringBytes(raw, dst []byte) ([]byte, bool, error) {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return append(dst[:0], inner...), true, nil
		}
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
