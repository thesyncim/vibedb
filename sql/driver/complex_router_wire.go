package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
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

type complexTableToken struct {
	name      string
	schemaRev uint64
	pos       storeio.RecoveryPosition
	rowCount  uint64
}

type complexKVSpan struct {
	kOff uint32
	kLen uint32
	vOff uint32
	vLen uint32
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
	numRows        int
	pkArena        string // contiguous backing string for pks[r] / pkVals[r]
	pks            []string
	pkVals         []sqldriver.Value
	deleted        []bool
	boolNames      []string
	boolWordStride int
	boolWords      []uint64 // flat [colIdx*boolWordStride + r>>6]: bit r set iff strictly true
	attrOffs       []uint32
	attrKV         []complexKVSpan
	attrArena      []byte
	minMember      []string
	minMemVals     []sqldriver.Value
	hasMinMem      []bool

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

func populateComplexMemberKeys(p *complexRouterPlan) {
	if len(p.memberVals) == 0 {
		return
	}
	p.memberKeys = make([][]byte, len(p.memberVals))
	for i, mv := range p.memberVals {
		p.memberKeys[i] = appendComplexPairKey(nil, p.scopeVal, mv)
	}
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
	if colIdx < 0 || colIdx >= len(idx.boolNames) {
		return false
	}
	w := int(rank >> 6)
	if w >= idx.boolWordStride {
		return false
	}
	return (idx.boolWords[colIdx*idx.boolWordStride+w] & (uint64(1) << (rank & 63))) != 0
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

	if plan.limit <= 0 {
		rows.ranks = out
		return rows
	}

	var boolIdxs [8]int
	nBool := min(len(plan.notTrueBoolCols), len(boolIdxs))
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
		if nKeys := len(plan.memberKeys); nKeys >= 2 {
			var stackLists [8][]uint32
			var stackPos [8]int
			var lists [][]uint32
			var pos []int
			if nKeys <= len(stackLists) {
				lists = stackLists[:nKeys]
				pos = stackPos[:nKeys]
			} else {
				lists = make([][]uint32, nKeys)
				pos = make([]int, nKeys)
			}
			for i, mk := range plan.memberKeys {
				lists[i], _ = idx.memberLists.Get(mk)
			}
			// Shortest list first for fast two-pointer sorted intersection.
			slices.SortFunc(lists, func(a, b []uint32) int { return len(a) - len(b) })
			base := lists[0]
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
