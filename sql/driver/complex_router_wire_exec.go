package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"io"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

// complexRouterRows implements sqldriver.Rows with zero per-query allocations
// when recycled through conn.complexRowSlot.
type complexRouterRows struct {
	cache   *complexDBCache
	conn    *conn
	idx     *complexSnapIndex
	sjRes   *semiJoinFTSResult
	headers []string
	ranks   []uint32
	pos     int
	withMin bool
	closed  bool
	ra      resolvedComplexArgs
}

func (r *complexRouterRows) Columns() []string { return r.headers }

func (r *complexRouterRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.idx = nil
	r.sjRes = nil
	// Headers borrow the plan. Keep only a bounded, scalar result buffer
	// after returning the row slot to the owning connection.
	r.headers = nil
	r.ranks = memlife.ReuseCap(r.ranks, 16<<10)
	if c := r.conn; c != nil {
		r.conn = nil
		c.complexRowSlot = r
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
	if r.closed {
		return io.EOF
	}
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

func (c *conn) acquireComplexRowSlot() *complexRouterRows {
	if c == nil {
		return &complexRouterRows{}
	}
	if rows := c.complexRowSlot; rows != nil {
		c.complexRowSlot = nil
		rows.conn = c
		return rows
	}
	return &complexRouterRows{conn: c}
}

func (c *conn) releaseComplexRowSlot(rows *complexRouterRows) {
	if c == nil || rows == nil {
		return
	}
	rows.closed = true
	rows.idx = nil
	rows.sjRes = nil
	rows.headers = nil
	rows.ranks = memlife.ReuseCap(rows.ranks, 16<<10)
	rows.conn = nil
	c.complexRowSlot = rows
}

func (s *stmt) checkComplexRouterReady(ctx context.Context, args []any) error {
	if err := s.conn.usable(ctx); err != nil {
		clear(args)
		return err
	}
	if s.conn.open {
		clear(args)
		return errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return err
	}
	return nil
}

func (s *stmt) tryExecComplexRouterQuery(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.pointExecution() != nil ||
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
			s.complexPlan = &ineligibleComplexRouterPlan
			return nil, false, nil
		}
		planCopy := matched
		plan = &planCopy
		s.complexPlan = plan
	}
	if !plan.eligible {
		return nil, false, nil
	}
	if err := s.checkComplexRouterReady(ctx, args); err != nil {
		return nil, true, err
	}
	if plan.kind == complexKindSemiJoinFTSTopK && plan.sj != nil {
		if len(args) != 0 {
			return nil, false, nil
		}
		return s.tryExecSemiJoinFTSTopK(ctx, plan.sj)
	}
	c := s.conn
	db := c.db
	cache := db.complexCache()
	var raPtr *resolvedComplexArgs
	var rows *complexRouterRows
	if plan.hasParams {
		rows = c.acquireComplexRowSlot()
		if !plan.resolveArgs(args, &rows.ra) {
			c.releaseComplexRowSlot(rows)
			return nil, false, nil
		}
		raPtr = &rows.ra
	} else if len(args) != 0 {
		return nil, false, nil
	}

	db.mu.RLock()
	pt := db.tables.get(plan.parentTable)
	mt := db.tables.get(plan.memberTable)
	var at *table
	if plan.acctTable != "" {
		at = db.tables.get(plan.acctTable)
	}
	if !pt.isComplexRouterSource() || !mt.isComplexRouterSource() ||
		(plan.acctTable != "" && !at.isComplexRouterSource()) {
		db.mu.RUnlock()
		c.releaseComplexRowSlot(rows)
		return nil, false, nil
	}
	pTok := pt.complexToken(plan.parentTable)
	mTok := mt.complexToken(plan.memberTable)
	var aTok complexTableToken
	if at != nil {
		aTok = at.complexToken(plan.acctTable)
	}
	idx := cache.snap.Load()
	if idx.matchesSchemaAndTokens(plan, pTok, mTok, aTok) {
		db.mu.RUnlock()
		if rows == nil {
			rows = c.acquireComplexRowSlot()
		}
		return cache.execOnIndexWithRows(idx, plan, raPtr, rows), true, nil
	}
	// Take durable snapshots under RLock so build runs completely lock-free.
	pSnap, err := pt.collection.Snapshot()
	if err != nil {
		db.mu.RUnlock()
		c.releaseComplexRowSlot(rows)
		return nil, false, nil
	}
	mSnap, err := mt.collection.Snapshot()
	if err != nil {
		_ = pSnap.Close()
		db.mu.RUnlock()
		c.releaseComplexRowSlot(rows)
		return nil, false, nil
	}
	var aSnap *durable.Snapshot
	if at != nil {
		aSnap, err = at.collection.Snapshot()
		if err != nil {
			_ = pSnap.Close()
			_ = mSnap.Close()
			db.mu.RUnlock()
			c.releaseComplexRowSlot(rows)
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
		built, berr := plan.buildSnapIndex(pMeta, mMeta, aMeta, pTok, mTok, aTok, pSnap, mSnap, aSnap)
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
		c.releaseComplexRowSlot(rows)
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		c.releaseComplexRowSlot(rows)
		return nil, true, err
	}
	if rows == nil {
		rows = c.acquireComplexRowSlot()
	}
	return cache.execOnIndexWithRows(idx, plan, raPtr, rows), true, nil
}

func (cache *complexDBCache) execOnIndexWithRows(idx *complexSnapIndex, plan *complexRouterPlan, ra *resolvedComplexArgs, rows *complexRouterRows) *complexRouterRows {
	if rows == nil {
		rows = &complexRouterRows{}
	}
	rows.closed = false
	rows.idx = idx
	rows.headers = plan.outHeaders
	rows.pos = 0
	rows.withMin = plan.kind == complexKindMaterializedCTELateral
	out := rows.ranks[:0]

	limit := plan.limit
	offset := plan.offset
	if ra != nil {
		limit = ra.limit
		offset = ra.offset
	}
	if limit <= 0 {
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
		if skipped < offset {
			skipped++
			return len(out) < limit
		}
		out = append(out, rk)
		return len(out) < limit
	}

	memberKey := func(i int) []byte {
		if ra != nil {
			return ra.memberKeys[i]
		}
		return plan.memberKeys[i]
	}

	switch plan.kind {
	case complexKindSemiJoin:
		list, _ := idx.memberLists.Get(memberKey(0))
		for _, rk := range list {
			if rowOK(rk) && !emit(rk) {
				break
			}
		}

	case complexKindMaterializedCTELateral:
		list, _ := idx.memberLists.Get(memberKey(0))
		for _, rk := range list {
			if rowOK(rk) && idx.hasMinMem[rk] && !emit(rk) {
				break
			}
		}

	case complexKindMultiMember:
		nKeys := len(plan.memberKeys)
		if ra != nil {
			nKeys = ra.nMembers
		}
		if nKeys >= 2 {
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
			for i := range nKeys {
				lists[i], _ = idx.memberLists.Get(memberKey(i))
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
		var scopeKey []byte
		if ra != nil {
			scopeKey = ra.scope
		} else {
			scopeKey = byteview.Bytes(plan.scopeVal)
		}
		pub, _ := idx.publicLists.Get(scopeKey)
		mem, _ := idx.memberLists.Get(memberKey(0))
		evalSortedUnion(pub, mem, rowOK, emit)

	case complexKindCrossTableOR:
		var pKey, aKey []byte
		if ra != nil {
			pKey = ra.parentKey
			aKey = ra.acctKey
		} else {
			pKey = plan.parentTSVKey
			aKey = plan.acctTSVKey
		}
		pList, _ := idx.parentTSVList.Get(pKey)
		aList, _ := idx.acctTSVList.Get(aKey)
		evalSortedUnion(pList, aList, rowOK, emit)
	}
	rows.ranks = out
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
