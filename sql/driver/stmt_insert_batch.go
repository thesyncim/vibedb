package driver

import (
	"context"
	"errors"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibetin/pgfts"
)

// DirectInsertMaxParams bounds the inline parameter count supported by
// Prepared.ExecDirectPGv3InsertBatch.
const DirectInsertMaxParams = 8

// DirectInsertArg holds one bound scalar parameter for
// Prepared.ExecDirectPGv3InsertBatch. TextVal is borrowed for the call only.
type DirectInsertArg struct {
	IntVal  int64
	TextVal []byte
	IsText  bool
}

// DirectInsertRow holds one row of bound scalar parameters for
// Prepared.ExecDirectPGv3InsertBatch.
type DirectInsertRow struct {
	Args [DirectInsertMaxParams]DirectInsertArg
}

const fastInsertBatchInlineCap = 16

type fastInsertBatchScratch struct {
	spec      simpleInsertSpec
	rows      [fastInsertBatchInlineCap]int // the row of each entry
	params    [simpleInsertMaxCols]int      // the parameter of each column, or -1
	tsv       [fastInsertBatchInlineCap]pgfts.TSVector
	tsvArena  []byte
	docArena  []byte
	keyArena  []byte
	docOff    [fastInsertBatchInlineCap]int
	docLen    [fastInsertBatchInlineCap]int
	keyOff    [fastInsertBatchInlineCap]int
	keyLen    [fastInsertBatchInlineCap]int
	keyStrs   [fastInsertBatchInlineCap]string
	typedCols [fastInsertBatchInlineCap][simpleInsertMaxCols]durable.ExactTypedColumn
	typedCnt  [fastInsertBatchInlineCap]int
	entries   [fastInsertBatchInlineCap]durable.TypedInsertEntry
	keysBuf   [fastInsertBatchInlineCap][]byte
	foundBuf  [fastInsertBatchInlineCap]bool
	published [fastInsertBatchInlineCap]bool
	errs      [fastInsertBatchInlineCap]error
}

// bind stores the parameters of row in the spec.
func (sc *fastInsertBatchScratch) bind(row *DirectInsertRow) {
	for i, param := range sc.params[:sc.spec.nCols] {
		if param < 0 {
			continue
		}
		if arg := &row.Args[param]; arg.IsText {
			sc.spec.values[i] = simpleInsertLiteral{kind: simpleInsertLitText, text: byteview.String(arg.TextVal)}
		} else {
			sc.spec.values[i] = simpleInsertLiteral{kind: simpleInsertLitInt, i64: arg.IntVal}
		}
	}
}

func (sc *fastInsertBatchScratch) resetForPool() bool {
	sc.spec = simpleInsertSpec{}
	clear(sc.keyStrs[:])
	clear(sc.keysBuf[:])
	clear(sc.entries[:])
	clear(sc.errs[:])
	clear(sc.published[:])
	for i, n := range sc.typedCnt {
		clear(sc.typedCols[i][:n])
	}
	clear(sc.typedCnt[:])
	sc.docArena = memlife.ReuseBytes(sc.docArena, maxRetainedMultiInsertArena)
	sc.keyArena = memlife.ReuseBytes(sc.keyArena, maxRetainedMultiInsertArena)
	sc.tsvArena = memlife.ReuseBytes(sc.tsvArena, maxRetainedMultiInsertArena)
	return resetInsertVectors(sc.tsv[:])
}

// Bound nested full-text buffers across all rows in a batch.
func resetInsertVectors(vectors []pgfts.TSVector) bool {
	budget := maxRetainedMultiInsertArena
	for i := range vectors {
		v := &vectors[i]
		budget -= cap(v.Arena) + 16*cap(v.Entries) + 2*cap(v.Positions)
		if budget < 0 {
			return false
		}
		v.Reset()
	}
	return true
}

var fastInsertBatchPool = memlife.NewPool[fastInsertBatchScratch](func() *fastInsertBatchScratch {
	return &fastInsertBatchScratch{
		tsvArena: make([]byte, 0, fastInsertBatchInlineCap*128),
		docArena: make([]byte, 0, fastInsertBatchInlineCap*256),
		keyArena: make([]byte, 0, fastInsertBatchInlineCap*32),
	}
}, (*fastInsertBatchScratch).resetForPool)

// ExecDirectPGv3InsertBatch executes K eligible single-row prepared INSERTs
// (INSERT INTO tbl (c1, ..., cN) VALUES ($1, ..., $N)) in one durable
// SubmitTypedInsertBatch wave (one sorted RecoveryJournal PrepareBatch and one
// DataSync). The outcome of rows[i] is stored in outAffected[i] and outErrs[i].
//
// Zero allocations warm for K <= 16. Fails closed (handled=false, err=nil,
// zero side effects) on any ineligible statement shape, non-ASCII text,
// unsupported column type, duplicate PK within the batch, or existing PK on
// disk so the caller reports exact per-row errors via the standard path.
func (p *Prepared) ExecDirectPGv3InsertBatch(
	ctx context.Context,
	rows []DirectInsertRow,
	paramCount int,
	outAffected []int64,
	outErrs []error,
) (handled bool) {
	k := len(rows)
	if k == 0 {
		return true
	}
	c, ins, ok := eligibleForDirectInsertBatch(p, ctx, k, paramCount, len(outAffected), len(outErrs))
	if !ok {
		return false
	}
	db := c.db

	sc := fastInsertBatchPool.Get()
	defer fastInsertBatchPool.Put(sc)

	if !bindDirectInsertSpec(sc, ins, paramCount) {
		return false
	}

	db.mu.RLock()
	if db.closed || db.stageHasNonPGFTSDerivedIndexesLocked(ins.Table) {
		db.mu.RUnlock()
		return false
	}
	t := db.tables.get(ins.Table)
	if t == nil || t.collection == nil || t.meta == nil || t.meta.Schema == nil {
		db.mu.RUnlock()
		return false
	}
	meta := t.meta
	epoch := db.layoutEpoch.Load()
	if !coerceDirectInsertIntArgs(c, sc, meta, epoch, rows, k) {
		db.mu.RUnlock()
		return false
	}
	sc.bind(&rows[0])
	plan, ok := c.simpleInserts.matchOrCompileDirectPlan(&sc.spec, meta, epoch)
	if !ok {
		db.mu.RUnlock()
		return false
	}
	limits, err := t.mutationLimits()
	if err != nil {
		db.mu.RUnlock()
		return false
	}
	if !encodeDirectInsertBatch(sc, t, meta, plan, limits, rows, k) {
		db.mu.RUnlock()
		return false
	}
	if k == 1 && !ins.OnConflictDoNothing {
		return execDirectInsertSingleLocked(db, t, ins, epoch, sc, plan, outAffected, outErrs)
	}
	return execDirectInsertMultiLocked(db, t, ins, sc, plan, k, outAffected, outErrs)
}

func (p *Prepared) eligibleForDirectWrite(ctx context.Context) (*conn, *stmt, bool) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return nil, nil, false
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, false
	}
	s := p.statement
	c := p.session.conn
	if p.session.state != SessionIdle || p.session.current != nil ||
		c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointExecution() != nil || s.mutationCTE || s.mutation == nil ||
		s.explain || s.referencesGraph || s.tempOp || s.hasTempDep ||
		s.portal != nil || s.outputProcedure() != nil || s.views != nil ||
		c.exec.Options.Graph != nil || c.requireDirectWriteAllowed() != nil ||
		c.db == nil || (c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return nil, nil, false
	}
	return c, s, true
}

func eligibleForDirectInsertBatch(p *Prepared, ctx context.Context, k, paramCount, affLen, errsLen int) (*conn, *sqlast.InsertStmt, bool) {
	if k > fastInsertBatchInlineCap || affLen < k || errsLen < k || paramCount < 1 || paramCount > DirectInsertMaxParams {
		return nil, nil, false
	}
	c, s, ok := p.eligibleForDirectWrite(ctx)
	if !ok || c.activeRole != "" || s.tree == nil || s.tree.Kind != sqlast.KindInsert || s.tree.Insert == nil {
		return nil, nil, false
	}
	ins := s.tree.Insert
	if ins.Returning != nil || ins.OnConflictUpdate != nil || ins.ConflictTarget != nil || len(ins.ConflictTargets) != 0 || ins.Source != nil ||
		ins.Overriding != 0 || len(ins.Rows) != 1 || len(ins.Columns) == 0 || len(ins.Columns) > simpleInsertMaxCols ||
		len(ins.Rows[0].Exprs) != 0 || len(ins.Rows[0].Values) != len(ins.Columns) {
		return nil, nil, false
	}
	return c, ins, true
}

func bindDirectInsertSpec(sc *fastInsertBatchScratch, ins *sqlast.InsertStmt, paramCount int) bool {
	spec := &sc.spec
	spec.table = ins.Table
	spec.nCols = len(ins.Columns)
	bound := 0
	for i, col := range ins.Columns {
		if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex {
			return false
		}
		spec.cols[i] = col.Segments[0].Key
		v := &ins.Rows[0].Values[i]
		sc.params[i] = -1
		switch v.Kind {
		case sqlast.OperandParam:
			if v.Ordinal < 0 || v.Ordinal >= paramCount {
				return false
			}
			sc.params[i] = v.Ordinal
			bound++
		case sqlast.OperandNumber:
			n, err := strconv.ParseInt(v.Text, 10, 64)
			if err != nil {
				return false
			}
			spec.values[i] = simpleInsertLiteral{kind: simpleInsertLitInt, i64: n}
		case sqlast.OperandString:
			if v.Type != sqlast.SQLTypeUnknown {
				return false
			}
			spec.values[i] = simpleInsertLiteral{kind: simpleInsertLitText, text: v.Text}
		default:
			return false
		}
	}
	return bound == paramCount
}

// When PGv3 Parse left parameter OIDs unspecified (0), text decimal values
// for integer columns arrive as IsText=true. Coerce them in-place against the
// table schema so both typed and untyped prepared INSERTs hit the fast path.
func coerceDirectInsertIntArgs(c *conn, sc *fastInsertBatchScratch, meta *tableMeta, epoch *catalogLayoutEpoch, rows []DirectInsertRow, k int) bool {
	spec := &sc.spec
	cachedPlan := &c.simpleInserts.directPlan
	colsMatchPlan := directPlanMatchesCols(cachedPlan, spec, meta, epoch)
	for i := range spec.nCols {
		param := sc.params[i]
		if param < 0 || !rows[0].Args[param].IsText {
			continue
		}
		isIntCol := false
		if colsMatchPlan {
			isIntCol = cachedPlan.intCols[i]
		} else {
			for fi := range meta.Schema.Fields {
				if f := &meta.Schema.Fields[fi]; len(f.Path) > 1 && f.Path[1:] == spec.cols[i] {
					isIntCol = fastIntBits(f.SQLType) != 0
					break
				}
			}
		}
		if !isIntCol {
			continue
		}
		for r := range k {
			arg := &rows[r].Args[param]
			if !arg.IsText {
				continue
			}
			v, perr := strconv.ParseInt(byteview.String(arg.TextVal), 10, 64)
			if perr != nil {
				return false
			}
			*arg = DirectInsertArg{IntVal: v}
		}
	}
	return true
}

func appendArenaSlice(arena []byte, start int, out []byte) []byte {
	if cap(arena)-start >= len(out) && len(out) > 0 && &out[0] == &arena[start:cap(arena)][0] {
		return arena[:start+len(out)]
	}
	return append(arena[:start], out...)
}

func encodeDirectInsertBatch(sc *fastInsertBatchScratch, t *table, meta *tableMeta, plan *simpleInsertDirectPlan, limits durable.Options, rows []DirectInsertRow, k int) bool {
	spec := &sc.spec
	vrtSchema := t.collection.TypedTupleSchema()
	hasGen := plan.hasGen
	docArena := sc.docArena[:0]
	keyArena := sc.keyArena[:0]
	tsvArena := sc.tsvArena[:0]
	for r := range k {
		sc.bind(&rows[r])
		docStart := len(docArena)
		keyStart := len(keyArena)
		tsvStart := len(tsvArena)
		var tsvDst *pgfts.TSVector
		if hasGen {
			tsvDst = &sc.tsv[r]
		}
		docOut, keyOut, tsvOut, nTyped, encOK, encErr := encodeDirectInsertRow(
			docArena[docStart:], keyArena[keyStart:], tsvArena[tsvStart:],
			t, vrtSchema, spec, plan, tsvDst, meta.PrimaryKey, limits, &sc.typedCols[r],
		)
		if hasGen {
			tsvArena = appendArenaSlice(tsvArena, tsvStart, tsvOut)
		}
		if !encOK || encErr != nil {
			sc.tsvArena = tsvArena
			return false
		}
		docArena = appendArenaSlice(docArena, docStart, docOut)
		keyArena = appendArenaSlice(keyArena, keyStart, keyOut)
		sc.docOff[r] = docStart
		sc.docLen[r] = len(docArena) - docStart
		sc.keyOff[r] = keyStart
		sc.keyLen[r] = len(keyArena) - keyStart
		sc.typedCnt[r] = nTyped
	}
	sc.docArena = docArena
	sc.keyArena = keyArena
	sc.tsvArena = tsvArena

	// Build keyStrs and reject intra-batch duplicates (fail closed to standard path).
	for r := range k {
		kb := keyArena[sc.keyOff[r] : sc.keyOff[r]+sc.keyLen[r]]
		ks := byteview.String(kb)
		for prev := range r {
			if sc.keyStrs[prev] == ks {
				return false
			}
		}
		sc.keyStrs[r] = ks
		sc.entries[r] = durable.TypedInsertEntry{
			Key:       kb,
			Doc:       docArena[sc.docOff[r] : sc.docOff[r]+sc.docLen[r]],
			TypedCols: sc.typedCols[r][:sc.typedCnt[r]],
		}
	}
	return true
}

func execDirectInsertSingleLocked(db *database, t *table, ins *sqlast.InsertStmt, epoch *catalogLayoutEpoch, sc *fastInsertBatchScratch, plan *simpleInsertDirectPlan, outAffected []int64, outErrs []error) bool {
	entry := &sc.entries[0]
	var tsv *pgfts.TSVector
	if plan.hasGen {
		tsv = &sc.tsv[0]
	}
	retry, err := execDirectInsertSingleRLock(
		db, t, ins.Table, epoch, entry.Key, entry.Doc, entry.TypedCols,
		plan.hasGen, plan.genColPath, tsv,
	)
	if retry {
		return false
	}
	if err != nil {
		outAffected[0], outErrs[0] = 0, err
		return true
	}
	outAffected[0], outErrs[0] = 1, nil
	return true
}

func execDirectInsertMultiLocked(db *database, t *table, ins *sqlast.InsertStmt, sc *fastInsertBatchScratch, plan *simpleInsertDirectPlan, k int, outAffected []int64, outErrs []error) bool {
	col := t.collection
	db.claimTable(t)
	candKeys := sc.keysBuf[:k]
	for r := range k {
		candKeys[r] = sc.entries[r].Key
	}
	foundBuf := sc.foundBuf[:k]
	hasDup, err := checkNoExistingKeys(col, candKeys, foundBuf)
	if err != nil || (!ins.OnConflictDoNothing && hasDup) {
		ack := t.releaseTable()
		db.mu.RUnlock()
		_ = ack.Wait() // nothing was written
		return false
	}
	entries := sc.entries[:0]
	for r := range k {
		outAffected[r], outErrs[r] = 0, nil
		if !foundBuf[r] {
			sc.rows[len(entries)] = r
			entries = append(entries, sc.entries[r])
		}
	}
	before := col.LatestGeneration()
	for i := range entries {
		entries[i].Before = before
	}
	pub := sc.published[:len(entries)]
	col.SubmitTypedInsertBatch(entries, pub, sc.errs[:len(entries)])
	drainNow := false
	anyPub := false
	for i := range entries {
		r := sc.rows[i]
		if err := sc.errs[i]; err == nil {
			outAffected[r] = 1
		} else if !ins.OnConflictDoNothing || !errors.Is(err, store.ErrUniqueIndexViolation) {
			outErrs[r] = mapDurableUniqueConstraintError(err)
		}
		if !pub[i] {
			continue
		}
		anyPub = true
		if !t.conflicts.recordWriteNoActiveAtomic() &&
			db.enqueuePendingConflict(t, entries[i].Key, nil, 0) {
			drainNow = true
		}
	}
	if anyPub {
		db.pgftsOnPutNewTSVEntriesBatchLocked(ins.Table, t, entries, pub, sc.rows[:len(entries)], plan.hasGen, plan.genColPath, sc.tsv[:])
	}
	if err := finishDirectTableWriteRLock(db, t, drainNow); err != nil {
		for r := range k {
			if outErrs[r] == nil {
				outAffected[r], outErrs[r] = 0, err
			}
		}
	}
	return true
}
