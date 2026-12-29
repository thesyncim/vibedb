package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibetin/pgfts"
)

const (
	simpleInsertMaxCols  = 32
	simpleInsertCacheCap = 8

	simpleInsertDirectGenCaps = TableCapHasSchema |
		TableCapNotColumnar |
		TableCapNotMatView |
		TableCapNoCompositePK |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK |
		TableCapNoDefaults |
		TableCapNoIdentity
)

type simpleInsertDirectPlan struct {
	table        string
	nCols        int
	cols         [simpleInsertMaxCols]string
	colKinds     [simpleInsertMaxCols]simpleInsertLiteralKind
	textLimits   [simpleInsertMaxCols]int // the n of a VARCHAR(n) column
	floats       [simpleInsertMaxCols]bool
	intBits      [simpleInsertMaxCols]int // width of an integer column
	intCols      [simpleInsertMaxCols]bool
	meta         *tableMeta
	epoch        *catalogLayoutEpoch
	hasGen       bool
	genColName   string
	genColPath   string
	genSrcIdx    int
	genCfg       pgfts.Config
	vrtSchema    *durable.TypedTupleSchema
	vrtColCount  int
	vrtColIdx    [simpleInsertMaxCols]int
	vrtColKinds  [simpleInsertMaxCols]durable.TypedColumnKind
	vrtPKSpecIdx int // -1 if primary key is not a single named column in spec
	vrtGenColIdx int // -1 if no generated column
}

type simpleInsertTemplate struct {
	table string
	nCols int
	cols  [simpleInsertMaxCols]string
	meta  *tableMeta
	epoch *catalogLayoutEpoch
	stmt  *stmt
}

// TryExecSimpleInsert executes a single-row literal autocommit INSERT
// directly without opening an implicit transaction envelope or running a
// second SQL lexer/prepare pass. Returns handled=false for any statement
// outside the narrow literal contract so callers fall back cleanly.
func (s *Session) TryExecSimpleInsert(ctx context.Context, src string) (int64, bool, error) {
	if s == nil || s.live() != nil || s.state != SessionIdle || s.current != nil || s.conn == nil {
		return 0, false, nil
	}
	res, handled, err := s.conn.tryExecSimpleInsertLiteral(ctx, src)
	if !handled {
		return 0, false, nil
	}
	if err != nil {
		return 0, true, err
	}
	rows, _ := res.RowsAffected()
	return rows, true, nil
}

// simpleInsertCache retains a bounded per-connection set of parameterized
// single-row INSERT statements so repeated ExecContext literal INSERTs on
// tables with secondary indexes or STORED generated columns skip SQL lexing,
// parsing, AST construction, and plan compilation while preserving full
// durability, index maintenance, and constraint semantics.
type simpleInsertCache struct {
	entries    [simpleInsertCacheCap]simpleInsertTemplate
	next       int
	hits       int64
	misses     int64
	directPlan simpleInsertDirectPlan
	tsvScratch pgfts.TSVector
	tsvFmtBuf  []byte
	typedCols  [simpleInsertMaxCols]durable.ExactTypedColumn
}

func (sc *simpleInsertCache) lookup(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) *stmt {
	for i := range sc.entries {
		e := &sc.entries[i]
		if e.stmt == nil || e.meta != meta || e.epoch != epoch || e.nCols != spec.nCols || e.table != spec.table {
			continue
		}
		match := true
		for c := range spec.nCols {
			if e.cols[c] != spec.cols[c] {
				match = false
				break
			}
		}
		if match {
			sc.hits++
			return e.stmt
		}
	}
	return nil
}

func (sc *simpleInsertCache) store(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch, st *stmt) {
	sc.misses++
	slot := -1
	for i := range sc.entries {
		e := &sc.entries[i]
		if e.stmt == nil || e.nCols != spec.nCols || e.table != spec.table {
			continue
		}
		match := true
		for c := range spec.nCols {
			if e.cols[c] != spec.cols[c] {
				match = false
				break
			}
		}
		if match {
			slot = i
			break
		}
	}
	if slot < 0 {
		slot = sc.next
		sc.next = (sc.next + 1) % simpleInsertCacheCap
	}
	if old := sc.entries[slot].stmt; old != nil {
		_ = old.Close()
	}
	e := &sc.entries[slot]
	// The spec borrows the statement text, which may be a reused read buffer.
	e.table = strings.Clone(spec.table)
	e.nCols = spec.nCols
	e.cols = [simpleInsertMaxCols]string{}
	for c := range spec.nCols {
		e.cols[c] = strings.Clone(spec.cols[c])
	}
	e.meta = meta
	e.epoch = epoch
	e.stmt = st
}

func (sc *simpleInsertCache) release() {
	for i := range sc.entries {
		if st := sc.entries[i].stmt; st != nil {
			_ = st.Close()
		}
		sc.entries[i] = simpleInsertTemplate{}
	}
	sc.next = 0
	sc.directPlan = simpleInsertDirectPlan{}
	sc.tsvFmtBuf = nil
	clear(sc.typedCols[:])
}

func (d *database) stageHasNonPGFTSDerivedIndexesLocked(name string) bool {
	return (d.rangeIdx != nil && d.rangeIdx.hasTableEntries(name)) ||
		d.stageHasNonRangePGFTSDerivedIndexesLocked(name)
}

func (d *database) stageHasNonRangePGFTSDerivedIndexesLocked(name string) bool {
	return (d.hnsw != nil && d.hnsw.hasTableIndexes(name)) ||
		(d.trgmIdx != nil && d.trgmIdx.hasTableIndexes(name)) ||
		(d.sparseIdx != nil && d.sparseIdx.hasTableIndexes(name))
}

// parseSimpleToTSVectorGenExpr strictly matches:
//
//	to_tsvector('<cfg>', <ident>)
//
// returning ok=false for any more complex expression so the full SQL engine
// handles it.
func parseSimpleToTSVectorGenExpr(expr string) (pgfts.Config, string, bool) {
	i := skipASCIIWhitespace(expr, 0)
	var ok bool
	if i, ok = matchASCIIKeyword(expr, i, "to_tsvector"); !ok {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, i)
	if i >= len(expr) || expr[i] != '(' {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, i+1)
	if i >= len(expr) || expr[i] != '\'' {
		return 0, "", false
	}
	i++
	cfgStart := i
	for i < len(expr) && expr[i] != '\'' {
		i++
	}
	if i >= len(expr) || expr[i] != '\'' {
		return 0, "", false
	}
	cfg, err := pgfts.ParseConfig(expr[cfgStart:i])
	if err != nil {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, i+1)
	if i >= len(expr) || expr[i] != ',' {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, i+1)
	srcCol, next, ok := scanSimpleIdent(expr, i)
	if !ok {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, next)
	if i >= len(expr) || expr[i] != ')' {
		return 0, "", false
	}
	i = skipASCIIWhitespace(expr, i+1)
	if i != len(expr) {
		return 0, "", false
	}
	return cfg, srcCol, true
}

func directPlanMatchesCols(p *simpleInsertDirectPlan, spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) bool {
	if p.meta != meta || p.epoch != epoch || p.nCols != spec.nCols || p.table != spec.table {
		return false
	}
	for c := range spec.nCols {
		if p.cols[c] != spec.cols[c] {
			return false
		}
	}
	return true
}

func (sc *simpleInsertCache) matchDirectPlan(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) (*simpleInsertDirectPlan, bool) {
	p := &sc.directPlan
	if !directPlanMatchesCols(p, spec, meta, epoch) {
		return nil, false
	}
	for c := range spec.nCols {
		if p.colKinds[c] != spec.values[c].kind {
			return nil, false
		}
	}
	return p, true
}

func (sc *simpleInsertCache) matchOrCompileDirectPlan(
	spec *simpleInsertSpec,
	meta *tableMeta,
	epoch *catalogLayoutEpoch,
) (*simpleInsertDirectPlan, bool) {
	if plan, ok := sc.matchDirectPlan(spec, meta, epoch); ok {
		sc.hits++
		return plan, true
	}
	compiled, ok := spec.compileDirectPlan(meta, epoch)
	if !ok {
		return nil, false
	}
	sc.directPlan = compiled
	sc.misses++
	return &sc.directPlan, true
}

func appendSimpleInsertJSONDoc(dst []byte, spec *simpleInsertSpec, plan *simpleInsertDirectPlan, tsvFmt []byte) []byte {
	dst = append(dst, '{')
	for si := range spec.nCols {
		if si > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, spec.cols[si]...)
		dst = append(dst, '"', ':')
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			dst = strconv.AppendInt(dst, lit.i64, 10)
		} else {
			dst = append(dst, '"')
			dst = append(dst, lit.text...)
			dst = append(dst, '"')
		}
	}
	if plan.hasGen {
		if spec.nCols > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, plan.genColName...)
		dst = append(dst, '"', ':', '"')
		dst = append(dst, tsvFmt...)
		dst = append(dst, '"')
	}
	return append(dst, '}')
}

func fillSimpleInsertTypedCols(dst *[simpleInsertMaxCols]durable.ExactTypedColumn, spec *simpleInsertSpec, plan *simpleInsertDirectPlan, tsvFmt []byte) int {
	nTyped := spec.nCols
	for si := range spec.nCols {
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			dst[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedInt64,
				I64:  lit.i64,
			}
		} else {
			dst[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedText,
				Text: lit.text,
			}
		}
	}
	if plan.hasGen && nTyped < simpleInsertMaxCols {
		dst[nTyped] = durable.ExactTypedColumn{
			Name: plan.genColName,
			Kind: durable.ExactTypedText,
			Text: byteview.String(tsvFmt),
		}
		nTyped++
	}
	return nTyped
}

func (spec *simpleInsertSpec) compileDirectPlan(meta *tableMeta, epoch *catalogLayoutEpoch) (simpleInsertDirectPlan, bool) {
	if meta == nil || meta.Schema == nil || !meta.tableCaps().Has(simpleInsertDirectGenCaps) {
		return simpleInsertDirectPlan{}, false
	}
	// Only exact scalar secondary indexes (maintained atomically by collection.Put) are allowed.
	for i := range meta.Indexes {
		if meta.Indexes[i].Method != "" {
			return simpleInsertDirectPlan{}, false
		}
	}
	fields := meta.Schema.Fields
	if len(fields) == 0 || len(fields) > simpleInsertMaxCols {
		return simpleInsertDirectPlan{}, false
	}
	var specMatched [simpleInsertMaxCols]bool
	var plan simpleInsertDirectPlan
	// The spec borrows the statement text, which may be a reused read buffer.
	plan.table = strings.Clone(spec.table)
	plan.nCols = spec.nCols
	for i := range spec.nCols {
		plan.cols[i] = strings.Clone(spec.cols[i])
		plan.colKinds[i] = spec.values[i].kind
	}
	plan.meta = meta
	plan.epoch = epoch
	plan.genSrcIdx = -1
	plan.vrtPKSpecIdx = -1
	plan.vrtGenColIdx = -1

	var genSrcCol string
	for fi := range fields {
		f := &fields[fi]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			return simpleInsertDirectPlan{}, false
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return simpleInsertDirectPlan{}, false
		}
		if f.GeneratedExpr != "" {
			if plan.hasGen || !eqFoldASCII(f.SQLType, "tsvector") {
				return simpleInsertDirectPlan{}, false
			}
			cfg, srcCol, ok := parseSimpleToTSVectorGenExpr(f.GeneratedExpr)
			if !ok {
				return simpleInsertDirectPlan{}, false
			}
			plan.hasGen = true
			plan.genColName = colName
			plan.genColPath = f.Path
			plan.genCfg = cfg
			genSrcCol = srcCol
			continue
		}
		matched := -1
		for si := range spec.nCols {
			if spec.cols[si] == colName {
				matched = si
				break
			}
		}
		if matched < 0 || specMatched[matched] {
			return simpleInsertDirectPlan{}, false
		}
		specMatched[matched] = true
		lit := &spec.values[matched]
		switch lit.kind {
		case simpleInsertLitInt:
			bits := fastIntBits(f.SQLType)
			kind, _ := classifyTypedSQLType(f.SQLType)
			if f.SQLType != "" && kind != typedFloat8 && bits == 0 {
				return simpleInsertDirectPlan{}, false
			}
			plan.floats[matched] = kind == typedFloat8
			plan.intCols[matched] = bits != 0
			if bits == 0 {
				bits = 64
			}
			plan.intBits[matched] = bits
		case simpleInsertLitText:
			plan.textLimits[matched] = math.MaxInt
			if f.SQLType != "" && !eqFoldASCII(f.SQLType, "text") &&
				!eqFoldASCII(f.SQLType, "varchar") {
				kind, limit := classifyTypedSQLType(f.SQLType)
				if kind != typedVarchar {
					return simpleInsertDirectPlan{}, false
				}
				plan.textLimits[matched] = limit
			}
		default:
			return simpleInsertDirectPlan{}, false
		}
	}
	for si := range spec.nCols {
		if !specMatched[si] {
			return simpleInsertDirectPlan{}, false
		}
	}
	if plan.hasGen {
		for si := range spec.nCols {
			if spec.cols[si] == genSrcCol {
				if spec.values[si].kind != simpleInsertLitText {
					return simpleInsertDirectPlan{}, false
				}
				plan.genSrcIdx = si
				break
			}
		}
		if plan.genSrcIdx < 0 {
			return simpleInsertDirectPlan{}, false
		}
	}
	return plan, true
}

// accepts reports whether the values of spec can be stored as they are. The
// executor reports the others, or stores them another way.
func (p *simpleInsertDirectPlan) accepts(spec *simpleInsertSpec) bool {
	for i := range spec.nCols {
		lit := &spec.values[i]
		if lit.kind != p.colKinds[i] {
			return false
		}
		if lit.kind == simpleInsertLitInt {
			if spare := 64 - p.intBits[i]; lit.i64<<spare>>spare != lit.i64 || p.floats[i] && !isPlainFloatInt(lit.i64) {
				return false
			}
			continue
		}
		if len(lit.text) > p.textLimits[i] || !plainInsertText(lit.text) {
			return false
		}
	}
	return true
}

// plainInsertText reports whether a JSON string holds text as it is.
func plainInsertText[T string | []byte](text T) bool {
	for i := range len(text) {
		if b := text[i]; b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
			return false
		}
	}
	return true
}

// encodeDirectInsertRow encodes a single row (VRT1 or JSON) into docBuf/keyBuf,
// computes its optional generated TSVector into tsvDst/tsvBuf, validates
// document/key bounds, and populates typedDst.
func encodeDirectInsertRow(
	docBuf, keyBuf, tsvBuf []byte,
	t *table,
	vrtSchema *durable.TypedTupleSchema,
	spec *simpleInsertSpec,
	plan *simpleInsertDirectPlan,
	tsvDst *pgfts.TSVector,
	primaryKey string,
	limits durable.Options,
	typedDst *[simpleInsertMaxCols]durable.ExactTypedColumn,
) (doc, key, tsvOut []byte, nTyped int, handled bool, err error) {
	if !plan.accepts(spec) {
		return docBuf, keyBuf, tsvBuf, 0, false, nil
	}
	if plan.hasGen && spec.values[plan.genSrcIdx].kind != simpleInsertLitText {
		return docBuf, keyBuf, tsvBuf, 0, false, nil
	}
	var tsvFmt []byte
	if plan.hasGen {
		pgfts.ToTSVectorBytesInto(tsvDst, plan.genCfg, byteview.Bytes(spec.values[plan.genSrcIdx].text))
		tsvBuf = pgfts.FormatTSVectorAppend(tsvBuf, tsvDst)
		tsvFmt = tsvBuf
		// Fall back cleanly if formatted tsvector ever needs JSON escaping.
		if !plainInsertText(tsvFmt) {
			return docBuf, keyBuf, tsvBuf, 0, false, nil
		}
	}
	var isVRT bool
	if vrtSchema != nil {
		docOut, keyOut, encOK := encodeSimpleInsertVRT1(docBuf, keyBuf, vrtSchema, spec, plan, tsvFmt, primaryKey)
		if encOK {
			isVRT = true
			docBuf = docOut
			keyBuf = keyOut
		}
	}
	if !isVRT {
		docBuf = appendSimpleInsertJSONDoc(docBuf, spec, plan, tsvFmt)
	}
	if len(docBuf) > limits.MaxDocumentBytes {
		return docBuf, keyBuf, tsvBuf, 0, true, durable.ErrDocumentTooLarge
	}
	if !isVRT {
		keyOut, _, kerr := appendDocumentKey(keyBuf, docBuf, primaryKey, t.primary, limits.MaxKeyBytes)
		if kerr != nil {
			return docBuf, keyBuf, tsvBuf, 0, false, nil
		}
		keyBuf = keyOut
	} else if len(keyBuf) > limits.MaxKeyBytes {
		return docBuf, keyBuf, tsvBuf, 0, false, nil
	}
	nTyped = fillSimpleInsertTypedCols(typedDst, spec, plan, tsvFmt)
	return docBuf, keyBuf, tsvBuf, nTyped, true, nil
}

// prepareSimpleInsertRow encodes a single-row literal INSERT (VRT1 or JSON),
// computes its optional generated TSVector, validates document/key bounds, and
// populates c.simpleInserts.typedCols.
func (c *conn) prepareSimpleInsertRow(
	t *table,
	spec *simpleInsertSpec,
	plan *simpleInsertDirectPlan,
) (doc, key []byte, tsv *pgfts.TSVector, nTyped int, handled bool, err error) {
	limits, err := t.mutationLimits()
	if err != nil {
		return nil, nil, nil, 0, true, err
	}
	if plan.hasGen {
		tsv = &c.simpleInserts.tsvScratch
	}
	doc, key, tsvFmt, nTyped, handled, err := encodeDirectInsertRow(
		c.flatInsertBuf[:0], c.insertKeyRaw[:0], c.simpleInserts.tsvFmtBuf[:0],
		t, t.collection.TypedTupleSchema(), spec, plan, tsv, t.meta.PrimaryKey, limits, &c.simpleInserts.typedCols,
	)
	c.flatInsertBuf = doc
	c.insertKeyRaw = key
	if plan.hasGen {
		c.simpleInserts.tsvFmtBuf = tsvFmt
	}
	if !handled || err != nil {
		return nil, nil, nil, 0, handled, err
	}
	return doc, key, tsv, nTyped, true, nil
}

// execDirectInsertSingleRLock runs a single-row direct INSERT while holding
// d.mu.RLock. It drops d.mu.RLock before returning whenever retry is false.
func execDirectInsertSingleRLock(
	d *database,
	t *table,
	tableName string,
	epoch *catalogLayoutEpoch,
	key, doc []byte,
	typedCols []durable.ExactTypedColumn,
	hasGen bool,
	genColPath string,
	tsv *pgfts.TSVector,
) (retry bool, err error) {
	if t.directCombiner.shouldQueue(t) {
		req := directWriteReqPool.Get()
		req.kind = directWriteInsert
		req.tableName = tableName
		req.epoch = epoch
		req.key = key
		req.doc = doc
		req.typedCols = typedCols
		req.hasGen = hasGen
		req.genColPath = genColPath
		if hasGen {
			req.tsv = tsv
		}
		_, _, retry, derr := d.submitDirectWrite(t, req)
		if retry {
			return true, nil
		}
		if derr != nil {
			return false, mapDurableUniqueConstraintError(derr)
		}
		return false, nil
	}
	// shouldQueue succeeded in t.claim.TryLock(); hold table directly.
	col := t.collection
	d.mu.list(col)
	col.HoldAcks()
	drainNow := false
	found, err := col.LatestContainsKey(key)
	if err == nil && found {
		err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	if err == nil {
		before := col.LatestGeneration()
		_, err = col.PutWithTypedColumns(key, doc, typedCols)
		if collectionMutationPublished(col, before, err) {
			if !t.conflicts.recordWriteNoActiveAtomic() {
				drainNow = d.enqueuePendingConflict(t, key, nil, 0)
			}
			if hasGen {
				d.pgftsOnPutNewTSVLocked(tableName, t, key, genColPath, tsv, doc)
			} else {
				d.pgftsOnPutNewTSVLocked(tableName, t, key, "", nil, doc)
			}
		}
	}
	ack := t.releaseTable()
	d.mu.RUnlock()
	if drainNow {
		d.mu.Lock()
		d.drainPendingConflictsLocked()
		d.mu.Unlock()
	}
	if ackErr := ack.Wait(); err == nil {
		err = ackErr
	}
	if err != nil {
		return false, mapDurableUniqueConstraintError(err)
	}
	return false, nil
}

// tryExecSimpleInsertWithGenLocked executes a single-row literal INSERT on a
// table with exact scalar secondary indexes and/or a single STORED
// to_tsvector('<cfg>', <col>) generated column directly against
// t.collection.Put (preserving full F_FULLFSYNC durability and exact unique/PK
// checks) and updates PGFTS BP128DeltaOverlay directly with the already-built
// TSVector (zero SQL re-parse, zero JSON re-parse, zero keyToDocID allocation).
func (c *conn) tryExecSimpleInsertWithGenLocked(ctx context.Context, d *database, t *table, spec *simpleInsertSpec) (sqldriver.Result, bool, error) {
	if c.activeRole != "" || t.collection == nil || d.stageHasNonPGFTSDerivedIndexesLocked(spec.table) {
		return nil, false, nil
	}
	plan, ok := c.simpleInserts.matchOrCompileDirectPlan(spec, t.meta, d.layoutEpoch.Load())
	if !ok {
		return nil, false, nil
	}
	buf, key, tsv, nTyped, handled, err := c.prepareSimpleInsertRow(t, spec, plan)
	if !handled || err != nil {
		return nil, handled, err
	}
	found, err := t.collection.LatestContainsKey(key)
	if err != nil {
		return nil, true, err
	}
	if found {
		return nil, true, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	before := t.collection.Generation()
	_, putErr := t.collection.PutWithTypedColumns(key, buf, c.simpleInserts.typedCols[:nTyped])
	if !collectionMutationPublished(t.collection, before, putErr) {
		return nil, true, mapDurableUniqueConstraintError(putErr)
	}
	var conflictKey [1]string
	conflictKey[0] = byteview.String(key)
	t.conflicts.recordKeys(conflictKey[:])
	if plan.hasGen {
		d.pgftsOnPutNewTSVLocked(spec.table, t, key, plan.genColPath, tsv, buf)
	} else {
		d.pgftsOnPutNewTSVLocked(spec.table, t, key, "", nil, buf)
	}
	return affectedResult(1), true, mapDurableUniqueConstraintError(putErr)
}

// tryExecSimpleInsertWithGenRLock is the concurrent RLock counterpart of
// tryExecSimpleInsertWithGenLocked. It expects the caller to hold d.mu.RLock
// and always releases d.mu.RLock before returning when handled=true (or sets
// *rlockHeld=false). Same-key duplicate-PK checks are serialized by
// inflightKeyShards, and d.mu.RLock is dropped across PutWithTypedColumns so
// concurrent writers never convoy on sync.RWMutex during DataSync.
func (c *conn) tryExecSimpleInsertWithGenRLock(
	ctx context.Context,
	d *database,
	t *table,
	spec *simpleInsertSpec,
) (res sqldriver.Result, handled bool, retry bool, err error) {
	if c.activeRole != "" || t.collection == nil || d.stageHasNonPGFTSDerivedIndexesLocked(spec.table) {
		return nil, false, false, nil
	}
	epoch := d.layoutEpoch.Load()
	plan, ok := c.simpleInserts.matchOrCompileDirectPlan(spec, t.meta, epoch)
	if !ok {
		return nil, false, false, nil
	}
	buf, key, tsv, nTyped, encHandled, encErr := c.prepareSimpleInsertRow(t, spec, plan)
	if encErr != nil {
		d.mu.RUnlock()
		return nil, true, false, encErr
	}
	if !encHandled {
		return nil, false, false, nil
	}
	retry, derr := execDirectInsertSingleRLock(
		d, t, plan.table, epoch, key, buf, c.simpleInserts.typedCols[:nTyped],
		plan.hasGen, plan.genColPath, tsv,
	)
	if retry {
		return nil, false, true, nil
	}
	if derr != nil {
		return nil, true, false, derr
	}
	return affectedResult(1), true, false, nil
}
