package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/pgfts"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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
	table      string
	nCols      int
	cols       [simpleInsertMaxCols]string
	colKinds   [simpleInsertMaxCols]simpleInsertLiteralKind
	textLimits [simpleInsertMaxCols]int // the n of a VARCHAR(n) column
	meta       *tableMeta
	epoch      *catalogLayoutEpoch
	hasGen     bool
	genColName string
	genColPath string
	genSrcIdx  int
	genCfg     pgfts.Config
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
	return (d.hnsw != nil && d.hnsw.hasTableIndexes(name)) ||
		(d.rangeIdx != nil && d.rangeIdx.hasTableEntries(name)) ||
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

func (sc *simpleInsertCache) matchDirectPlan(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) (*simpleInsertDirectPlan, bool) {
	p := &sc.directPlan
	if p.meta != meta || p.epoch != epoch || p.nCols != spec.nCols || p.table != spec.table {
		return nil, false
	}
	for c := range spec.nCols {
		if p.cols[c] != spec.cols[c] || p.colKinds[c] != spec.values[c].kind {
			return nil, false
		}
	}
	return p, true
}

func compileSimpleInsertDirectPlan(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) (simpleInsertDirectPlan, bool) {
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
			if plan.hasGen || !strings.EqualFold(f.SQLType, "tsvector") {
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
			if f.SQLType != "" && !strings.EqualFold(f.SQLType, "int") &&
				!strings.EqualFold(f.SQLType, "integer") &&
				!strings.EqualFold(f.SQLType, "bigint") &&
				!strings.EqualFold(f.SQLType, "smallint") {
				return simpleInsertDirectPlan{}, false
			}
		case simpleInsertLitText:
			plan.textLimits[matched] = math.MaxInt
			if f.SQLType != "" && !strings.EqualFold(f.SQLType, "text") &&
				!strings.EqualFold(f.SQLType, "varchar") {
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
	meta := t.meta
	epoch := d.layoutEpoch.Load()
	plan, ok := c.simpleInserts.matchDirectPlan(spec, meta, epoch)
	if !ok {
		compiled, cok := compileSimpleInsertDirectPlan(spec, meta, epoch)
		if !cok {
			return nil, false, nil
		}
		c.simpleInserts.directPlan = compiled
		c.simpleInserts.misses++
		plan = &c.simpleInserts.directPlan
	} else {
		c.simpleInserts.hits++
	}
	// Verify literal types and ASCII-clean strings for every column on each call.
	for si := range spec.nCols {
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitText {
			if len(lit.text) > plan.textLimits[si] {
				return nil, false, nil
			}
			for k := 0; k < len(lit.text); k++ {
				b := lit.text[k]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return nil, false, nil
				}
			}
		} else if lit.kind != simpleInsertLitInt {
			return nil, false, nil
		}
	}
	if plan.hasGen && spec.values[plan.genSrcIdx].kind != simpleInsertLitText {
		return nil, false, nil
	}

	var tsv *pgfts.TSVector
	var tsvFmt []byte
	if plan.hasGen {
		tsv = &c.simpleInserts.tsvScratch
		pgfts.ToTSVectorBytesInto(tsv, plan.genCfg, byteview.Bytes(spec.values[plan.genSrcIdx].text))
		tsvFmt = pgfts.FormatTSVectorAppend(c.simpleInserts.tsvFmtBuf[:0], tsv)
		c.simpleInserts.tsvFmtBuf = tsvFmt
		// Fall back cleanly if formatted tsvector ever needs JSON escaping.
		for k := 0; k < len(tsvFmt); k++ {
			b := tsvFmt[k]
			if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
				return nil, false, nil
			}
		}
	}

	// Encode pure VRT1 binary tuple directly when schema is attached (zero JSON).
	var buf []byte
	var key []byte
	var isVRT bool
	if vrtSchema := t.collection.TypedTupleSchema(); vrtSchema != nil {
		var encOK bool
		buf, key, encOK = encodeSimpleInsertVRT1(c.flatInsertBuf[:0], c.insertKeyRaw[:0], vrtSchema, spec, plan, tsvFmt, meta.PrimaryKey)
		if encOK {
			isVRT = true
			c.flatInsertBuf = buf
			c.insertKeyRaw = key
		}
	}
	if !isVRT {
		// Encode canonical JSON document directly into reusable connection buffer.
		buf = c.flatInsertBuf[:0]
		buf = append(buf, '{')
		for si := range spec.nCols {
			if si > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			buf = append(buf, spec.cols[si]...)
			buf = append(buf, '"', ':')
			lit := &spec.values[si]
			if lit.kind == simpleInsertLitInt {
				buf = strconv.AppendInt(buf, lit.i64, 10)
			} else {
				buf = append(buf, '"')
				buf = append(buf, lit.text...)
				buf = append(buf, '"')
			}
		}
		if plan.hasGen {
			if spec.nCols > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			buf = append(buf, plan.genColName...)
			buf = append(buf, '"', ':', '"')
			buf = append(buf, tsvFmt...)
			buf = append(buf, '"')
		}
		buf = append(buf, '}')
		c.flatInsertBuf = buf
	}

	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, true, err
	}
	if len(buf) > limits.MaxDocumentBytes {
		return nil, true, durable.ErrDocumentTooLarge
	}
	if !isVRT {
		key, _, err = appendDocumentKey(c.insertKeyRaw[:0], buf, meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
		if err != nil {
			return nil, false, nil
		}
		c.insertKeyRaw = key
	} else if len(key) > limits.MaxKeyBytes {
		return nil, false, nil
	}
	found, err := t.collection.ContainsKey(key)
	if err != nil {
		return nil, true, err
	}
	if found {
		return nil, true, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	before := t.collection.Generation()
	nTyped := spec.nCols
	for si := range spec.nCols {
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			c.simpleInserts.typedCols[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedInt64,
				I64:  lit.i64,
			}
		} else {
			c.simpleInserts.typedCols[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedText,
				Text: lit.text,
			}
		}
	}
	if plan.hasGen && nTyped < simpleInsertMaxCols {
		c.simpleInserts.typedCols[nTyped] = durable.ExactTypedColumn{
			Name: plan.genColName,
			Kind: durable.ExactTypedText,
			Text: byteview.String(tsvFmt),
		}
		nTyped++
	}
	_, putErr := t.collection.PutWithTypedColumns(key, buf, c.simpleInserts.typedCols[:nTyped])
	if !collectionMutationPublished(t.collection, before, putErr) {
		return nil, true, mapDurableUniqueConstraintError(putErr)
	}
	keyStr := string(key)
	var conflictKey [1]string
	conflictKey[0] = keyStr
	t.conflicts.recordKeys(conflictKey[:])
	if plan.hasGen {
		d.pgftsOnPutNewTSVLocked(spec.table, t, keyStr, plan.genColPath, tsv, buf)
	} else {
		d.pgftsOnPutNewTSVLocked(spec.table, t, keyStr, "", nil, buf)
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
	meta := t.meta
	epoch := d.layoutEpoch.Load()
	plan, ok := c.simpleInserts.matchDirectPlan(spec, meta, epoch)
	if !ok {
		compiled, cok := compileSimpleInsertDirectPlan(spec, meta, epoch)
		if !cok {
			return nil, false, false, nil
		}
		c.simpleInserts.directPlan = compiled
		c.simpleInserts.misses++
		plan = &c.simpleInserts.directPlan
	} else {
		c.simpleInserts.hits++
	}
	for si := range spec.nCols {
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitText {
			for k := 0; k < len(lit.text); k++ {
				b := lit.text[k]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return nil, false, false, nil
				}
			}
		} else if lit.kind != simpleInsertLitInt {
			return nil, false, false, nil
		}
	}
	if plan.hasGen && spec.values[plan.genSrcIdx].kind != simpleInsertLitText {
		return nil, false, false, nil
	}

	var tsv *pgfts.TSVector
	var tsvFmt []byte
	if plan.hasGen {
		tsv = &c.simpleInserts.tsvScratch
		pgfts.ToTSVectorBytesInto(tsv, plan.genCfg, byteview.Bytes(spec.values[plan.genSrcIdx].text))
		tsvFmt = pgfts.FormatTSVectorAppend(c.simpleInserts.tsvFmtBuf[:0], tsv)
		c.simpleInserts.tsvFmtBuf = tsvFmt
		for k := 0; k < len(tsvFmt); k++ {
			b := tsvFmt[k]
			if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
				return nil, false, false, nil
			}
		}
	}

	var buf []byte
	var key []byte
	var isVRT bool
	if vrtSchema := t.collection.TypedTupleSchema(); vrtSchema != nil {
		var encOK bool
		buf, key, encOK = encodeSimpleInsertVRT1(c.flatInsertBuf[:0], c.insertKeyRaw[:0], vrtSchema, spec, plan, tsvFmt, meta.PrimaryKey)
		if encOK {
			isVRT = true
			c.flatInsertBuf = buf
			c.insertKeyRaw = key
		}
	}
	if !isVRT {
		buf = c.flatInsertBuf[:0]
		buf = append(buf, '{')
		for si := range spec.nCols {
			if si > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			buf = append(buf, spec.cols[si]...)
			buf = append(buf, '"', ':')
			lit := &spec.values[si]
			if lit.kind == simpleInsertLitInt {
				buf = strconv.AppendInt(buf, lit.i64, 10)
			} else {
				buf = append(buf, '"')
				buf = append(buf, lit.text...)
				buf = append(buf, '"')
			}
		}
		if plan.hasGen {
			if spec.nCols > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			buf = append(buf, plan.genColName...)
			buf = append(buf, '"', ':', '"')
			buf = append(buf, tsvFmt...)
			buf = append(buf, '"')
		}
		buf = append(buf, '}')
		c.flatInsertBuf = buf
	}

	limits, err := tableMutationLimits(t)
	if err != nil {
		d.mu.RUnlock()
		return nil, true, false, err
	}
	if len(buf) > limits.MaxDocumentBytes {
		d.mu.RUnlock()
		return nil, true, false, durable.ErrDocumentTooLarge
	}
	if !isVRT {
		key, _, err = appendDocumentKey(c.insertKeyRaw[:0], buf, meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
		if err != nil {
			return nil, false, false, nil
		}
		c.insertKeyRaw = key
	} else if len(key) > limits.MaxKeyBytes {
		return nil, false, false, nil
	}
	keyStr := byteview.String(key)
	waitCh, acquired := tryAcquireInflightKey(t, keyStr)
	if !acquired {
		d.mu.RUnlock()
		select {
		case <-waitCh:
			return nil, false, true, nil
		case <-ctx.Done():
			return nil, true, false, ctx.Err()
		}
	}
	col := t.collection
	found, err := col.ContainsKey(key)
	if err != nil {
		d.mu.RUnlock()
		releaseInflightKey(t, keyStr)
		return nil, true, false, err
	}
	if found {
		d.mu.RUnlock()
		releaseInflightKey(t, keyStr)
		return nil, true, false, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	nTyped := spec.nCols
	for si := range spec.nCols {
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			c.simpleInserts.typedCols[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedInt64,
				I64:  lit.i64,
			}
		} else {
			c.simpleInserts.typedCols[si] = durable.ExactTypedColumn{
				Name: spec.cols[si],
				Kind: durable.ExactTypedText,
				Text: lit.text,
			}
		}
	}
	if plan.hasGen && nTyped < simpleInsertMaxCols {
		c.simpleInserts.typedCols[nTyped] = durable.ExactTypedColumn{
			Name: plan.genColName,
			Kind: durable.ExactTypedText,
			Text: byteview.String(tsvFmt),
		}
		nTyped++
	}
	before := col.Generation()
	typedCols := c.simpleInserts.typedCols[:nTyped]
	hasGen := plan.hasGen
	genColPath := plan.genColPath
	d.mu.RUnlock()

	published, putErr := col.SubmitTypedInsert(key, buf, typedCols, before)
	drainNow := false
	if published {
		d.mu.RLock()
		if !d.closed && d.tables[spec.table] == t {
			if !t.conflicts.recordWriteNoActiveAtomic() {
				drainNow = enqueuePendingConflict(d, t, string(key), nil, 0)
			}
			if hasGen {
				d.pgftsOnPutNewTSVLocked(spec.table, t, string(key), genColPath, tsv, buf)
			} else {
				d.pgftsOnPutNewTSVLocked(spec.table, t, string(key), "", nil, buf)
			}
		}
		d.mu.RUnlock()
	}
	if drainNow {
		d.mu.Lock()
		d.drainPendingConflictsLocked()
		d.mu.Unlock()
	}
	releaseInflightKey(t, keyStr)
	if !published {
		return nil, true, false, mapDurableUniqueConstraintError(putErr)
	}
	return affectedResult(1), true, false, mapDurableUniqueConstraintError(putErr)
}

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
	tsv       [fastInsertBatchInlineCap]pgfts.TSVector
	tsvArena  []byte
	docArena  []byte
	keyArena  []byte
	docOff    [fastInsertBatchInlineCap]int
	docLen    [fastInsertBatchInlineCap]int
	keyOff    [fastInsertBatchInlineCap]int
	keyLen    [fastInsertBatchInlineCap]int
	keyStrs   [fastInsertBatchInlineCap]string
	lockKeys  [fastInsertBatchInlineCap]string
	typedCols [fastInsertBatchInlineCap][simpleInsertMaxCols]durable.ExactTypedColumn
	typedCnt  [fastInsertBatchInlineCap]int
	entries   [fastInsertBatchInlineCap]durable.TypedInsertEntry
	published [fastInsertBatchInlineCap]bool
	errs      [fastInsertBatchInlineCap]error
}

var fastInsertBatchPool = sync.Pool{
	New: func() any {
		return &fastInsertBatchScratch{
			tsvArena: make([]byte, 0, fastInsertBatchInlineCap*128),
			docArena: make([]byte, 0, fastInsertBatchInlineCap*256),
			keyArena: make([]byte, 0, fastInsertBatchInlineCap*32),
		}
	},
}

// ExecDirectPGv3InsertBatch executes K eligible single-row prepared INSERTs
// (INSERT INTO tbl (c1, ..., cN) VALUES ($1, ..., $N)) in one durable
// SubmitTypedInsertBatch wave (one sorted RecoveryJournal PrepareBatch and one
// DataSync), storing 1 into outAffected[i] for each inserted row.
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
) (handled bool, err error) {
	k := len(rows)
	if k == 0 {
		return true, nil
	}
	if k > fastInsertBatchInlineCap || len(outAffected) < k || paramCount < 1 || paramCount > DirectInsertMaxParams {
		return false, nil
	}
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return false, nil
	}
	s := p.statement
	c := p.session.conn
	if p.session.state != SessionIdle || p.session.current != nil ||
		c.activeRole != "" || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointRead != nil || s.mutationCTE || s.mutation == nil ||
		s.explain || s.referencesGraph || s.tempOp || s.hasTempDep ||
		s.portal != nil || s.outputProcedure() != nil || s.views != nil ||
		c.exec.Options.Graph != nil || c.requireDirectWriteAllowed() != nil ||
		(c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindInsert || s.tree.Insert == nil {
		return false, nil
	}
	ins := s.tree.Insert
	if ins.Returning != nil || ins.HasConflictAction() || ins.Source != nil ||
		ins.Overriding != 0 || len(ins.Rows) != 1 || len(ins.Columns) != paramCount ||
		len(ins.Rows[0].Exprs) != 0 || len(ins.Rows[0].Values) != paramCount {
		return false, nil
	}
	db := c.db
	if db == nil {
		return false, nil
	}

	sc := fastInsertBatchPool.Get().(*fastInsertBatchScratch)
	defer func() {
		clear(sc.keyStrs[:k])
		clear(sc.lockKeys[:k])
		for i := range k {
			clear(sc.typedCols[i][:sc.typedCnt[i]])
			sc.entries[i] = durable.TypedInsertEntry{}
			sc.errs[i] = nil
			sc.published[i] = false
		}
		sc.docArena = sc.docArena[:0]
		sc.keyArena = sc.keyArena[:0]
		sc.tsvArena = sc.tsvArena[:0]
		fastInsertBatchPool.Put(sc)
	}()

	spec := &sc.spec
	spec.table = ins.Table
	spec.nCols = paramCount
	for i := range paramCount {
		col := ins.Columns[i]
		if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex {
			return false, nil
		}
		v := &ins.Rows[0].Values[i]
		if v.Kind != sqlast.OperandParam || v.Ordinal != i {
			return false, nil
		}
		spec.cols[i] = col.Segments[0].Key
		arg := &rows[0].Args[i]
		if arg.IsText {
			spec.values[i].kind = simpleInsertLitText
			spec.values[i].text = byteview.String(arg.TextVal)
		} else {
			spec.values[i].kind = simpleInsertLitInt
			spec.values[i].i64 = arg.IntVal
		}
	}
	// All rows in the batch must share the exact same scalar type pattern.
	for r := 1; r < k; r++ {
		for i := range paramCount {
			if rows[r].Args[i].IsText != rows[0].Args[i].IsText {
				return false, nil
			}
		}
	}
	// Verify every text parameter is ASCII-clean (no control/quote/backslash/non-ASCII).
	for r := range k {
		for i := range paramCount {
			arg := &rows[r].Args[i]
			if !arg.IsText {
				continue
			}
			for j := range arg.TextVal {
				b := arg.TextVal[j]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return false, nil
				}
			}
		}
	}

	db.mu.RLock()
	if db.closed || db.stageHasNonPGFTSDerivedIndexesLocked(ins.Table) {
		db.mu.RUnlock()
		return false, nil
	}
	t := db.tables[ins.Table]
	if t == nil || t.collection == nil || t.meta == nil || t.meta.Schema == nil {
		db.mu.RUnlock()
		return false, nil
	}
	meta := t.meta
	// When PGv3 Parse left parameter OIDs unspecified (0), text decimal values
	// for integer columns arrive as IsText=true. Coerce them in-place against the
	// table schema so both typed and untyped prepared INSERTs hit the fast path.
	for i := range paramCount {
		if !rows[0].Args[i].IsText {
			continue
		}
		colPath := "/" + spec.cols[i]
		isIntCol := false
		for fi := range meta.Schema.Fields {
			f := &meta.Schema.Fields[fi]
			if f.Path == colPath {
				if strings.EqualFold(f.SQLType, "int") ||
					strings.EqualFold(f.SQLType, "integer") ||
					strings.EqualFold(f.SQLType, "bigint") ||
					strings.EqualFold(f.SQLType, "smallint") {
					isIntCol = true
				}
				break
			}
		}
		if !isIntCol {
			continue
		}
		for r := range k {
			v, perr := strconv.ParseInt(byteview.String(rows[r].Args[i].TextVal), 10, 64)
			if perr != nil {
				db.mu.RUnlock()
				return false, nil
			}
			rows[r].Args[i] = DirectInsertArg{IntVal: v}
		}
		spec.values[i].kind = simpleInsertLitInt
		spec.values[i].i64 = rows[0].Args[i].IntVal
		spec.values[i].text = ""
	}
	epoch := db.layoutEpoch.Load()
	plan, ok := c.simpleInserts.matchDirectPlan(spec, meta, epoch)
	if !ok {
		compiled, cok := compileSimpleInsertDirectPlan(spec, meta, epoch)
		if !cok {
			db.mu.RUnlock()
			return false, nil
		}
		c.simpleInserts.directPlan = compiled
		c.simpleInserts.misses++
		plan = &c.simpleInserts.directPlan
	} else {
		c.simpleInserts.hits++
	}
	if plan.hasGen && rows[0].Args[plan.genSrcIdx].IsText == false {
		db.mu.RUnlock()
		return false, nil
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		db.mu.RUnlock()
		return true, err
	}
	col := t.collection
	vrtSchema := col.TypedTupleSchema()
	before := col.Generation()
	hasGen := plan.hasGen
	genColPath := plan.genColPath

	docArena := sc.docArena[:0]
	keyArena := sc.keyArena[:0]
	tsvArena := sc.tsvArena[:0]
	for r := range k {
		for i := range paramCount {
			arg := &rows[r].Args[i]
			if arg.IsText {
				spec.values[i].kind = simpleInsertLitText
				spec.values[i].text = byteview.String(arg.TextVal)
			} else {
				spec.values[i].kind = simpleInsertLitInt
				spec.values[i].i64 = arg.IntVal
			}
		}
		var tsvFmt []byte
		if hasGen {
			tsv := &sc.tsv[r]
			pgfts.ToTSVectorBytesInto(tsv, plan.genCfg, rows[r].Args[plan.genSrcIdx].TextVal)
			tsvStart := len(tsvArena)
			tsvArena = pgfts.FormatTSVectorAppend(tsvArena, tsv)
			tsvFmt = tsvArena[tsvStart:]
			for j := range tsvFmt {
				b := tsvFmt[j]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					sc.tsvArena = tsvArena
					db.mu.RUnlock()
					return false, nil
				}
			}
		}
		docStart := len(docArena)
		keyStart := len(keyArena)
		var isVRT bool
		if vrtSchema != nil {
			var docOut, keyOut []byte
			var encOK bool
			docOut, keyOut, encOK = encodeSimpleInsertVRT1(docArena[docStart:], keyArena[keyStart:], vrtSchema, spec, plan, tsvFmt, meta.PrimaryKey)
			if encOK {
				isVRT = true
				if cap(docArena)-docStart >= len(docOut) && len(docOut) > 0 && &docOut[0] == &docArena[docStart:cap(docArena)][0] {
					docArena = docArena[:docStart+len(docOut)]
				} else {
					docArena = append(docArena[:docStart], docOut...)
				}
				if cap(keyArena)-keyStart >= len(keyOut) && len(keyOut) > 0 && &keyOut[0] == &keyArena[keyStart:cap(keyArena)][0] {
					keyArena = keyArena[:keyStart+len(keyOut)]
				} else {
					keyArena = append(keyArena[:keyStart], keyOut...)
				}
			}
		}
		if !isVRT {
			docArena = append(docArena, '{')
			for si := range paramCount {
				if si > 0 {
					docArena = append(docArena, ',')
				}
				docArena = append(docArena, '"')
				docArena = append(docArena, spec.cols[si]...)
				docArena = append(docArena, '"', ':')
				if spec.values[si].kind == simpleInsertLitInt {
					docArena = strconv.AppendInt(docArena, spec.values[si].i64, 10)
				} else {
					docArena = append(docArena, '"')
					docArena = append(docArena, spec.values[si].text...)
					docArena = append(docArena, '"')
				}
			}
			if hasGen {
				if paramCount > 0 {
					docArena = append(docArena, ',')
				}
				docArena = append(docArena, '"')
				docArena = append(docArena, plan.genColName...)
				docArena = append(docArena, '"', ':', '"')
				docArena = append(docArena, tsvFmt...)
				docArena = append(docArena, '"')
			}
			docArena = append(docArena, '}')
			keyOut, _, kerr := appendDocumentKey(keyArena[keyStart:], docArena[docStart:], meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
			if kerr != nil {
				db.mu.RUnlock()
				return false, nil
			}
			keyArena = append(keyArena[:keyStart], keyOut...)
		}
		docLen := len(docArena) - docStart
		keyLen := len(keyArena) - keyStart
		if docLen > limits.MaxDocumentBytes || keyLen > limits.MaxKeyBytes {
			db.mu.RUnlock()
			return false, nil
		}
		sc.docOff[r] = docStart
		sc.docLen[r] = docLen
		sc.keyOff[r] = keyStart
		sc.keyLen[r] = keyLen

		nTyped := paramCount
		for si := range paramCount {
			lit := &spec.values[si]
			if lit.kind == simpleInsertLitInt {
				sc.typedCols[r][si] = durable.ExactTypedColumn{
					Name: spec.cols[si],
					Kind: durable.ExactTypedInt64,
					I64:  lit.i64,
				}
			} else {
				sc.typedCols[r][si] = durable.ExactTypedColumn{
					Name: spec.cols[si],
					Kind: durable.ExactTypedText,
					Text: lit.text,
				}
			}
		}
		if hasGen && nTyped < simpleInsertMaxCols {
			sc.typedCols[r][nTyped] = durable.ExactTypedColumn{
				Name: plan.genColName,
				Kind: durable.ExactTypedText,
				Text: byteview.String(tsvFmt),
			}
			nTyped++
		}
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
				db.mu.RUnlock()
				return false, nil
			}
		}
		sc.keyStrs[r] = ks
		sc.entries[r] = durable.TypedInsertEntry{
			Key:       kb,
			Doc:       docArena[sc.docOff[r] : sc.docOff[r]+sc.docLen[r]],
			TypedCols: sc.typedCols[r][:sc.typedCnt[r]],
			Before:    before,
		}
	}

	acquired := 0
	releaseAll := func() {
		for i := range acquired {
			releaseInflightKey(t, sc.lockKeys[i])
		}
	}
	for r := range k {
		ks := sc.keyStrs[r]
		_, gotLock := tryAcquireInflightKey(t, ks)
		if !gotLock {
			releaseAll()
			db.mu.RUnlock()
			return false, nil
		}
		sc.lockKeys[acquired] = ks
		acquired++
		found, cerr := col.ContainsKey(sc.entries[r].Key)
		if cerr != nil {
			releaseAll()
			db.mu.RUnlock()
			return true, cerr
		}
		if found {
			releaseAll()
			db.mu.RUnlock()
			return false, nil
		}
	}
	db.mu.RUnlock()

	col.SubmitTypedInsertBatch(sc.entries[:k], sc.published[:k], sc.errs[:k])

	drainNow := false
	var firstErr error
	db.mu.RLock()
	if !db.closed && db.tables[ins.Table] == t {
		for r := range k {
			if !sc.published[r] {
				if firstErr == nil && sc.errs[r] != nil {
					firstErr = sc.errs[r]
				}
				continue
			}
			if !t.conflicts.recordWriteNoActiveAtomic() {
				if enqueuePendingConflict(db, t, string(sc.entries[r].Key), nil, 0) {
					drainNow = true
				}
			}
			if hasGen {
				db.pgftsOnPutNewTSVLocked(ins.Table, t, string(sc.entries[r].Key), genColPath, &sc.tsv[r], sc.entries[r].Doc)
			} else {
				db.pgftsOnPutNewTSVLocked(ins.Table, t, string(sc.entries[r].Key), "", nil, sc.entries[r].Doc)
			}
			outAffected[r] = 1
		}
	} else {
		for r := range k {
			if sc.published[r] {
				outAffected[r] = 1
			} else if firstErr == nil && sc.errs[r] != nil {
				firstErr = sc.errs[r]
			}
		}
	}
	db.mu.RUnlock()
	if drainNow {
		db.mu.Lock()
		db.drainPendingConflictsLocked()
		db.mu.Unlock()
	}
	releaseAll()
	if firstErr != nil {
		return true, mapDurableUniqueConstraintError(firstErr)
	}
	return true, nil
}

// buildSimpleInsertTemplateSQL builds the parameterized INSERT template SQL.
func buildSimpleInsertTemplateSQL(spec *simpleInsertSpec) string {
	var sb strings.Builder
	sb.Grow(32 + len(spec.table) + spec.nCols*12)
	sb.WriteString("INSERT INTO ")
	sb.WriteString(spec.table)
	sb.WriteString(" (")
	for i := range spec.nCols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(spec.cols[i])
	}
	sb.WriteString(") VALUES (")
	var numBuf [12]byte
	for i := range spec.nCols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('$')
		sb.Write(strconv.AppendInt(numBuf[:0], int64(i+1), 10))
	}
	sb.WriteByte(')')
	return sb.String()
}

func (c *conn) execSimpleInsertTemplate(ctx context.Context, spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) (sqldriver.Result, bool, error) {
	if c == nil || c.db == nil || c.open || c.tx != nil || c.memory != nil || meta == nil || spec.nCols == 0 {
		return nil, false, nil
	}
	// Bound string parameters bypass SQL string-literal coercion (such as 'null' -> JSON null
	// in operandValueWithValidation), so fall back to the full SQL path whenever a text literal
	// targets a JSON/JSONB column.
	if hasJSONColumns(meta) {
		for i := range spec.nCols {
			if spec.values[i].kind == simpleInsertLitText && isJSONColumn(meta, spec.cols[i]) {
				return nil, false, nil
			}
		}
	}
	st := c.simpleInserts.lookup(spec, meta, epoch)
	if st == nil {
		prepared, err := c.PrepareContext(ctx, buildSimpleInsertTemplateSQL(spec))
		if err != nil {
			return nil, false, nil
		}
		var ok bool
		st, ok = prepared.(*stmt)
		if !ok || st == nil {
			_ = prepared.Close()
			return nil, false, nil
		}
		c.simpleInserts.store(spec, meta, epoch, st)
	}
	var args [simpleInsertMaxCols]sqldriver.NamedValue
	for i := range spec.nCols {
		lit := &spec.values[i]
		if lit.kind == simpleInsertLitInt {
			args[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: lit.i64}
		} else {
			args[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: lit.text}
		}
	}
	res, err := st.ExecContext(ctx, args[:spec.nCols])
	return res, true, err
}

type simpleInsertLiteralKind uint8

const (
	simpleInsertLitInt simpleInsertLiteralKind = iota + 1
	simpleInsertLitText
)

type simpleInsertLiteral struct {
	kind simpleInsertLiteralKind
	i64  int64
	text string
}

// simpleInsertSpec captures a parsed single-row literal INSERT statement
// without heap allocations:
//
//	INSERT INTO <table> (<col1>, <col2>, ...) VALUES (<lit1>, <lit2>, ...)
//
// Any expression, escape sequence, parameter placeholder, NULL, multi-row
// VALUES, ON CONFLICT, RETURNING, schema-qualified name, or quoted identifier
// returns ok=false so callers fall through to the full SQL parser.
type simpleInsertSpec struct {
	table  string
	nCols  int
	cols   [simpleInsertMaxCols]string
	values [simpleInsertMaxCols]simpleInsertLiteral
}

func skipASCIIWhitespace(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func matchASCIIKeyword(s string, i int, kw string) (int, bool) {
	if i+len(kw) > len(s) {
		return i, false
	}
	for k := 0; k < len(kw); k++ {
		c := s[i+k]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != kw[k] {
			return i, false
		}
	}
	end := i + len(kw)
	if end < len(s) && isSimpleIdentPart(s[end]) {
		return i, false
	}
	return end, true
}

func isSimpleIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSimpleIdentPart(c byte) bool {
	return isSimpleIdentStart(c) || (c >= '0' && c <= '9')
}

func scanSimpleIdent(s string, i int) (string, int, bool) {
	if i >= len(s) || !isSimpleIdentStart(s[i]) {
		return "", i, false
	}
	start := i
	i++
	for i < len(s) && isSimpleIdentPart(s[i]) {
		i++
	}
	return s[start:i], i, true
}

// parseSimpleInsertLiteral parses a single-row literal INSERT into dst with
// zero heap allocations. Trailing whitespace and a single optional semicolon are
// accepted.
func parseSimpleInsertLiteral(src string, dst *simpleInsertSpec) bool {
	i := skipASCIIWhitespace(src, 0)
	var ok bool
	if i, ok = matchASCIIKeyword(src, i, "insert"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "into"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	table, i, ok := scanSimpleIdent(src, i)
	if !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
		return false
	}
	i++
	nCols := 0
	for {
		i = skipASCIIWhitespace(src, i)
		col, next, ok := scanSimpleIdent(src, i)
		if !ok || nCols >= simpleInsertMaxCols {
			return false
		}
		dst.cols[nCols] = col
		nCols++
		i = skipASCIIWhitespace(src, next)
		if i >= len(src) {
			return false
		}
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ')' {
			i++
			break
		}
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "values"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
		return false
	}
	i++
	nVals := 0
	for {
		i = skipASCIIWhitespace(src, i)
		if i >= len(src) || nVals >= nCols {
			return false
		}
		if src[i] == '\'' {
			i++
			start := i
			for i < len(src) && src[i] != '\'' {
				// Reject backslash/NUL/control edge cases to stay 100% faithful
				// to the full SQL lexer.
				if src[i] == '\\' || src[i] == 0 {
					return false
				}
				i++
			}
			if i >= len(src) || src[i] != '\'' {
				return false
			}
			text := src[start:i]
			i++
			// Doubled single quote ('') falls back to the full SQL lexer.
			if i < len(src) && src[i] == '\'' {
				return false
			}
			dst.values[nVals] = simpleInsertLiteral{
				kind: simpleInsertLitText,
				text: text,
			}
		} else if src[i] == '-' || (src[i] >= '0' && src[i] <= '9') {
			start := i
			if src[i] == '-' {
				i++
				if i >= len(src) || src[i] < '0' || src[i] > '9' {
					return false
				}
			}
			for i < len(src) && src[i] >= '0' && src[i] <= '9' {
				i++
			}
			// Reject floats/exponents/suffix identifiers.
			if i < len(src) && (src[i] == '.' || src[i] == 'e' || src[i] == 'E' || isSimpleIdentPart(src[i])) {
				return false
			}
			v, err := strconv.ParseInt(src[start:i], 10, 64)
			if err != nil {
				return false
			}
			dst.values[nVals] = simpleInsertLiteral{
				kind: simpleInsertLitInt,
				i64:  v,
			}
		} else {
			return false
		}
		nVals++
		i = skipASCIIWhitespace(src, i)
		if i >= len(src) {
			return false
		}
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ')' {
			i++
			break
		}
		return false
	}
	if nVals != nCols {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i < len(src) && src[i] == ';' {
		i = skipASCIIWhitespace(src, i+1)
	}
	if i != len(src) {
		return false
	}
	dst.table = table
	dst.nCols = nCols
	return true
}
