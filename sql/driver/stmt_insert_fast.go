package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/pgfts"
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
	e.table = spec.table
	e.nCols = spec.nCols
	e.cols = [simpleInsertMaxCols]string{}
	for c := range spec.nCols {
		e.cols[c] = spec.cols[c]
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
	plan.table = spec.table
	plan.nCols = spec.nCols
	for i := range spec.nCols {
		plan.cols[i] = spec.cols[i]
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
			if f.SQLType != "" && !strings.EqualFold(f.SQLType, "text") &&
				!strings.EqualFold(f.SQLType, "varchar") {
				return simpleInsertDirectPlan{}, false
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

	// Encode canonical JSON document directly into reusable connection buffer.
	buf := c.flatInsertBuf[:0]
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

	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, true, err
	}
	if len(buf) > limits.MaxDocumentBytes {
		return nil, true, durable.ErrDocumentTooLarge
	}
	key, _, err := appendDocumentKey(c.insertKeyRaw[:0], buf, meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
	if err != nil {
		return nil, false, nil
	}
	c.insertKeyRaw = key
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

	buf := c.flatInsertBuf[:0]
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

	limits, err := tableMutationLimits(t)
	if err != nil {
		d.mu.RUnlock()
		return nil, true, false, err
	}
	if len(buf) > limits.MaxDocumentBytes {
		d.mu.RUnlock()
		return nil, true, false, durable.ErrDocumentTooLarge
	}
	key, _, err := appendDocumentKey(c.insertKeyRaw[:0], buf, meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
	if err != nil {
		return nil, false, false, nil
	}
	c.insertKeyRaw = key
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

	published, putErr := submitSimpleInsertBatch(col, key, buf, typedCols, before, hasGen, genColPath, tsv)
	drainNow := false
	if published {
		d.mu.RLock()
		if !d.closed && d.tables[spec.table] == t {
			if len(t.conflicts.clock.Active) != 0 {
				drainNow = enqueuePendingConflict(d, spec.table, t, string(key), nil, 0)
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

// simpleInsertGroupCombiner coalesces concurrent literal INSERTs on indexed
// tables (primaryEpoch != nil, which bypass durable's unindexed combiner) into
// one durable.Table.ApplyWrites batch, one RecoveryJournal append, and one
// DataSync (fsync or F_FULLFSYNC). Uncontended 1-client calls execute
// PutWithTypedColumns directly with zero wait overhead.
type simpleInsertGroupReq struct {
	key       []byte
	doc       []byte
	typedCols []durable.ExactTypedColumn
	before    uint64
	hasGen    bool
	genPath   string
	tsv       *pgfts.TSVector
	published bool
	err       error
	done      chan struct{}
	promoted  bool
}

type simpleInsertGroupCombiner struct {
	mu            sync.Mutex
	queue         []*simpleInsertGroupReq
	group         []*simpleInsertGroupReq
	running       bool
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	leaderState   atomic.Int64 // 0=idle, -1=running, >0=hold deadline ns
}

var simpleInsertCombiners sync.Map // map[*durable.Table]*simpleInsertGroupCombiner

func getSimpleInsertCombiner(col *durable.Table) *simpleInsertGroupCombiner {
	if v, ok := simpleInsertCombiners.Load(col); ok {
		return v.(*simpleInsertGroupCombiner)
	}
	fresh := &simpleInsertGroupCombiner{
		queue: make([]*simpleInsertGroupReq, 0, 64),
		group: make([]*simpleInsertGroupReq, 0, 64),
	}
	actual, _ := simpleInsertCombiners.LoadOrStore(col, fresh)
	return actual.(*simpleInsertGroupCombiner)
}

func simpleInsertBurstTimings() (hold, wait time.Duration) {
	if pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough {
		return 500 * time.Microsecond, 450 * time.Microsecond
	}
	return 60 * time.Microsecond, 40 * time.Microsecond
}

func submitSimpleInsertBatch(
	col *durable.Table,
	key, doc []byte,
	typedCols []durable.ExactTypedColumn,
	before uint64,
	hasGen bool,
	genPath string,
	tsv *pgfts.TSVector,
) (published bool, err error) {
	comb := getSimpleInsertCombiner(col)
	req := &simpleInsertGroupReq{
		key:       key,
		doc:       doc,
		typedCols: typedCols,
		before:    before,
		hasGen:    hasGen,
		genPath:   genPath,
		tsv:       tsv,
		done:      make(chan struct{}, 1),
	}
	comb.mu.Lock()
	if !comb.running {
		comb.running = true
		comb.leaderState.Store(-1)
		comb.mu.Unlock()
		runSimpleInsertLeader(col, comb, req)
	} else {
		comb.queue = append(comb.queue, req)
		comb.queueLen.Store(int32(len(comb.queue)))
		comb.mu.Unlock()
		<-req.done
		if req.promoted {
			runSimpleInsertLeader(col, comb, req)
		}
	}
	return req.published, req.err
}

func runSimpleInsertLeader(col *durable.Table, comb *simpleInsertGroupCombiner, self *simpleInsertGroupReq) {
	if prev := int(comb.lastBatchSize.Load()); prev >= 2 {
		target := prev - 1
		_, wait := simpleInsertBurstTimings()
		deadline := time.Now().Add(wait)
		for spin := 0; ; spin++ {
			if int(comb.queueLen.Load()) >= target {
				break
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			if spin < 32 || remaining <= 20*time.Microsecond {
				runtime.Gosched()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}

	comb.mu.Lock()
	group := comb.group[:0]
	group = append(group, self)
	take := min(len(comb.queue), 63)
	group = append(group, comb.queue[:take]...)
	rem := len(comb.queue) - take
	if rem > 0 {
		copy(comb.queue, comb.queue[take:])
	}
	clear(comb.queue[rem:])
	comb.queue = comb.queue[:rem]
	comb.queueLen.Store(int32(rem))
	comb.group = group
	comb.mu.Unlock()

	batchSize := len(group)
	if batchSize == 1 {
		_, putErr := col.PutWithTypedColumns(self.key, self.doc, self.typedCols)
		self.published = collectionMutationPublished(col, self.before, putErr)
		self.err = putErr
	} else {
		// One ApplyWrites batch coalesces all N inserts into one RecoveryJournal
		// append, one DataSync, and one exact-index posting update.
		idx := 0
		batchErr := col.ApplyWrites(func() ([]byte, []byte, bool, bool) {
			if idx >= len(group) {
				return nil, nil, false, false
			}
			r := group[idx]
			idx++
			return r.key, r.doc, false, true
		})
		if batchErr == nil {
			for i := range group {
				group[i].published = true
				group[i].err = nil
			}
		} else {
			// Preserve per-row error isolation on non-poisoned batch errors
			// (e.g. unique index violation on one row).
			poisoned := col.PersistenceError() != nil
			if poisoned {
				for i := range group {
					group[i].published = collectionMutationPublished(col, group[i].before, batchErr)
					group[i].err = batchErr
				}
			} else {
				for i := range group {
					r := group[i]
					_, rErr := col.PutWithTypedColumns(r.key, r.doc, r.typedCols)
					r.published = collectionMutationPublished(col, r.before, rErr)
					r.err = rErr
				}
			}
		}
	}

	var nextLeader *simpleInsertGroupReq
	comb.mu.Lock()
	for i := 1; i < len(group); i++ {
		r := group[i]
		group[i] = nil
		r.done <- struct{}{}
	}
	group[0] = nil
	comb.group = group[:0]
	if len(comb.queue) > 0 {
		if batchSize >= 2 {
			comb.lastBatchSize.Store(int32(batchSize))
		} else {
			comb.lastBatchSize.Store(0)
		}
		nextLeader = comb.queue[0]
		rem := len(comb.queue) - 1
		if rem > 0 {
			copy(comb.queue, comb.queue[1:])
		}
		comb.queue[rem] = nil
		comb.queue = comb.queue[:rem]
		comb.queueLen.Store(int32(rem))
		nextLeader.promoted = true
	} else {
		comb.running = false
		if batchSize >= 2 {
			hold, _ := simpleInsertBurstTimings()
			comb.lastBatchSize.Store(int32(batchSize))
			comb.leaderState.Store(time.Now().Add(hold).UnixNano())
		} else {
			comb.lastBatchSize.Store(0)
			comb.leaderState.Store(0)
		}
	}
	comb.mu.Unlock()
	if nextLeader != nil {
		nextLeader.done <- struct{}{}
	}
}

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
