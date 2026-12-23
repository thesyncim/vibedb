package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// OpenInMemColumnarDB opens a :memory: database/sql handle backed by a zero-JSON
// InMemColumnarCatalog for eligible typed tables and transparent fallback to
// the standard vibedb :memory: engine for unsupported schemas and queries.
func OpenInMemColumnarDB() (*stdsql.DB, *InMemColumnarCatalog, error) {
	fb, err := (Driver{}).OpenConnector(":memory:")
	if err != nil {
		return nil, nil, err
	}
	cat := newInMemColumnarCatalog(fb)
	return stdsql.OpenDB(&inMemColumnarConnector{catalog: cat}), cat, nil
}

// InMemColumnarCatalog owns zero-JSON InMemColumnarTable instances alongside a
// fallback :memory: connector for unsupported schemas or query shapes.
type InMemColumnarCatalog struct {
	fallback sqldriver.Connector

	mu     sync.RWMutex
	tables map[string]*inMemSQLTable
}

func newInMemColumnarCatalog(fb sqldriver.Connector) *InMemColumnarCatalog {
	return &InMemColumnarCatalog{
		fallback: fb,
		tables:   make(map[string]*inMemSQLTable),
	}
}

// TableStats returns exact columnar memory statistics for a fast-path table.
func (c *InMemColumnarCatalog) TableStats(name string) (store.InMemStats, bool) {
	t := c.lookup(name)
	if t == nil {
		return store.InMemStats{}, false
	}
	snap, err := t.ensureSnapshot()
	if err != nil || snap == nil {
		return store.InMemStats{}, false
	}
	return snap.Stats(), true
}

// TableSnapshot flushes any staged rows and returns an immutable copy-on-write
// snapshot of name. Readers hold it wait-free across concurrent Deletes.
func (c *InMemColumnarCatalog) TableSnapshot(name string) (*store.InMemSnapshot, bool) {
	t := c.lookup(name)
	if t == nil {
		return nil, false
	}
	snap, err := t.ensureSnapshot()
	if err != nil || snap == nil {
		return nil, false
	}
	return snap, true
}

func (c *InMemColumnarCatalog) lookup(name string) *inMemSQLTable {
	key := strings.ToLower(name)
	c.mu.RLock()
	t := c.tables[key]
	c.mu.RUnlock()
	return t
}

func (c *InMemColumnarCatalog) register(name string, t *inMemSQLTable) error {
	key := strings.ToLower(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tables[key]; exists {
		return fmt.Errorf("driver: table %q already exists", name)
	}
	c.tables[key] = t
	return nil
}

// --- database/sql/driver adapter ---------------------------------------------

type inMemColumnarConnector struct {
	catalog *InMemColumnarCatalog
}

func (c *inMemColumnarConnector) Connect(ctx context.Context) (sqldriver.Conn, error) {
	fbConn, err := c.catalog.fallback.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &inMemColumnarConn{
		catalog: c.catalog,
		fb:      fbConn,
	}, nil
}

func (c *inMemColumnarConnector) Driver() sqldriver.Driver {
	return inMemColumnarDriver{}
}

func (c *inMemColumnarConnector) Close() error {
	if cl, ok := c.catalog.fallback.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

type inMemColumnarDriver struct{}

func (inMemColumnarDriver) Open(string) (sqldriver.Conn, error) {
	return nil, errors.New("driver: use OpenInMemColumnarDB")
}

type inMemColumnarConn struct {
	catalog *InMemColumnarCatalog
	fb      sqldriver.Conn
	inTx    bool
}

var (
	_ sqldriver.Conn               = (*inMemColumnarConn)(nil)
	_ sqldriver.ConnPrepareContext = (*inMemColumnarConn)(nil)
	_ sqldriver.ExecerContext      = (*inMemColumnarConn)(nil)
	_ sqldriver.QueryerContext     = (*inMemColumnarConn)(nil)
)

func (c *inMemColumnarConn) Prepare(query string) (sqldriver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *inMemColumnarConn) PrepareContext(ctx context.Context, query string) (sqldriver.Stmt, error) {
	if !c.inTx {
		if plan, ok := c.compileFastPlan(query); ok {
			return &inMemSQLStmt{
				conn: c,
				plan: plan,
			}, nil
		}
		if err := c.materializeReferencedFallback(ctx, query); err != nil {
			return nil, err
		}
	}
	if pc, ok := c.fb.(sqldriver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, query)
	}
	return c.fb.Prepare(query)
}

func (c *inMemColumnarConn) Close() error {
	return c.fb.Close()
}

func (c *inMemColumnarConn) Begin() (sqldriver.Tx, error) {
	tx, err := c.fb.Begin()
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &inMemColumnarTx{conn: c, tx: tx}, nil
}

type inMemColumnarTx struct {
	conn *inMemColumnarConn
	tx   sqldriver.Tx
}

func (t *inMemColumnarTx) Commit() error {
	t.conn.inTx = false
	return t.tx.Commit()
}

func (t *inMemColumnarTx) Rollback() error {
	t.conn.inTx = false
	return t.tx.Rollback()
}

func (c *inMemColumnarConn) ExecContext(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	if !c.inTx {
		if res, handled, err := c.tryExecFast(ctx, query, args); handled {
			return res, err
		}
	}
	return c.execFallback(ctx, query, args)
}

func (c *inMemColumnarConn) QueryContext(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	if !c.inTx {
		if plan, ok := c.compileFastPlan(query); ok {
			return c.execFastQuery(&plan, args)
		}
		if err := c.materializeReferencedFallback(ctx, query); err != nil {
			return nil, err
		}
	}
	return c.queryFallback(ctx, query, args)
}

func (c *inMemColumnarConn) execFallback(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	if err := c.materializeReferencedFallback(ctx, query); err != nil {
		return nil, err
	}
	if ec, ok := c.fb.(sqldriver.ExecerContext); ok {
		return ec.ExecContext(ctx, query, args)
	}
	stmt, err := c.fb.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	vals := namedToValues(args)
	return stmt.Exec(vals) //nolint:staticcheck
}

type stmtCloseRows struct {
	sqldriver.Rows
	stmt sqldriver.Stmt
}

func (r *stmtCloseRows) Close() error {
	err := r.Rows.Close()
	if sErr := r.stmt.Close(); err == nil {
		err = sErr
	}
	return err
}

func (c *inMemColumnarConn) queryFallback(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	if qc, ok := c.fb.(sqldriver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	stmt, err := c.fb.Prepare(query)
	if err != nil {
		return nil, err
	}
	var rows sqldriver.Rows
	if sq, ok := stmt.(sqldriver.StmtQueryContext); ok {
		rows, err = sq.QueryContext(ctx, args)
	} else {
		rows, err = stmt.Query(namedToValues(args)) //nolint:staticcheck
	}
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &stmtCloseRows{Rows: rows, stmt: stmt}, nil
}

func namedToValues(args []sqldriver.NamedValue) []sqldriver.Value {
	if len(args) == 0 {
		return nil
	}
	vals := make([]sqldriver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	return vals
}

// --- Zero-JSON columnar table state ------------------------------------------

type inMemRowValue struct {
	intVals  []int64
	strVals  []string
	intValid []bool
	strValid []bool
}

type inMemSQLTable struct {
	name    string
	schema  store.InMemSchema
	colByLC map[string]int
	colSlot []int // logical col -> slot within intVals or strVals
	nInts   int
	nDicts  int

	mu             sync.Mutex
	tbl            *store.InMemColumnarTable
	staged         []inMemRowValue
	livePKs        map[int64]bool // tracks all currently live PKs for duplicate checks & fallback sync
	allDictLabels  [][]string     // per dict slot: canonical code -> label
	dictAligned    []bool         // per dict slot: true iff every stripe uses identical first-seen dict order
	fallbackSynced bool
	createDDL      string
}

func newInMemSQLTable(name string, ddl string, cols []store.InMemColSpec, pkCol int) (*inMemSQLTable, error) {
	schema := store.InMemSchema{Cols: cols, PKCol: pkCol}
	tbl, err := store.NewInMemColumnarTable(schema)
	if err != nil {
		return nil, err
	}
	colByLC := make(map[string]int, len(cols))
	colSlot := make([]int, len(cols))
	nInts, nDicts := 0, 0
	for i, c := range cols {
		colByLC[strings.ToLower(c.Name)] = i
		switch c.Kind {
		case store.InMemColInt64:
			colSlot[i] = nInts
			nInts++
		case store.InMemColDictString:
			colSlot[i] = nDicts
			nDicts++
		default:
			return nil, store.ErrInMemInvalidSchema
		}
	}
	dictAligned := make([]bool, nDicts)
	for i := range dictAligned {
		dictAligned[i] = true
	}
	return &inMemSQLTable{
		name:          name,
		schema:        schema,
		colByLC:       colByLC,
		colSlot:       colSlot,
		nInts:         nInts,
		nDicts:        nDicts,
		tbl:           tbl,
		livePKs:       make(map[int64]bool),
		allDictLabels: make([][]string, nDicts),
		dictAligned:   dictAligned,
		createDDL:     ddl,
	}, nil
}

// stageInsert appends rows into the typed staging buffer without JSON encoding.
func (t *inMemSQLTable) stageInsert(rows []inMemRowValue) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	pkSlot := t.colSlot[t.schema.PKCol]
	for i := range rows {
		r := &rows[i]
		if !r.intValid[pkSlot] {
			return errors.New("driver: PRIMARY KEY column cannot be NULL")
		}
		pk := r.intVals[pkSlot]
		if t.livePKs[pk] {
			return store.ErrInMemDuplicatePK
		}
	}
	for i := range rows {
		pk := rows[i].intVals[pkSlot]
		t.livePKs[pk] = true
	}
	t.staged = append(t.staged, rows...)
	return nil
}

func (t *inMemSQLTable) deletePK(pk int64) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.livePKs[pk] {
		return 0, nil
	}
	// If staged rows exist, flush once so COW Delete handles the published snapshot cleanly.
	if len(t.staged) > 0 {
		if err := t.flushLocked(); err != nil {
			return 0, err
		}
	}
	if !t.tbl.Delete(pk) {
		return 0, nil
	}
	delete(t.livePKs, pk)
	return 1, nil
}

func (t *inMemSQLTable) ensureSnapshot() (*store.InMemSnapshot, error) {
	snap := t.tbl.Snapshot()
	t.mu.Lock()
	if len(t.staged) == 0 && snap != nil {
		t.mu.Unlock()
		return snap, nil
	}
	if err := t.flushLocked(); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	snap = t.tbl.Snapshot()
	t.mu.Unlock()
	return snap, nil
}

// flushLocked rebuilds a clean immutable InMemSnapshot from any previously
// published live rows plus newly staged rows, verifying per-stripe dict code
// alignment for GroupByDictSumInt64 soundness.
func (t *inMemSQLTable) flushLocked() error {
	cur := t.tbl.Snapshot()
	if cur == nil && len(t.staged) == 0 {
		return nil
	}
	b := t.tbl.NewBuilder()

	labels := make([][]string, t.nDicts)
	aligned := make([]bool, t.nDicts)
	for i := range aligned {
		aligned[i] = true
	}
	stripeFirstSeen := make([][]string, t.nDicts)
	stripeSeenMap := make([]map[string]struct{}, t.nDicts)
	for i := range stripeSeenMap {
		stripeSeenMap[i] = make(map[string]struct{}, 32)
	}
	rowsInStripe := 0
	var dictBuf []byte

	finishStripeCheck := func() {
		if rowsInStripe == 0 {
			return
		}
		for d := range t.nDicts {
			if !aligned[d] {
				continue
			}
			curOrder := stripeFirstSeen[d]
			if len(labels[d]) == 0 {
				cp := make([]string, len(curOrder))
				copy(cp, curOrder)
				labels[d] = cp
			} else {
				// GroupByDictSumInt64 indexes into a single shared code table;
				// require every stripe's first-seen order to be a prefix match.
				if len(curOrder) > len(labels[d]) {
					aligned[d] = false
				} else {
					for k := range curOrder {
						if curOrder[k] != labels[d][k] {
							aligned[d] = false
							break
						}
					}
				}
			}
			stripeFirstSeen[d] = stripeFirstSeen[d][:0]
			clear(stripeSeenMap[d])
		}
		rowsInStripe = 0
	}

	emitRow := func(getInt func(col int) (int64, bool), getStr func(col int) (string, bool)) {
		for ci, spec := range t.schema.Cols {
			switch spec.Kind {
			case store.InMemColInt64:
				if v, ok := getInt(ci); ok {
					b.SetInt64(ci, v)
				}
			case store.InMemColDictString:
				if s, ok := getStr(ci); ok {
					d := t.colSlot[ci]
					dictBuf = append(dictBuf[:0], s...)
					b.SetDictBytes(ci, dictBuf)
					if aligned[d] {
						if _, seen := stripeSeenMap[d][s]; !seen {
							stripeSeenMap[d][s] = struct{}{}
							stripeFirstSeen[d] = append(stripeFirstSeen[d], s)
						}
					}
				}
			}
		}
		b.CommitRow()
		rowsInStripe++
		if rowsInStripe == store.InMemStripeSize {
			finishStripeCheck()
		}
	}

	// Copy surviving rows from previous snapshot if any exist.
	if cur != nil && cur.Stats().LiveRows > 0 {
		total := uint32(cur.Stats().Rows)
		for rowID := uint32(0); rowID < total; rowID++ {
			if _, ok := cur.GetInt64(t.schema.PKCol, rowID); !ok {
				continue // deleted row
			}
			emitRow(
				func(ci int) (int64, bool) { return cur.GetInt64(ci, rowID) },
				func(ci int) (string, bool) {
					bs, ok := cur.GetDictBytes(ci, rowID)
					if !ok {
						return "", false
					}
					return string(bs), true
				},
			)
		}
	}

	for i := range t.staged {
		r := &t.staged[i]
		emitRow(
			func(ci int) (int64, bool) {
				s := t.colSlot[ci]
				return r.intVals[s], r.intValid[s]
			},
			func(ci int) (string, bool) {
				s := t.colSlot[ci]
				return r.strVals[s], r.strValid[s]
			},
		)
	}
	finishStripeCheck()

	if _, err := b.Publish(); err != nil {
		return err
	}
	t.staged = t.staged[:0]
	t.allDictLabels = labels
	t.dictAligned = aligned
	return nil
}

func (t *inMemSQLTable) dictMeta(dictCol int) (labels []string, aligned bool) {
	d := t.colSlot[dictCol]
	t.mu.Lock()
	labels = t.allDictLabels[d]
	aligned = t.dictAligned[d]
	t.mu.Unlock()
	return labels, aligned
}

// --- Materialize to fallback :memory: engine (only on unsupported SQL) --------

func (c *inMemColumnarConn) materializeReferencedFallback(ctx context.Context, query string) error {
	lc := strings.ToLower(query)
	c.catalog.mu.RLock()
	var targets []*inMemSQLTable
	for name, t := range c.catalog.tables {
		if strings.Contains(lc, name) {
			targets = append(targets, t)
		}
	}
	c.catalog.mu.RUnlock()
	for _, t := range targets {
		if err := t.syncToFallback(ctx, c.fb); err != nil {
			return err
		}
	}
	return nil
}

func (t *inMemSQLTable) syncToFallback(ctx context.Context, fb sqldriver.Conn) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fallbackSynced {
		return nil
	}
	if len(t.staged) > 0 {
		if err := t.flushLocked(); err != nil {
			return err
		}
	}
	ec, ok := fb.(sqldriver.ExecerContext)
	if !ok {
		return errors.New("driver: fallback connection missing ExecerContext")
	}
	if _, err := ec.ExecContext(ctx, t.createDDL, nil); err != nil {
		return err
	}
	snap := t.tbl.Snapshot()
	if snap != nil && snap.Stats().LiveRows > 0 {
		var cols []string
		for _, c := range t.schema.Cols {
			cols = append(cols, c.Name)
		}
		total := uint32(snap.Stats().Rows)
		var sb strings.Builder
		sb.WriteString("INSERT INTO ")
		sb.WriteString(t.name)
		sb.WriteString(" (")
		sb.WriteString(strings.Join(cols, ", "))
		sb.WriteString(") VALUES ")
		firstRow := true
		flushBatch := func() error {
			if firstRow {
				return nil
			}
			if _, err := ec.ExecContext(ctx, sb.String(), nil); err != nil {
				return err
			}
			sb.Reset()
			sb.WriteString("INSERT INTO ")
			sb.WriteString(t.name)
			sb.WriteString(" (")
			sb.WriteString(strings.Join(cols, ", "))
			sb.WriteString(") VALUES ")
			firstRow = true
			return nil
		}
		batch := 0
		for rowID := uint32(0); rowID < total; rowID++ {
			if _, ok := snap.GetInt64(t.schema.PKCol, rowID); !ok {
				continue
			}
			if !firstRow {
				sb.WriteByte(',')
			}
			firstRow = false
			sb.WriteByte('(')
			for ci, spec := range t.schema.Cols {
				if ci > 0 {
					sb.WriteByte(',')
				}
				switch spec.Kind {
				case store.InMemColInt64:
					v, ok := snap.GetInt64(ci, rowID)
					if !ok {
						sb.WriteString("NULL")
					} else {
						sb.WriteString(strconv.FormatInt(v, 10))
					}
				case store.InMemColDictString:
					bs, ok := snap.GetDictBytes(ci, rowID)
					if !ok {
						sb.WriteString("NULL")
					} else {
						sb.WriteByte('\'')
						sb.WriteString(strings.ReplaceAll(string(bs), "'", "''"))
						sb.WriteByte('\'')
					}
				}
			}
			sb.WriteByte(')')
			batch++
			if batch >= 256 {
				if err := flushBatch(); err != nil {
					return err
				}
				batch = 0
			}
		}
		if err := flushBatch(); err != nil {
			return err
		}
	}
	t.fallbackSynced = true
	return nil
}

// --- Fast-path DDL / DML handlers --------------------------------------------

func (c *inMemColumnarConn) tryExecFast(ctx context.Context, query string, args []sqldriver.NamedValue) (sqldriver.Result, bool, error) {
	normQuery := query
	if rewritten, paramOrder, _, rwErr := rewriteDriverNumberedParameters(query); rwErr == nil && len(paramOrder) > 0 {
		normQuery = rewritten
		if len(args) > 0 {
			reordered := make([]sqldriver.NamedValue, len(paramOrder))
			for i, pNum := range paramOrder {
				pIdx := pNum - 1
				if pIdx >= 0 && pIdx < len(args) {
					reordered[i] = args[pIdx]
				}
			}
			args = reordered
		}
	}
	stmt, err := sqlast.ParseStatement(normQuery)
	if err != nil {
		return nil, false, nil
	}
	switch stmt.Kind {
	case sqlast.KindCreateTable:
		t, ok := tryBuildInMemTableFromDDL(query, stmt.CreateTable)
		if !ok {
			return nil, false, nil
		}
		if err := c.catalog.register(t.name, t); err != nil {
			return nil, true, err
		}
		return sqldriver.RowsAffected(0), true, nil

	case sqlast.KindInsert:
		ins := stmt.Insert
		t := c.catalog.lookup(ins.Table)
		if t == nil {
			return nil, false, nil
		}
		if ins.Source != nil || ins.OnConflictDoNothing || ins.OnConflictUpdate != nil || ins.Returning != nil || len(ins.Columns) == 0 {
			if err := t.syncToFallback(ctx, c.fb); err != nil {
				return nil, true, err
			}
			return nil, false, nil
		}
		rows, ok, err := parseFastInsertRows(t, ins, args)
		if err != nil {
			return nil, true, err
		}
		if !ok {
			if err := t.syncToFallback(ctx, c.fb); err != nil {
				return nil, true, err
			}
			return nil, false, nil
		}
		if err := t.stageInsert(rows); err != nil {
			return nil, true, err
		}
		// Keep fallback synced if an earlier unsupported query materialized this table.
		t.mu.Lock()
		synced := t.fallbackSynced
		t.mu.Unlock()
		if synced {
			return nil, false, nil
		}
		return sqldriver.RowsAffected(len(rows)), true, nil

	case sqlast.KindDelete:
		del := stmt.Delete
		t := c.catalog.lookup(del.Table)
		if t == nil {
			return nil, false, nil
		}
		pk, ok := matchDeleteByPK(t, del, args)
		if !ok {
			if err := t.syncToFallback(ctx, c.fb); err != nil {
				return nil, true, err
			}
			return nil, false, nil
		}
		n, err := t.deletePK(pk)
		if err != nil {
			return nil, true, err
		}
		t.mu.Lock()
		synced := t.fallbackSynced
		t.mu.Unlock()
		if synced {
			return nil, false, nil
		}
		return sqldriver.RowsAffected(n), true, nil
	}
	return nil, false, nil
}

func tryBuildInMemTableFromDDL(rawDDL string, ct *sqlast.CreateTableStmt) (*inMemSQLTable, bool) {
	if ct == nil || ct.Temporary || len(ct.Columns) == 0 || len(ct.PrimaryKey) != 1 ||
		len(ct.UniqueConstraints) != 0 || len(ct.ForeignKeys) != 0 || len(ct.CheckConstraints) != 0 {
		return nil, false
	}
	pkPath := ct.PrimaryKey[0]
	if pkPath == nil || len(pkPath.Segments) != 1 {
		return nil, false
	}
	pkName := strings.ToLower(pkPath.Segments[0].Key)
	cols := make([]store.InMemColSpec, len(ct.Columns))
	pkCol := -1
	for i, cd := range ct.Columns {
		if cd.Path == nil || len(cd.Path.Segments) != 1 || cd.HasDefault || cd.HasGenerated || cd.CheckExpr != nil || cd.Unique || cd.References != "" || cd.ForeignKey != nil {
			return nil, false
		}
		name := cd.Path.Segments[0].Key
		switch cd.SQLType {
		case "", "SMALLINT", "INTEGER", "BIGINT":
		default:
			return nil, false
		}
		var kind store.InMemColKind
		switch {
		case cd.Type&sqlast.TypeInteger != 0 && cd.Type&(sqlast.TypeString|sqlast.TypeBool) == 0:
			kind = store.InMemColInt64
		case cd.Type&sqlast.TypeString != 0 && cd.Type&(sqlast.TypeInteger|sqlast.TypeNumber|sqlast.TypeBool) == 0:
			kind = store.InMemColDictString
		default:
			return nil, false
		}
		cols[i] = store.InMemColSpec{Name: name, Kind: kind}
		if strings.ToLower(name) == pkName {
			if kind != store.InMemColInt64 {
				return nil, false
			}
			pkCol = i
		}
	}
	if pkCol < 0 {
		return nil, false
	}
	t, err := newInMemSQLTable(ct.Table, rawDDL, cols, pkCol)
	if err != nil {
		return nil, false
	}
	return t, true
}

func parseFastInsertRows(t *inMemSQLTable, ins *sqlast.InsertStmt, args []sqldriver.NamedValue) ([]inMemRowValue, bool, error) {
	colIdx := make([]int, len(ins.Columns))
	for i, p := range ins.Columns {
		if p == nil || len(p.Segments) != 1 {
			return nil, false, nil
		}
		ci, ok := t.colByLC[strings.ToLower(p.Segments[0].Key)]
		if !ok {
			return nil, false, nil
		}
		colIdx[i] = ci
	}
	rows := make([]inMemRowValue, len(ins.Rows))
	for ri, ir := range ins.Rows {
		if len(ir.Exprs) != 0 || len(ir.Values) != len(colIdx) {
			return nil, false, nil
		}
		rv := inMemRowValue{
			intVals:  make([]int64, t.nInts),
			strVals:  make([]string, t.nDicts),
			intValid: make([]bool, t.nInts),
			strValid: make([]bool, t.nDicts),
		}
		for vi, op := range ir.Values {
			ci := colIdx[vi]
			spec := t.schema.Cols[ci]
			slot := t.colSlot[ci]
			switch spec.Kind {
			case store.InMemColInt64:
				v, isNull, ok := evalInt64Operand(op, args)
				if !ok {
					return nil, false, nil
				}
				if !isNull {
					rv.intVals[slot] = v
					rv.intValid[slot] = true
				}
			case store.InMemColDictString:
				s, isNull, ok := evalStringOperand(op, args)
				if !ok {
					return nil, false, nil
				}
				if !isNull {
					rv.strVals[slot] = s
					rv.strValid[slot] = true
				}
			default:
				return nil, false, nil
			}
		}
		rows[ri] = rv
	}
	return rows, true, nil
}

func matchDeleteByPK(t *inMemSQLTable, del *sqlast.DeleteStmt, args []sqldriver.NamedValue) (int64, bool) {
	if del.All || del.Returning != nil || del.Limit != nil || len(del.OrderBy) != 0 || del.Filter == nil || del.Filter.Where == nil {
		return 0, false
	}
	col, lo, hi, ok := parseSimpleRangePredicate(del.Filter.Where, args)
	if !ok || lo != hi {
		return 0, false
	}
	ci, found := t.colByLC[strings.ToLower(col)]
	if !found || ci != t.schema.PKCol {
		return 0, false
	}
	return lo, true
}

// --- Pre-compiled fast-path SELECT execution ---------------------------------

type inMemQueryOp uint8

const (
	inMemOpPointPK inMemQueryOp = iota + 1
	inMemOpFilterSum
	inMemOpGroupByDictSum
)

type inMemQueryPlan struct {
	op         inMemQueryOp
	table      *inMemSQLTable
	projCols   []int
	colNames   []string
	paramOrder []int // maps AST ? ordinal -> caller NamedValue index (nil when direct)
	filterCol  int
	sumCol     int
	dictCol    int
	wantCount  bool
	wantSum    bool
	orderDict  bool

	// Range bounds (literal or param ordinal >= 0).
	loLit, hiLit     int64
	loParam, hiParam int // -1 when literal
	pkLit            int64
	pkParam          int // -1 when literal
}

type inMemSQLStmt struct {
	conn   *inMemColumnarConn
	plan   inMemQueryPlan
	counts []int64
	sums   []int64
	rowBuf [4]sqldriver.Value
	rows1  [1][]sqldriver.Value
	memR   inMemMemRows
}

func (s *inMemSQLStmt) Close() error  { return nil }
func (s *inMemSQLStmt) NumInput() int { return -1 }

func (s *inMemSQLStmt) Exec(args []sqldriver.Value) (sqldriver.Result, error) {
	return nil, errors.New("driver: prepared fast SELECT cannot be executed with Exec")
}

func (s *inMemSQLStmt) Query(args []sqldriver.Value) (sqldriver.Rows, error) {
	nvs := make([]sqldriver.NamedValue, len(args))
	for i, v := range args {
		nvs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.conn.execFastQueryWithScratch(&s.plan, nvs, &s.counts, &s.sums, s)
}

func (s *inMemSQLStmt) QueryContext(_ context.Context, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	return s.conn.execFastQueryWithScratch(&s.plan, args, &s.counts, &s.sums, s)
}

func (c *inMemColumnarConn) compileFastPlan(query string) (inMemQueryPlan, bool) {
	normQuery := query
	var paramOrder []int
	if rewritten, order, _, rwErr := rewriteDriverNumberedParameters(query); rwErr == nil && len(order) > 0 {
		normQuery = rewritten
		paramOrder = order
	}
	stmt, err := sqlast.ParseStatement(normQuery)
	if err != nil || stmt.Kind != sqlast.KindSelect || stmt.Explain || stmt.Select == nil {
		return inMemQueryPlan{}, false
	}
	sel := stmt.Select
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.Set != nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 || sel.Limit != nil || sel.Offset != nil {
		return inMemQueryPlan{}, false
	}
	t := c.catalog.lookup(sel.From[0].Name)
	if t == nil {
		return inMemQueryPlan{}, false
	}

	// Fast path 1: SELECT <cols> FROM t WHERE <pk> = <lit|$1>
	if len(sel.GroupBy) == 0 && len(sel.OrderBy) == 0 && sel.Where != nil && len(sel.Columns) > 0 && !selHasAggregate(sel) {
		col, pkLit, pkParam, ok := parseEqInt64Template(sel.Where)
		if ok {
			ci, exists := t.colByLC[strings.ToLower(col)]
			if exists && ci == t.schema.PKCol {
				projCols, colNames, okProj := resolveSimpleProjection(t, sel.Columns)
				if okProj {
					return inMemQueryPlan{
						op:         inMemOpPointPK,
						table:      t,
						projCols:   projCols,
						colNames:   colNames,
						paramOrder: paramOrder,
						pkLit:      pkLit,
						pkParam:    pkParam,
					}, true
				}
			}
		}
	}

	// Fast path 2: SELECT [COUNT(*),] [SUM(col)] FROM t WHERE <intCol> BETWEEN <lo> AND <hi>
	if len(sel.GroupBy) == 0 && len(sel.OrderBy) == 0 && sel.Where != nil && len(sel.Columns) >= 1 && len(sel.Columns) <= 2 {
		col, loLit, loP, hiLit, hiP, ok := parseRangeInt64Template(sel.Where)
		if ok {
			fci, exists := t.colByLC[strings.ToLower(col)]
			if exists && t.schema.Cols[fci].Kind == store.InMemColInt64 {
				wantCount, wantSum, sumCol, names, okAgg := parseCountSumCols(t, sel.Columns)
				if okAgg {
					return inMemQueryPlan{
						op:         inMemOpFilterSum,
						table:      t,
						colNames:   names,
						paramOrder: paramOrder,
						filterCol:  fci,
						sumCol:     sumCol,
						wantCount:  wantCount,
						wantSum:    wantSum,
						loLit:      loLit,
						loParam:    loP,
						hiLit:      hiLit,
						hiParam:    hiP,
					}, true
				}
			}
		}
	}

	// Fast path 3: SELECT <dictCol>, [COUNT(*),] SUM(<intCol>) FROM t GROUP BY <dictCol> [ORDER BY <dictCol>]
	if sel.Where == nil && len(sel.GroupBy) == 1 && len(sel.Columns) >= 2 && len(sel.Columns) <= 3 {
		gbName, okGB := pathSingleName(sel.GroupBy[0])
		if okGB {
			dci, exists := t.colByLC[strings.ToLower(gbName)]
			if exists && t.schema.Cols[dci].Kind == store.InMemColDictString {
				wantCount, wantSum, sumCol, names, okAgg := parseGroupByDictCols(t, dci, sel.Columns)
				if okAgg && wantSum {
					orderDict := false
					if len(sel.OrderBy) == 1 {
						if obName, ok := pathSingleName(sel.OrderBy[0].Path); ok && strings.EqualFold(obName, gbName) && !sel.OrderBy[0].Desc {
							orderDict = true
						} else {
							return inMemQueryPlan{}, false
						}
					} else if len(sel.OrderBy) > 1 {
						return inMemQueryPlan{}, false
					}
					return inMemQueryPlan{
						op:        inMemOpGroupByDictSum,
						table:     t,
						colNames:  names,
						dictCol:   dci,
						sumCol:    sumCol,
						wantCount: wantCount,
						wantSum:   true,
						orderDict: orderDict,
					}, true
				}
			}
		}
	}

	return inMemQueryPlan{}, false
}

func (c *inMemColumnarConn) execFastQuery(plan *inMemQueryPlan, args []sqldriver.NamedValue) (sqldriver.Rows, error) {
	var counts, sums []int64
	return c.execFastQueryWithScratch(plan, args, &counts, &sums, nil)
}

func resolveParamOrd(plan *inMemQueryPlan, ord int) int {
	if len(plan.paramOrder) > 0 && ord >= 0 && ord < len(plan.paramOrder) {
		return plan.paramOrder[ord] - 1
	}
	return ord
}

func (c *inMemColumnarConn) execFastQueryWithScratch(plan *inMemQueryPlan, args []sqldriver.NamedValue, countsBuf, sumsBuf *[]int64, stmt *inMemSQLStmt) (sqldriver.Rows, error) {
	snap, err := plan.table.ensureSnapshot()
	if err != nil {
		return nil, err
	}
	if snap == nil {
		return &inMemMemRows{cols: plan.colNames}, nil
	}

	switch plan.op {
	case inMemOpPointPK:
		pk := plan.pkLit
		if plan.pkParam >= 0 {
			var ok bool
			pk, ok = argAsInt64(args, resolveParamOrd(plan, plan.pkParam))
			if !ok {
				return nil, fmt.Errorf("driver: invalid int64 parameter $%d", plan.pkParam+1)
			}
		}
		rowID, found := snap.LookupInt64PK(pk)
		if !found {
			if stmt != nil {
				stmt.memR = inMemMemRows{cols: plan.colNames}
				return &stmt.memR, nil
			}
			return &inMemMemRows{cols: plan.colNames}, nil
		}
		var row []sqldriver.Value
		if stmt != nil && len(plan.projCols) <= len(stmt.rowBuf) {
			row = stmt.rowBuf[:len(plan.projCols)]
		} else {
			row = make([]sqldriver.Value, len(plan.projCols))
		}
		for i, ci := range plan.projCols {
			row[i] = nil
			switch plan.table.schema.Cols[ci].Kind {
			case store.InMemColInt64:
				if v, ok := snap.GetInt64(ci, rowID); ok {
					row[i] = v
				}
			case store.InMemColDictString:
				if bs, ok := snap.GetDictBytes(ci, rowID); ok {
					row[i] = string(bs)
				}
			}
		}
		if stmt != nil && len(plan.projCols) <= len(stmt.rowBuf) {
			stmt.rows1[0] = row
			stmt.memR = inMemMemRows{cols: plan.colNames, rows: stmt.rows1[:]}
			return &stmt.memR, nil
		}
		return &inMemMemRows{cols: plan.colNames, rows: [][]sqldriver.Value{row}}, nil

	case inMemOpFilterSum:
		lo, hi := plan.loLit, plan.hiLit
		if plan.loParam >= 0 {
			var ok bool
			lo, ok = argAsInt64(args, resolveParamOrd(plan, plan.loParam))
			if !ok {
				return nil, fmt.Errorf("driver: invalid int64 parameter $%d", plan.loParam+1)
			}
		}
		if plan.hiParam >= 0 {
			var ok bool
			hi, ok = argAsInt64(args, resolveParamOrd(plan, plan.hiParam))
			if !ok {
				return nil, fmt.Errorf("driver: invalid int64 parameter $%d", plan.hiParam+1)
			}
		}
		cnt, sum := snap.FilterSumInt64(plan.filterCol, lo, hi, plan.sumCol)
		if stmt != nil {
			n := 0
			if plan.wantCount {
				stmt.rowBuf[n] = cnt
				n++
			}
			if plan.wantSum {
				stmt.rowBuf[n] = sum
				n++
			}
			stmt.rows1[0] = stmt.rowBuf[:n]
			stmt.memR = inMemMemRows{cols: plan.colNames, rows: stmt.rows1[:]}
			return &stmt.memR, nil
		}
		row := make([]sqldriver.Value, 0, 2)
		if plan.wantCount {
			row = append(row, cnt)
		}
		if plan.wantSum {
			row = append(row, sum)
		}
		return &inMemMemRows{cols: plan.colNames, rows: [][]sqldriver.Value{row}}, nil

	case inMemOpGroupByDictSum:
		labels, aligned := plan.table.dictMeta(plan.dictCol)
		if aligned && len(labels) > 0 && len(labels) <= 4096 {
			if cap(*countsBuf) < len(labels) {
				*countsBuf = make([]int64, len(labels))
				*sumsBuf = make([]int64, len(labels))
			}
			counts := (*countsBuf)[:len(labels)]
			sums := (*sumsBuf)[:len(labels)]
			if snap.GroupByDictSumInt64(plan.dictCol, plan.sumCol, counts, sums) {
				idxs := make([]int, 0, len(labels))
				for i := range labels {
					if counts[i] > 0 {
						idxs = append(idxs, i)
					}
				}
				if plan.orderDict {
					sort.Slice(idxs, func(i, j int) bool { return labels[idxs[i]] < labels[idxs[j]] })
				}
				out := make([][]sqldriver.Value, len(idxs))
				for oi, li := range idxs {
					r := make([]sqldriver.Value, 0, 3)
					r = append(r, labels[li])
					if plan.wantCount {
						r = append(r, counts[li])
					}
					r = append(r, sums[li])
					out[oi] = r
				}
				return &inMemMemRows{cols: plan.colNames, rows: out}, nil
			}
		}
		// Exact fallback over zero-JSON snapshot rows when stripe dict ordering varies.
		type aggAcc struct {
			cnt int64
			sum int64
		}
		acc := make(map[string]*aggAcc, 32)
		total := uint32(snap.Stats().Rows)
		for rowID := uint32(0); rowID < total; rowID++ {
			bs, ok := snap.GetDictBytes(plan.dictCol, rowID)
			if !ok {
				continue
			}
			v, okV := snap.GetInt64(plan.sumCol, rowID)
			if !okV {
				continue
			}
			a, exists := acc[string(bs)]
			if !exists {
				a = &aggAcc{}
				acc[string(bs)] = a
			}
			a.cnt++
			a.sum += v
		}
		keys := make([]string, 0, len(acc))
		for k := range acc {
			keys = append(keys, k)
		}
		if plan.orderDict {
			sort.Strings(keys)
		}
		out := make([][]sqldriver.Value, len(keys))
		for i, k := range keys {
			a := acc[k]
			r := make([]sqldriver.Value, 0, 3)
			r = append(r, k)
			if plan.wantCount {
				r = append(r, a.cnt)
			}
			r = append(r, a.sum)
			out[i] = r
		}
		return &inMemMemRows{cols: plan.colNames, rows: out}, nil
	}
	return nil, errors.New("driver: unsupported in-memory query plan")
}

// --- Minimal database/sql/driver.Rows ----------------------------------------

type inMemMemRows struct {
	cols []string
	rows [][]sqldriver.Value
	idx  int
}

func (r *inMemMemRows) Columns() []string { return r.cols }
func (r *inMemMemRows) Close() error      { return nil }
func (r *inMemMemRows) Next(dest []sqldriver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

// --- Lightweight SQL pattern helpers -----------------------------------------

func evalInt64Operand(op sqlast.Operand, args []sqldriver.NamedValue) (val int64, isNull bool, ok bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, false, false
		}
		return v, false, true
	case sqlast.OperandParam:
		v, okA := argAsInt64(args, op.Ordinal)
		if !okA {
			if op.Ordinal < len(args) && args[op.Ordinal].Value == nil {
				return 0, true, true
			}
			return 0, false, false
		}
		return v, false, true
	default:
		if op.Kind == sqlast.OperandNull {
			return 0, true, true
		}
		return 0, false, false
	}
}

func evalStringOperand(op sqlast.Operand, args []sqldriver.NamedValue) (val string, isNull bool, ok bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return op.Text, false, true
	case sqlast.OperandParam:
		if op.Ordinal >= len(args) {
			return "", false, false
		}
		if args[op.Ordinal].Value == nil {
			return "", true, true
		}
		switch v := args[op.Ordinal].Value.(type) {
		case string:
			return v, false, true
		case []byte:
			return string(v), false, true
		}
		return "", false, false
	default:
		if op.Kind == sqlast.OperandNull {
			return "", true, true
		}
		return "", false, false
	}
}

func argAsInt64(args []sqldriver.NamedValue, ord int) (int64, bool) {
	if ord < 0 || ord >= len(args) {
		return 0, false
	}
	switch v := args[ord].Value.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int:
		return int64(v), true
	case uint64:
		if v <= math.MaxInt64 {
			return int64(v), true
		}
	}
	return 0, false
}

func pathSingleName(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return "", false
	}
	return p.Segments[0].Key, true
}

func selHasAggregate(sel *sqlast.SelectStmt) bool {
	for _, c := range sel.Columns {
		if c.Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func resolveSimpleProjection(t *inMemSQLTable, cols []sqlast.ResultColumn) ([]int, []string, bool) {
	idxs := make([]int, len(cols))
	names := make([]string, len(cols))
	for i, c := range cols {
		if c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil || c.Path == nil || len(c.Path.Segments) != 1 || c.Path.Segments[0].IsIndex {
			return nil, nil, false
		}
		name := c.Path.Segments[0].Key
		ci, ok := t.colByLC[strings.ToLower(name)]
		if !ok {
			return nil, nil, false
		}
		idxs[i] = ci
		if c.Alias != "" {
			names[i] = c.Alias
		} else {
			names[i] = t.schema.Cols[ci].Name
		}
	}
	return idxs, names, true
}

func parseEqInt64Template(w *sqlast.Expr) (col string, lit int64, param int, ok bool) {
	if w == nil || w.Negated || w.Kind != sqlast.ExprCompare || w.Op != sqlast.OpEq || w.RightPath != nil || w.Subquery != nil || w.ScalarLeft != nil || w.ScalarRight != nil {
		return "", 0, -1, false
	}
	name, okN := pathSingleName(w.Path)
	if !okN {
		return "", 0, -1, false
	}
	if w.Value.Kind == sqlast.OperandParam {
		return name, 0, w.Value.Ordinal, true
	}
	if w.Value.Kind == sqlast.OperandNumber {
		v, err := strconv.ParseInt(w.Value.Text, 10, 64)
		if err != nil {
			return "", 0, -1, false
		}
		return name, v, -1, true
	}
	return "", 0, -1, false
}

func parseRangeInt64Template(w *sqlast.Expr) (col string, loLit int64, loP int, hiLit int64, hiP int, ok bool) {
	if w == nil || w.Negated {
		return "", 0, -1, 0, -1, false
	}
	if w.Kind == sqlast.ExprBetween && len(w.List) == 2 && w.ScalarLeft == nil && w.ScalarRight == nil {
		name, okN := pathSingleName(w.Path)
		if !okN {
			return "", 0, -1, 0, -1, false
		}
		l, lp, okL := opInt64OrParam(w.List[0])
		h, hp, okH := opInt64OrParam(w.List[1])
		if !okL || !okH {
			return "", 0, -1, 0, -1, false
		}
		return name, l, lp, h, hp, true
	}
	if w.Kind == sqlast.ExprAnd && len(w.Kids) == 2 {
		c1, op1, v1, p1, ok1 := parseCmpInt64Template(w.Kids[0])
		c2, op2, v2, p2, ok2 := parseCmpInt64Template(w.Kids[1])
		if !ok1 || !ok2 || !strings.EqualFold(c1, c2) {
			return "", 0, -1, 0, -1, false
		}
		if op1 == sqlast.OpGe && op2 == sqlast.OpLe {
			return c1, v1, p1, v2, p2, true
		}
		if op1 == sqlast.OpLe && op2 == sqlast.OpGe {
			return c1, v2, p2, v1, p1, true
		}
	}
	return "", 0, -1, 0, -1, false
}

func parseCmpInt64Template(w *sqlast.Expr) (col string, op sqlast.CmpOp, lit int64, param int, ok bool) {
	if w == nil || w.Negated || w.Kind != sqlast.ExprCompare || w.RightPath != nil || w.Subquery != nil || w.ScalarLeft != nil || w.ScalarRight != nil {
		return "", 0, 0, -1, false
	}
	name, okN := pathSingleName(w.Path)
	if !okN {
		return "", 0, 0, -1, false
	}
	v, p, okV := opInt64OrParam(w.Value)
	if !okV {
		return "", 0, 0, -1, false
	}
	return name, w.Op, v, p, true
}

func parseSimpleRangePredicate(w *sqlast.Expr, args []sqldriver.NamedValue) (col string, lo, hi int64, ok bool) {
	c, lit, p, okEq := parseEqInt64Template(w)
	if !okEq {
		return "", 0, 0, false
	}
	v := lit
	if p >= 0 {
		var okA bool
		v, okA = argAsInt64(args, p)
		if !okA {
			return "", 0, 0, false
		}
	}
	return c, v, v, true
}

func opInt64OrParam(op sqlast.Operand) (lit int64, param int, ok bool) {
	if op.Kind == sqlast.OperandParam {
		return 0, op.Ordinal, true
	}
	if op.Kind == sqlast.OperandNumber {
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, -1, false
		}
		return v, -1, true
	}
	return 0, -1, false
}

func parseCountSumCols(t *inMemSQLTable, cols []sqlast.ResultColumn) (wantCount, wantSum bool, sumCol int, names []string, ok bool) {
	sumCol = t.schema.PKCol
	names = make([]string, len(cols))
	for i, c := range cols {
		if c.Agg == sqlast.AggNone || c.AggDistinct || c.AggFilter != nil || c.Scalar != nil || c.Window != nil {
			return false, false, 0, nil, false
		}
		switch c.Agg {
		case sqlast.AggCount:
			if c.Path != nil {
				return false, false, 0, nil, false
			}
			wantCount = true
			if c.Alias != "" {
				names[i] = c.Alias
			} else {
				names[i] = "count"
			}
		case sqlast.AggSum:
			name, okN := pathSingleName(c.Path)
			if !okN {
				return false, false, 0, nil, false
			}
			ci, exists := t.colByLC[strings.ToLower(name)]
			if !exists || t.schema.Cols[ci].Kind != store.InMemColInt64 {
				return false, false, 0, nil, false
			}
			wantSum = true
			sumCol = ci
			if c.Alias != "" {
				names[i] = c.Alias
			} else {
				names[i] = "sum"
			}
		default:
			return false, false, 0, nil, false
		}
	}
	return wantCount, wantSum, sumCol, names, true
}

func parseGroupByDictCols(t *inMemSQLTable, dictCol int, cols []sqlast.ResultColumn) (wantCount, wantSum bool, sumCol int, names []string, ok bool) {
	if cols[0].Agg != sqlast.AggNone || cols[0].Scalar != nil || cols[0].Window != nil {
		return false, false, 0, nil, false
	}
	dName, okD := pathSingleName(cols[0].Path)
	if !okD || !strings.EqualFold(dName, t.schema.Cols[dictCol].Name) {
		return false, false, 0, nil, false
	}
	wc, ws, sc, aggNames, okAgg := parseCountSumCols(t, cols[1:])
	if !okAgg {
		return false, false, 0, nil, false
	}
	names = make([]string, len(cols))
	if cols[0].Alias != "" {
		names[0] = cols[0].Alias
	} else {
		names[0] = t.schema.Cols[dictCol].Name
	}
	copy(names[1:], aggNames)
	return wc, ws, sc, names, true
}
