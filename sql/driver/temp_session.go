package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- Hybrid DML in Embedded sql/driver (permanent target + temp source) ------

func rawValueToGoScalar(v vibejson.RawValue) (any, error) {
	switch v.Kind() {
	case jsondoc.Null:
		return nil, nil
	case jsondoc.Bool:
		b, _ := v.Bool()
		return b, nil
	case jsondoc.Number:
		nb, _ := v.NumberBytes()
		return query.Number(nb), nil
	case jsondoc.String:
		var s string
		if err := vibejson.Unmarshal(v.Bytes(), &s); err != nil {
			return nil, err
		}
		return s, nil
	default:
		return nil, fmt.Errorf("vibedb: non-scalar primary key value %s", v.Kind())
	}
}

// NewTempSession creates an isolated, purely in-memory Session for
// session-scoped temporary tables with zero disk, lock-file, or Raft overhead.
func NewTempSession() *Session {
	cn := &conn{
		exec: query.Exec{Options: query.ExecOptions{
			Workers: driverQueryWorkers,
		}},
	}
	cn.sequences.Source = connSequences{cn}
	cn.exec.Options.Sequences = &cn.sequences
	cn.ensureTemps()
	return &Session{
		conn:  cn,
		state: SessionIdle,
	}
}

func (s *Session) beginTempOnly(options TxOptions) error {
	if s.state != SessionIdle {
		return ErrTransactionActive
	}
	if s.conn.memory != nil {
		s.conn.temps.beginMemoryTx(options.ReadOnly)
	} else {
		s.conn.ensureTemps().beginTx(options.ReadOnly)
	}
	s.conn.beginTransactionClock()
	s.state = SessionInTransaction
	return nil
}

func (s *Session) commitTempOnly() error {
	if s.state == SessionFailedTransaction {
		if s.conn.temps != nil {
			s.conn.temps.rollbackTx()
		}
		s.state = SessionIdle
		return ErrTransactionFailed
	}
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	if s.conn.temps != nil {
		s.conn.temps.commitTx()
	}
	s.state = SessionIdle
	return nil
}

func (s *Session) rollbackTempOnly() error {
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return ErrNoTransaction
	}
	if s.conn.temps != nil {
		s.conn.temps.rollbackTx()
	}
	s.state = SessionIdle
	return nil
}

func (s *Session) savepointTempOnly(name string) error {
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	return s.fail(s.conn.ensureTemps().savepoint(name))
}

func (s *Session) releaseSavepointTempOnly(name string) error {
	if s.state != SessionInTransaction {
		return ErrNoTransaction
	}
	return s.fail(s.conn.ensureTemps().releaseSavepoint(name))
}

func (s *Session) rollbackToTempOnly(name string) error {
	if s.state != SessionInTransaction && s.state != SessionFailedTransaction {
		return ErrNoTransaction
	}
	if err := s.conn.ensureTemps().rollbackToSavepoint(name); err != nil {
		if s.state == SessionInTransaction {
			s.state = SessionFailedTransaction
		}
		return err
	}
	s.state = SessionInTransaction
	return nil
}

// HasTempTable reports whether name (bare or pg_temp-qualified) resolves to a
// live temporary table in this session.
func (s *Session) HasTempTable(name string) bool {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return false
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	return tbl != nil
}

// ResolveColumnType answers the declared type of a column of one of this
// session's temporary tables.
func (s *Session) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return sqlast.SQLTypeUnknown
	}
	if t, _, _ := s.conn.temps.lookup(table); t != nil {
		return t.meta.ResolveColumnType(table, segments)
	}
	return sqlast.SQLTypeUnknown
}

// HasAnyTempTables reports whether this session currently holds at least one
// live temporary table.
func (s *Session) HasAnyTempTables() bool {
	return s != nil && s.conn != nil && s.conn.temps != nil && s.conn.temps.tables.len() > 0
}

// TempEpoch returns the session's monotonic temporary-table catalog epoch.
func (s *Session) TempEpoch() uint64 {
	if s == nil || s.conn == nil {
		return 0
	}
	return s.conn.tempEpoch()
}

// TempTableSnapshot returns the named session temporary table's immutable heap
// snapshot, reusing the cached snapshot when the table has not changed.
func (s *Session) TempTableSnapshot(ctx context.Context, name string) (store.Snapshot, bool, error) {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return store.Snapshot{}, false, nil
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return store.Snapshot{}, false, nil
	}
	snap, err := tbl.heapSnapshot(ctx, s.conn.exec.Options.Cancel, false)
	if err != nil {
		return store.Snapshot{}, true, err
	}
	return snap, true, nil
}

// TempTableReaderInto resets dst to read the named session temporary table's
// immutable heap snapshot through the tableaccess contract without allocating
// a reader when dst is reused.
func (s *Session) TempTableReaderInto(ctx context.Context, name string, dst *tableaccess.HeapReader) (bool, error) {
	if dst == nil {
		return false, tableaccess.ErrUnsupported
	}
	snap, ok, err := s.TempTableSnapshot(ctx, name)
	if !ok || err != nil {
		return ok, err
	}
	dst.Reset(snap)
	return true, nil
}

// TempTableBatchScratch retains column buffers and compiled pointers across
// TempTableBatchInto calls so warm hybrid reads allocate nothing.
type TempTableBatchScratch struct {
	Cols     [][]query.Cell
	Arena    []byte
	Decoded  []byte
	names    []string
	pointers []vibejson.CompiledPointer
	fieldIdx []int
}

func (sc *TempTableBatchScratch) ensureCols(cols []string) error {
	if len(sc.names) == len(cols) && slices.Equal(sc.names, cols) {
		return nil
	}
	sc.names = append(sc.names[:0], cols...)
	if cap(sc.Cols) < len(cols) {
		sc.Cols = make([][]query.Cell, len(cols))
	} else {
		sc.Cols = sc.Cols[:len(cols)]
	}
	if cap(sc.pointers) < len(cols) {
		sc.pointers = make([]vibejson.CompiledPointer, len(cols))
	} else {
		sc.pointers = sc.pointers[:len(cols)]
	}
	if cap(sc.fieldIdx) < len(cols) {
		sc.fieldIdx = make([]int, len(cols))
	} else {
		sc.fieldIdx = sc.fieldIdx[:len(cols)]
	}
	var ptrBuf []byte
	for i, name := range cols {
		ptrBuf = append(ptrBuf[:0], '/')
		for j := 0; j < len(name); j++ {
			switch name[j] {
			case '~':
				ptrBuf = append(ptrBuf, '~', '0')
			case '/':
				ptrBuf = append(ptrBuf, '~', '1')
			default:
				ptrBuf = append(ptrBuf, name[j])
			}
		}
		ptr, err := vibejson.CompilePointer(string(ptrBuf))
		if err != nil {
			sc.names = nil
			return err
		}
		sc.pointers[i] = ptr
	}
	return nil
}

// TempTableBatchInto extracts only the named top-level columns of a session
// temporary table into a query.TableBatch backed by scratch, avoiding building
// a store.Table or store.Snapshot. Columnar integer/dictionary temp tables are
// read directly without JSON encoding or parsing.
func (s *Session) TempTableBatchInto(
	ctx context.Context,
	name string,
	cols []string,
	scratch *TempTableBatchScratch,
) (query.TableBatch, bool, error) {
	if err := ctx.Err(); err != nil {
		return query.TableBatch{}, false, err
	}
	if s == nil || s.conn == nil || s.conn.temps == nil || scratch == nil {
		return query.TableBatch{}, false, nil
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return query.TableBatch{}, false, nil
	}
	if err := scratch.ensureCols(cols); err != nil {
		return query.TableBatch{}, true, err
	}
	rows := tbl.rows.count
	for c := range cols {
		if cap(scratch.Cols[c]) < rows {
			scratch.Cols[c] = make([]query.Cell, rows)
		} else {
			scratch.Cols[c] = scratch.Cols[c][:rows]
		}
	}
	if rows == 0 || len(cols) == 0 {
		return query.TableBatch{Table: name, Rows: rows, Columns: scratch.Cols}, true, nil
	}
	// Fast path: columnar temp table (integer or text PK) reads cells straight
	// from typed pages, dictionaries, and text key slabs with zero whole-row
	// JSON serialization.
	if d := tbl.rows.columns; d != nil {
		allFound := true
		for c, colName := range cols {
			fi := -1
			for i := range d.fields {
				if d.fields[i].name == colName {
					fi = i
					break
				}
			}
			if fi < 0 {
				allFound = false
				break
			}
			scratch.fieldIdx[c] = fi
		}
		if allFound {
			scratch.Arena = scratch.Arena[:0]
			scratch.Decoded = scratch.Decoded[:0]
			for c := range cols {
				fi := scratch.fieldIdx[c]
				f := &d.fields[fi]
				dst := scratch.Cols[c]
				if fi == d.primary && d.keys != nil {
					for r := range rows {
						start := len(scratch.Arena)
						scratch.Arena = d.keys.appendJSON(scratch.Arena, r)
						cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
						if parseErr != nil {
							return query.TableBatch{}, true, parseErr
						}
						dst[r] = cell
					}
				} else if f.text != nil {
					vals := f.text.values
					for r := range rows {
						dst[r] = vals[f.code(r)]
					}
				} else {
					for r := range rows {
						dst[r] = query.Int64Cell(d.integer(fi, r, tbl.rows.first))
					}
				}
			}
			return query.TableBatch{Table: name, Rows: rows, Columns: scratch.Cols}, true, nil
		}
	}
	scratch.Arena = scratch.Arena[:0]
	scratch.Decoded = scratch.Decoded[:0]
	var rowErr error
	r := 0
	tbl.rows.all(func(_ string, doc []byte) bool {
		if r&63 == 0 {
			if err := ctx.Err(); err != nil {
				rowErr = err
				return false
			}
		}
		if handled, err := extractTempRowFields(doc, cols, scratch, r); err != nil {
			rowErr = err
			return false
		} else if handled {
			r++
			return true
		}
		for c := range cols {
			raw, ok, err := scratch.pointers[c].GetRawTrusted(doc)
			if err != nil {
				rowErr = err
				return false
			}
			if !ok {
				scratch.Cols[c][r] = query.Cell{}
				continue
			}
			b := raw.Bytes()
			start := len(scratch.Arena)
			scratch.Arena = append(scratch.Arena, b...)
			cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
			if parseErr != nil {
				rowErr = parseErr
				return false
			}
			scratch.Cols[c][r] = cell
		}
		r++
		return true
	})
	if rowErr != nil {
		return query.TableBatch{}, true, rowErr
	}
	return query.TableBatch{Table: name, Rows: r, Columns: scratch.Cols}, true, nil
}

// extractTempRowFields scans a trusted JSON object once and extracts all
// requested top-level columns into scratch.Cols[c][row]. It returns handled=false
// for non-objects or escaped keys so the caller falls back to CompiledPointer.
func extractTempRowFields(doc []byte, cols []string, scratch *TempTableBatchScratch, row int) (bool, error) {
	i := skipJSONWS(doc, 0)
	if i >= len(doc) || doc[i] != '{' {
		return false, nil
	}
	i++
	// Clear target slots up front so missing columns stay invalid Cell{}.
	for c := range cols {
		scratch.Cols[c][row] = query.Cell{}
	}
	remaining := len(cols)
	first := true
	for {
		i = skipJSONWS(doc, i)
		if i >= len(doc) {
			return false, nil
		}
		if doc[i] == '}' {
			return true, nil
		}
		if !first {
			if doc[i] != ',' {
				return false, nil
			}
			i = skipJSONWS(doc, i+1)
		}
		first = false
		if i >= len(doc) || doc[i] != '"' {
			return false, nil
		}
		kStart := i + 1
		kEnd := kStart
		for kEnd < len(doc) && doc[kEnd] != '"' {
			if doc[kEnd] == '\\' {
				return false, nil
			}
			kEnd++
		}
		if kEnd >= len(doc) {
			return false, nil
		}
		key := doc[kStart:kEnd]
		i = skipJSONWS(doc, kEnd+1)
		if i >= len(doc) || doc[i] != ':' {
			return false, nil
		}
		vStart := skipJSONWS(doc, i+1)
		vEnd, ok := skipTrustedJSONVal(doc, vStart)
		if !ok {
			return false, nil
		}
		i = vEnd
		// Match against requested columns (handles duplicate names cleanly).
		var matchedCell query.Cell
		matched := false
		for c, col := range cols {
			if len(key) == len(col) && bytes.Equal(key, byteview.Bytes(col)) {
				if !matched {
					start := len(scratch.Arena)
					scratch.Arena = append(scratch.Arena, doc[vStart:vEnd]...)
					cell, parseErr := query.ParseJSONCellInto(scratch.Arena[start:len(scratch.Arena):len(scratch.Arena)], &scratch.Decoded)
					if parseErr != nil {
						return true, parseErr
					}
					matchedCell = cell
					matched = true
				}
				scratch.Cols[c][row] = matchedCell
				remaining--
			}
		}
		if remaining == 0 {
			return true, nil
		}
	}
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func skipTrustedJSONVal(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		i++
		for i < len(b) {
			if b[i] == '\\' {
				i += 2
				continue
			}
			if b[i] == '"' {
				return i + 1, true
			}
			i++
		}
		return 0, false
	case '{', '[':
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i++
				for i < len(b) {
					if b[i] == '\\' {
						i += 2
						continue
					}
					if b[i] == '"' {
						i++
						break
					}
					i++
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		return i, depth == 0
	default:
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				return i, true
			}
			i++
		}
		return i, true
	}
}

// TempTableDocs returns a snapshot copy of all live raw JSON documents in the
// named session temporary table (in deterministic insertion order).
func (s *Session) TempTableDocs(name string) ([][]byte, bool) {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return nil, false
	}
	tbl, _, _ := s.conn.temps.lookup(name)
	if tbl == nil {
		return nil, false
	}
	out := make([][]byte, 0, tbl.rows.count)
	for _, doc := range tbl.rows.all {
		out = append(out, slices.Clone(doc))
	}
	return out, true
}

// HasTempIndex reports whether an index belongs to a session temporary table.
func (s *Session) HasTempIndex(indexName, tableName string) bool {
	if s == nil || s.conn == nil {
		return false
	}
	return s.conn.isTempIndex(indexName, tableName)
}

// DiscardTemp destroys all session temporary tables and owned sequences
// (backing DISCARD ALL).
func (s *Session) DiscardTemp() {
	if s == nil || s.conn == nil || s.conn.temps == nil {
		return
	}
	s.conn.temps.discardAll()
}

// SessionLocal reports whether this prepared statement operates on or depends
// on session-scoped temporary tables. Protocol adapters use this to avoid
// routing temp operations onto independent pooled connections or recording
// temp DDL in the global catalog metadata registry.
func (p *Prepared) SessionLocal() bool {
	return p != nil && p.statement != nil && (p.statement.tempOp || p.statement.hasTempDep)
}
