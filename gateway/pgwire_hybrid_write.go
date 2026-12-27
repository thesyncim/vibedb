package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type gatewayHybridInsertStatement struct {
	session          *postgresSession
	targetTable      string
	insertColumns    []string
	sourceStmt       pgwire.BackendStatement
	onConflictClause string
	returningClause  string
	returningStmt    *query.Statement
	params           int
	argScratch       []any
	sqlScratch       []byte
	targetIsTemp     bool
	closed           bool
}

func (s *postgresSession) prepareHybridInsertToPerm(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
		return nil, err
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if err := s.validatePermanentTablesExist(ctx, []string{parsed.Insert.Table}); err != nil {
		return nil, err
	}
	return s.buildHybridInsertStatement(ctx, text, parsed, parameterTypes, false)
}

func (s *postgresSession) prepareHybridInsertToTemp(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if s.tempSession == nil || !s.tempSession.HasTempTable(parsed.Insert.Table) {
		return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, parsed.Insert.Table)
	}
	return s.buildHybridInsertStatement(ctx, text, parsed, parameterTypes, true)
}

func (s *postgresSession) buildHybridInsertStatement(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []driver.ParamType,
	targetIsTemp bool,
) (pgwire.BackendStatement, error) {
	ins := parsed.Insert
	sourceSQL, err := extractInsertSelectSource(text, ins)
	if err != nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "INSERT ... SELECT source could not be extracted")
	}
	srcStmt, err := s.prepare(ctx, sourceSQL, parameterTypes)
	if err != nil {
		return nil, err
	}
	var retStmt *query.Statement
	if parsed.ReturnsRows() {
		retStmt, err = query.PrepareParsedStatement(text, statementReturningSelect(parsed))
		if err != nil {
			_ = srcStmt.Close()
			return nil, err
		}
	}
	var insertCols []string
	if len(ins.Columns) > 0 {
		insertCols = make([]string, len(ins.Columns))
		for i, c := range ins.Columns {
			insertCols[i] = strings.Clone(c.Spec())
		}
	}
	var onConflictClause, returningClause string
	if ins.Returning != nil {
		if retIdx := findTopLevelKeyword(strings.ToUpper(text[ins.SourcePos:]), "RETURNING"); retIdx >= 0 {
			returningClause = strings.TrimSuffix(strings.TrimSpace(text[ins.SourcePos+retIdx:]), ";")
		}
	}
	if ins.OnConflictPos > 0 && ins.OnConflictPos < len(text) {
		end := len(text)
		if ins.Returning != nil {
			if retIdx := findTopLevelKeyword(strings.ToUpper(text[ins.OnConflictPos:]), "RETURNING"); retIdx >= 0 {
				end = ins.OnConflictPos + retIdx
			}
		}
		onConflictClause = strings.TrimSuffix(strings.TrimSpace(text[ins.OnConflictPos:end]), ";")
	}

	st := &gatewayHybridInsertStatement{
		session:          s,
		targetTable:      ins.Table,
		targetIsTemp:     targetIsTemp,
		insertColumns:    insertCols,
		sourceStmt:       srcStmt,
		onConflictClause: onConflictClause,
		returningClause:  returningClause,
		returningStmt:    retStmt,
		params:           parsed.Params(),
	}
	s.statements[st] = struct{}{}
	return st, nil
}

func (p *gatewayHybridInsertStatement) Kind() sqlast.Kind { return sqlast.KindInsert }
func (p *gatewayHybridInsertStatement) ReturnsRows() bool { return p.returningStmt != nil }
func (p *gatewayHybridInsertStatement) NumParams() int    { return p.params }
func (p *gatewayHybridInsertStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.params {
		return driver.ParamInvalid
	}
	return p.sourceStmt.ParamKind(i)
}
func (p *gatewayHybridInsertStatement) ParamPosition(i int) int { return p.sourceStmt.ParamPosition(i) }
func (p *gatewayHybridInsertStatement) Columns() []string {
	if p.returningStmt == nil {
		return nil
	}
	return p.returningStmt.Columns()
}
func (p *gatewayHybridInsertStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.returningStmt == nil {
		return dst
	}
	return p.returningStmt.AppendSchema(dst)
}
func (p *gatewayHybridInsertStatement) SessionLocal() bool     { return true }
func (p *gatewayHybridInsertStatement) ReusableForParse() bool { return false }
func (p *gatewayHybridInsertStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.sourceStmt != nil {
		_ = p.sourceStmt.Close()
		p.sourceStmt = nil
	}
	if p.returningStmt != nil {
		p.returningStmt.Release()
		p.returningStmt = nil
	}
	delete(p.session.statements, p)
	return nil
}

func (p *gatewayHybridInsertStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if p.returningStmt != nil {
		return driver.Result{}, errors.New("gateway: INSERT RETURNING returns rows; use QueryInto")
	}
	return p.run(ctx, args, nil)
}

func (p *gatewayHybridInsertStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if p.returningStmt == nil {
		return errors.New("gateway: INSERT returns no rows; use Exec")
	}
	_, err := p.run(ctx, args, rows)
	return err
}

func (p *gatewayHybridInsertStatement) run(ctx context.Context, args []any, retRows *pgwire.BackendRows) (driver.Result, error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, distributedtxn.ErrTransactionExpired
	}

	var srcRows pgwire.BackendRows
	if err := p.sourceStmt.QueryInto(ctx, args, &srcRows); err != nil {
		return driver.Result{}, err
	}
	srcCols := p.sourceStmt.Columns()
	ncols := len(srcCols)
	if len(p.insertColumns) > 0 && ncols != len(p.insertColumns) {
		_ = srcRows.Close()
		return driver.Result{}, fmt.Errorf("gateway: INSERT column count (%d) does not match SELECT column count (%d)", len(p.insertColumns), ncols)
	}
	wholeDoc := len(p.insertColumns) == 0 && ncols == 1 && srcCols[0] == sqlast.DocumentColumn
	var numRows int
	var err error
	numRows, p.argScratch, err = collectHybridQueryArgsInto(p.argScratch[:0], &srcRows, ncols, wholeDoc)
	if err != nil {
		return driver.Result{}, err
	}
	flatArgs := p.argScratch

	if numRows == 0 {
		if retRows != nil {
			empty := &query.Result{Columns: make([]query.ResultColumn, len(p.returningStmt.Columns()))}
			for i, col := range p.returningStmt.Columns() {
				empty.Columns[i] = query.ResultColumn{Header: col}
			}
			cur, err := query.NewResultCursor(empty)
			if err != nil {
				return driver.Result{}, err
			}
			if err := retRows.SetMaterialized(cur, nil); err != nil {
				return driver.Result{}, err
			}
		}
		return driver.Result{RowsAffected: 0}, nil
	}

	p.sqlScratch = appendParameterizedInsertSQL(p.sqlScratch[:0], p.targetTable, p.insertColumns, numRows, ncols, p.onConflictClause, p.returningClause)
	builtSQL := byteview.String(p.sqlScratch)
	var targetStmt pgwire.BackendStatement
	if p.targetIsTemp {
		targetStmt, err = s.prepareDirectTemp(ctx, builtSQL, nil)
	} else {
		targetStmt, err = s.prepare(ctx, builtSQL, nil)
	}
	if err != nil {
		return driver.Result{}, err
	}
	defer targetStmt.Close()

	if retRows != nil {
		if err := targetStmt.QueryInto(ctx, flatArgs, retRows); err != nil {
			return driver.Result{}, err
		}
		return driver.Result{RowsAffected: int64(numRows)}, nil
	}
	return targetStmt.Exec(ctx, flatArgs)
}

type gatewayHybridTempCTASStatement struct {
	session    *postgresSession
	ct         *sqlast.CreateTableStmt
	sourceStmt pgwire.BackendStatement
	params     int
	argScratch []any
	sqlScratch []byte
	closed     bool
}

func (s *postgresSession) prepareHybridTempCTAS(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if ct == nil || ct.AsQuerySQL == "" {
		return nil, errors.New("gateway: CREATE TEMP TABLE AS requires a SELECT query")
	}
	srcStmt, err := s.prepare(ctx, ct.AsQuerySQL, parameterTypes)
	if err != nil {
		return nil, err
	}
	st := &gatewayHybridTempCTASStatement{
		session: s,
		ct: &sqlast.CreateTableStmt{
			Table:       strings.Clone(ct.Table),
			IfNotExists: ct.IfNotExists,
			OnCommit:    ct.OnCommit,
		},
		sourceStmt: srcStmt,
		params:     srcStmt.NumParams(),
	}
	s.statements[st] = struct{}{}
	return st, nil
}

func (p *gatewayHybridTempCTASStatement) Kind() sqlast.Kind { return sqlast.KindCreateTable }
func (p *gatewayHybridTempCTASStatement) ReturnsRows() bool { return false }
func (p *gatewayHybridTempCTASStatement) NumParams() int    { return p.params }
func (p *gatewayHybridTempCTASStatement) ParamKind(i int) driver.ParamKind {
	return p.sourceStmt.ParamKind(i)
}
func (p *gatewayHybridTempCTASStatement) ParamPosition(i int) int {
	return p.sourceStmt.ParamPosition(i)
}
func (p *gatewayHybridTempCTASStatement) Columns() []string { return nil }
func (p *gatewayHybridTempCTASStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (p *gatewayHybridTempCTASStatement) SessionLocal() bool     { return true }
func (p *gatewayHybridTempCTASStatement) ReusableForParse() bool { return false }
func (p *gatewayHybridTempCTASStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return errors.New("gateway: CREATE TEMP TABLE AS returns no rows; use Exec")
}
func (p *gatewayHybridTempCTASStatement) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	if p.sourceStmt != nil {
		_ = p.sourceStmt.Close()
		p.sourceStmt = nil
	}
	delete(p.session.statements, p)
	return nil
}

func (p *gatewayHybridTempCTASStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.txReadOnly && s.state == driver.SessionInTransaction {
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	ts, err := s.ensureTempSession(ctx)
	if err != nil {
		return driver.Result{}, err
	}
	if ts.HasTempTable(p.ct.Table) {
		if p.ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, p.ct.Table)
	}

	var srcRows pgwire.BackendRows
	if err := p.sourceStmt.QueryInto(ctx, args, &srcRows); err != nil {
		return driver.Result{}, err
	}
	cols := p.sourceStmt.Columns()
	if len(cols) == 0 {
		_ = srcRows.Close()
		return driver.Result{}, errors.New("gateway: CREATE TEMP TABLE AS SELECT produced no columns")
	}
	wholeDoc := len(cols) == 1 && cols[0] == sqlast.DocumentColumn
	var numRows int
	numRows, p.argScratch, err = collectHybridQueryArgsInto(p.argScratch[:0], &srcRows, len(cols), wholeDoc)
	if err != nil {
		return driver.Result{}, err
	}
	flatArgs := p.argScratch

	// Build CREATE TEMP TABLE statement. If autocommit & ON COMMIT DROP,
	// apply directly (no rows survive anyway).
	var createSB strings.Builder
	createSB.WriteString("CREATE TEMP TABLE ")
	if p.ct.IfNotExists {
		createSB.WriteString("IF NOT EXISTS ")
	}
	createSB.WriteString(quoteSQLIdentifier(p.ct.Table))
	if !wholeDoc {
		createSB.WriteString(" (")
		for i, col := range cols {
			if i > 0 {
				createSB.WriteString(", ")
			}
			createSB.WriteString(quoteSQLIdentifier(col))
			createSB.WriteString(" ANY")
		}
		createSB.WriteByte(')')
	}
	if p.ct.OnCommit != sqlast.OnCommitPreserveRows {
		createSB.WriteString(" ON COMMIT ")
		createSB.WriteString(p.ct.OnCommit.String())
	}

	createPrep, err := ts.Prepare(ctx, createSB.String())
	if err != nil {
		return driver.Result{}, err
	}
	_, err = createPrep.Exec(ctx, nil)
	_ = createPrep.Close()
	if err != nil {
		return driver.Result{}, err
	}
	s.invalidateCachesOnTempChange()

	if numRows == 0 || !ts.HasTempTable(p.ct.Table) {
		return driver.Result{RowsAffected: int64(numRows)}, nil
	}

	var insCols []string
	if !wholeDoc {
		insCols = cols
	}
	p.sqlScratch = appendParameterizedInsertSQL(p.sqlScratch[:0], p.ct.Table, insCols, numRows, len(cols), "", "")
	insPrep, err := ts.Prepare(ctx, byteview.String(p.sqlScratch))
	if err != nil {
		return driver.Result{}, err
	}
	res, err := insPrep.Exec(ctx, flatArgs)
	_ = insPrep.Close()
	return res, err
}

func collectHybridQueryArgsInto(dst []any, rows *pgwire.BackendRows, ncols int, wholeDoc bool) (int, []any, error) {
	flat := dst[:0]
	count := 0
	for rows.Next() {
		for ci := 0; ci < ncols; ci++ {
			val, err := queryCellToDriverArg(rows.Cell(ci), wholeDoc)
			if err != nil {
				_ = rows.Close()
				return 0, flat, err
			}
			flat = append(flat, val)
		}
		count++
	}
	if err := rows.Close(); err != nil {
		return 0, flat, err
	}
	return count, flat, nil
}

func appendParameterizedInsertSQL(dst []byte, targetTable string, cols []string, numRows, ncols int, onConflict, returning string) []byte {
	dst = append(dst[:0], "INSERT INTO "...)
	if strings.HasPrefix(targetTable, "pg_temp.") {
		dst = append(dst, "pg_temp."...)
		dst = appendQuotedSQLIdentifier(dst, strings.TrimPrefix(targetTable, "pg_temp."))
	} else {
		dst = appendQuotedSQLIdentifier(dst, targetTable)
	}
	if len(cols) > 0 {
		dst = append(dst, " ("...)
		for i, col := range cols {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = appendQuotedSQLIdentifier(dst, col)
		}
		dst = append(dst, ')')
	}
	dst = append(dst, " VALUES "...)
	for ri := 0; ri < numRows; ri++ {
		if ri > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(dst, '(')
		for ci := 0; ci < ncols; ci++ {
			if ci > 0 {
				dst = append(dst, ", "...)
			}
			dst = append(dst, '?')
		}
		dst = append(dst, ')')
	}
	if onConflict != "" {
		dst = append(dst, ' ')
		dst = append(dst, onConflict...)
	}
	if returning != "" {
		dst = append(dst, ' ')
		dst = append(dst, returning...)
	}
	return dst
}

func appendQuotedSQLIdentifier(dst []byte, name string) []byte {
	dst = append(dst, '"')
	for i := 0; i < len(name); i++ {
		if name[i] == '"' {
			dst = append(dst, '"', '"')
		} else {
			dst = append(dst, name[i])
		}
	}
	return append(dst, '"')
}

func queryCellToDriverArg(cell query.Cell, wholeDoc bool) (any, error) {
	if cell.IsNull() {
		return nil, nil
	}
	if wholeDoc {
		return append([]byte(nil), cell.JSON()...), nil
	}
	switch cell.Kind() {
	case query.TypeNull:
		return nil, nil
	case query.TypeBool:
		b, _ := cell.Bool()
		return b, nil
	case query.TypeNumber:
		return query.Number(string(cell.JSON())), nil
	case query.TypeString:
		var s string
		if err := vibejson.Unmarshal(cell.JSON(), &s); err != nil {
			return nil, err
		}
		return s, nil
	case query.TypeJSON:
		return vibejson.RawValue{Src: append([]byte(nil), cell.JSON()...)}, nil
	default:
		return string(cell.JSON()), nil
	}
}
