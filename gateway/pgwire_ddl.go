package gateway

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func postgresDDLKind(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindCreateIndex, sqlast.KindAlterTable,
		sqlast.KindDropIndex, sqlast.KindTruncate, sqlast.KindCreateView, sqlast.KindDropView:
		return true
	}
	return false
}

// ValidateClusterDDL refuses, by name, every schema statement the cluster
// cannot carry out and then enforce. A replicated table is a placement keyed
// by one primary-key column whose rows the shard validates only against column
// types and NOT NULL; a constraint accepted in the declaration but never
// checked on a write would silently admit violating rows. ALTER TABLE accepts
// only ADD COLUMN of a nullable column with no constraints: every other action
// would need a coordinated rewrite of existing rows that does not exist, and a
// NOT NULL column cannot be added to rows that lack it.
func ValidateClusterDDL(text string, statement *sqlast.Statement) error {
	if statement == nil {
		return nil
	}
	refuse := func(pos int, reason string) error {
		return sqlast.NewFeatureNotSupportedError(text, pos, reason)
	}
	switch statement.Kind {
	case sqlast.KindCreateTable:
		create := statement.CreateTable
		if create == nil || create.AsQuery != nil {
			return nil
		}
		if create.AccessMethod != "" {
			return refuse(create.Pos, "CREATE TABLE ... USING is not supported on the cluster endpoint")
		}
		if len(create.PrimaryKey) != 1 {
			return refuse(create.Pos, "a cluster table requires exactly one single-column PRIMARY KEY, which is its placement key")
		}
		if len(create.UniqueConstraints) != 0 {
			return refuse(create.Pos, "UNIQUE constraints are not supported on the cluster endpoint: uniqueness across shards is not enforced")
		}
		if len(create.CheckConstraints) != 0 {
			return refuse(create.Pos, "CHECK constraints are not supported on the cluster endpoint: cluster writes do not evaluate them")
		}
		if len(create.ForeignKeys) != 0 {
			return refuse(create.Pos, "FOREIGN KEY constraints are not supported on the cluster endpoint: references across tables are not enforced")
		}
		for i := range create.Columns {
			if err := clusterColumnRefusal(text, &create.Columns[i], false); err != nil {
				return err
			}
		}
	case sqlast.KindAlterTable:
		alter := statement.AlterTable
		if alter == nil {
			return nil
		}
		if alter.Action != sqlast.AlterAddColumn {
			return refuse(alter.Pos, "ALTER TABLE on the cluster endpoint supports only ADD COLUMN; "+
				"DROP COLUMN, RENAME, ALTER COLUMN (TYPE, SET/DROP NOT NULL, SET/DROP DEFAULT), and ADD/DROP CONSTRAINT are not supported")
		}
		return clusterColumnRefusal(text, &alter.Column, true)
	}
	return nil
}

func clusterColumnRefusal(text string, column *sqlast.ColumnDef, added bool) error {
	refuse := func(what string) error {
		return sqlast.NewFeatureNotSupportedError(text, column.Pos,
			what+" is not supported on the cluster endpoint: cluster writes do not apply or enforce it")
	}
	switch {
	case column.Serial != sqlast.SerialNone:
		return refuse("SERIAL (a sequence-backed default)")
	case column.Identity != sqlast.IdentityNone:
		return refuse("GENERATED AS IDENTITY")
	case column.HasGenerated:
		return refuse("a GENERATED ALWAYS AS (...) STORED column")
	case column.HasDefault:
		return refuse("a column DEFAULT")
	case column.CheckExpr != nil:
		return refuse("a column CHECK constraint")
	case column.ForeignKey != nil || column.References != "":
		return refuse("REFERENCES (a foreign key)")
	case column.Unique:
		return refuse("a column UNIQUE constraint")
	}
	if added && (column.PrimaryKey || column.Required) {
		return sqlast.NewFeatureNotSupportedError(text, column.Pos,
			"ALTER TABLE ... ADD COLUMN on the cluster endpoint adds a nullable column only: existing rows have no value for a NOT NULL or PRIMARY KEY column")
	}
	return nil
}

// rejectExistingColumn answers ADD COLUMN of a declared column with 42701
// before the schema rollout, which would otherwise fail it as an internal
// rollout conflict. IF NOT EXISTS stays a no-op handled by the rollout.
func (s *postgresSession) rejectExistingColumn(statement *sqlast.Statement) error {
	if statement == nil || statement.Kind != sqlast.KindAlterTable || statement.AlterTable == nil ||
		statement.AlterTable.Action != sqlast.AlterAddColumn || statement.AlterTable.IfNotExists ||
		statement.AlterTable.Column.Path == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil
	}
	info, ok := snapshot.declaredTableInfo(statement.AlterTable.Table)
	if !ok {
		return nil
	}
	path := string(statement.AlterTable.Column.Path.AppendPointer(nil))
	for _, column := range info.Columns {
		if column.Path == path {
			return fmt.Errorf("%w: %q", driver.ErrColumnExists, statement.AlterTable.Column.Path.Spec())
		}
	}
	return nil
}

type postgresDDLStatement struct{ postgresWriteStatement }

func (s *postgresSession) prepareDDL(text string, parsed *sqlast.Statement) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilitySchema); err != nil {
		return nil, err
	}
	if err := rejectReplicatedUniqueIndex(text, parsed); err != nil {
		return nil, err
	}
	if err := ValidateClusterDDL(text, parsed); err != nil {
		return nil, err
	}
	if err := s.rejectExistingColumn(parsed); err != nil {
		return nil, err
	}
	isViewDDL := parsed.Kind == sqlast.KindCreateView || parsed.Kind == sqlast.KindDropView
	if !isViewDDL && s.backend.DDL == nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "coordinated SQL DDL is not configured for this endpoint")
	}
	p := &postgresDDLStatement{postgresWriteStatement: postgresWriteStatement{
		session: s, text: strings.Clone(text), kind: parsed.Kind,
	}}
	s.statements[p] = struct{}{}
	return p, nil
}

func (p *postgresDDLStatement) Close() error {
	delete(p.session.statements, p)
	return p.postgresWriteStatement.Close()
}

func (p *postgresDDLStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed schema changes require auto-commit mode")
	}
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, err
	}
	if s.flag.Canceled() {
		return driver.Result{}, query.ErrCanceled
	}
	ctx, cancel := context.WithCancel(ctx)
	s.cancelMu.Lock()
	s.cancel = cancel
	if s.flag.Canceled() {
		cancel()
	}
	s.cancelMu.Unlock()
	defer func() { s.cancelMu.Lock(); s.cancel = nil; s.cancelMu.Unlock(); cancel() }()
	ctx, err := serviceauthz.WithAuthority(ctx, s.authority)
	if err != nil {
		return driver.Result{}, err
	}
	if p.kind == sqlast.KindCreateView || p.kind == sqlast.KindDropView {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		hasTable := func(name string) bool {
			if s.backend.Executor == nil || s.backend.Executor.catalog == nil {
				return false
			}
			snap := s.backend.Executor.catalog.Current()
			if snap == nil {
				return false
			}
			for _, prof := range snap.ReplicatedTableProfiles() {
				if prof.Table == name {
					return true
				}
			}
			return false
		}
		if p.kind == sqlast.KindCreateView {
			if err := s.backend.viewRegistry().createView(parsed.CreateView, p.text, hasTable); err != nil {
				return driver.Result{}, err
			}
		} else {
			if err := s.backend.viewRegistry().dropView(parsed.DropView, hasTable); err != nil {
				return driver.Result{}, err
			}
		}
		return driver.Result{}, nil
	}
	if p.kind == sqlast.KindCreateTable {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err == nil &&
			parsed.CreateTable != nil && parsed.CreateTable.AsQuery != nil {
			return p.execCreateTableAsSelect(ctx, parsed.CreateTable)
		}
	}
	return driver.Result{}, s.backend.DDL(ctx, s.authority, p.text)
}

func (p *postgresDDLStatement) execCreateTableAsSelect(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
) (driver.Result, error) {
	s := p.session
	if s.backend.Executor == nil || s.backend.DDL == nil || s.backend.Write == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed CREATE TABLE AS SELECT requires executor, DDL, and write backends")
	}
	sourceRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL: ct.AsQuerySQL, Class: ClassBatch,
	})
	if err != nil {
		return driver.Result{}, err
	}
	if len(sourceRes.Columns) == 0 {
		return driver.Result{}, ErrMalformedRequest
	}
	pkIdx := 0
	for i, col := range sourceRes.Columns {
		if strings.EqualFold(col.Name, "id") {
			pkIdx = i
			break
		}
	}
	pkType := "TEXT"
	for _, row := range sourceRes.Rows {
		if pkIdx < len(row) && !row[pkIdx].Null && len(row[pkIdx].Bytes) > 0 {
			b := row[pkIdx].Bytes
			if b[0] == '"' {
				pkType = "TEXT"
			} else if string(b) == "true" || string(b) == "false" {
				pkType = "BOOLEAN"
			} else {
				pkType = "DOUBLE PRECISION"
				if !bytes.ContainsAny(b, ".eE") {
					pkType = "INTEGER"
				}
			}
			break
		}
	}
	var createSQL strings.Builder
	createSQL.WriteString("CREATE TABLE ")
	if ct.IfNotExists {
		createSQL.WriteString("IF NOT EXISTS ")
	}
	createSQL.WriteString(quoteSQLIdentifier(ct.Table))
	createSQL.WriteString(" (")
	for i, col := range sourceRes.Columns {
		if i > 0 {
			createSQL.WriteString(", ")
		}
		createSQL.WriteString(quoteSQLIdentifier(col.Name))
		if i == pkIdx {
			createSQL.WriteString(" ")
			createSQL.WriteString(pkType)
			createSQL.WriteString(" PRIMARY KEY")
		} else {
			createSQL.WriteString(" ANY")
		}
	}
	createSQL.WriteByte(')')
	if err := s.backend.DDL(ctx, s.authority, createSQL.String()); err != nil {
		return driver.Result{}, err
	}
	if len(sourceRes.Rows) == 0 {
		return driver.Result{}, nil
	}
	var insSQL strings.Builder
	insSQL.WriteString("INSERT INTO ")
	insSQL.WriteString(quoteSQLIdentifier(ct.Table))
	insSQL.WriteString(" VALUES ")
	colKeys := make([][]byte, len(sourceRes.Columns))
	for ci, col := range sourceRes.Columns {
		colName := col.Name
		keyBytes, err := vibejson.Marshal(&colName)
		if err != nil {
			return driver.Result{}, err
		}
		colKeys[ci] = keyBytes
	}
	var docArena []byte
	docParams := make([]shardservice.Param, 0, len(sourceRes.Rows))
	for i, row := range sourceRes.Rows {
		if i > 0 {
			insSQL.WriteString(", ")
		}
		insSQL.WriteString("(?)")
		start := len(docArena)
		docArena = append(docArena, '{')
		for ci := range sourceRes.Columns {
			if ci > 0 {
				docArena = append(docArena, ',')
			}
			docArena = append(docArena, colKeys[ci]...)
			docArena = append(docArena, ':')
			if ci >= len(row) || row[ci].Null {
				docArena = append(docArena, "null"...)
			} else {
				docArena = append(docArena, row[ci].Bytes...)
			}
		}
		docArena = append(docArena, '}')
		end := len(docArena)
		docParams = append(docParams, shardservice.DocumentBytesParam(docArena[start:end:end]))
	}
	res, err := s.backend.Write(ctx, s.authority, Query{
		SQL: insSQL.String(), Params: docParams, Class: ClassBatch,
	})
	if err != nil {
		return driver.Result{}, err
	}
	var affected int64
	if res != nil {
		affected = res.RowsAffected
	}
	return driver.Result{RowsAffected: affected}, nil
}
