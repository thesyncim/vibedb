package driver

import (
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
)

// ClusterForeignKey describes a single-column FOREIGN KEY declared on a
// replicated cluster table.
type ClusterForeignKey struct {
	Name      string
	Column    string
	Pointer   string
	RefTable  string
	RefColumn string
	OnDelete  vibesql.ReferentialAction
	OnUpdate  vibesql.ReferentialAction
}

// ClusterTableConstraints holds compiled DEFAULT, SERIAL/IDENTITY, GENERATED
// ALWAYS AS (...) STORED, CHECK, and FOREIGN KEY metadata for a replicated
// cluster table's CREATE TABLE declaration.
type ClusterTableConstraints struct {
	meta         *tableMeta
	hasDefault   bool
	hasIdentity  bool
	hasGenerated bool
	hasCheck     bool
	fks          []ClusterForeignKey
	autoPaths    map[string]struct{} // JSON pointers with DEFAULT or SERIAL/IDENTITY
}

// CompileClusterTableConstraints compiles all column DEFAULT, SERIAL/IDENTITY,
// GENERATED ALWAYS AS (...) STORED, column/table CHECK, and FOREIGN KEY
// constraints declared in createTableSQL. Tables without these clauses return
// (nil, nil) so callers incur zero overhead on the fast path.
func CompileClusterTableConstraints(createTableSQL string) (*ClusterTableConstraints, error) {
	if strings.TrimSpace(createTableSQL) == "" {
		return nil, nil
	}
	stmt, err := vibesql.ParseStatement(createTableSQL)
	if err != nil {
		return nil, err
	}
	if stmt == nil || stmt.Kind != vibesql.KindCreateTable || stmt.CreateTable == nil {
		return nil, nil
	}
	ct := stmt.CreateTable
	var fields []schemaFieldMeta
	var checks []string
	var fks []ClusterForeignKey
	seenFKs := make(map[ClusterForeignKey]struct{})
	addFK := func(fk ClusterForeignKey) {
		if _, dup := seenFKs[fk]; dup {
			return
		}
		seenFKs[fk] = struct{}{}
		fks = append(fks, fk)
	}
	var autoPaths map[string]struct{}
	hasGenerated := false
	hasIdentity := false
	markAuto := func(ptr string) {
		if autoPaths == nil {
			autoPaths = make(map[string]struct{}, 2)
		}
		autoPaths[ptr] = struct{}{}
	}
	for _, col := range ct.Columns {
		if col.Path != nil {
			ptr := string(col.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			var f schemaFieldMeta
			f.Path = ptr
			include := false
			if col.HasDefault && strings.TrimSpace(col.DefaultSQL) != "" {
				f.DefaultSQL = col.DefaultSQL
				markAuto(ptr)
				include = true
			}
			if col.Serial != vibesql.SerialNone {
				seqName := ct.Table + "_" + colName + "_seq"
				f.IdentitySequence = seqName
				f.DefaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
				hasIdentity = true
				markAuto(ptr)
				include = true
			} else if col.Identity != vibesql.IdentityNone {
				seqName := ct.Table + "_" + colName + "_seq"
				f.IdentitySequence = seqName
				if col.Identity == vibesql.IdentityAlways {
					f.Identity = "always"
				} else {
					f.Identity = "by_default"
				}
				hasIdentity = true
				markAuto(ptr)
				include = true
			}
			if col.HasGenerated && strings.TrimSpace(col.GeneratedSQL) != "" {
				f.GeneratedExpr = col.GeneratedSQL
				hasGenerated = true
				include = true
			}
			if include {
				fields = append(fields, f)
			}
			if col.ForeignKey != nil {
				addFK(clusterFKFromDef(ct.Table, colName, ptr, col.ForeignKey))
			} else if col.References != "" {
				addFK(ClusterForeignKey{
					Name:      ct.Table + "_" + colName + "_fkey",
					Column:    colName,
					Pointer:   ptr,
					RefTable:  col.References,
					RefColumn: "",
				})
			}
		}
		if strings.TrimSpace(col.CheckSQL) != "" {
			checks = append(checks, col.CheckSQL)
		}
	}
	for _, fkDef := range ct.ForeignKeys {
		if len(fkDef.Columns) == 1 && fkDef.Columns[0] != nil {
			ptr := string(fkDef.Columns[0].AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			addFK(clusterFKFromDef(ct.Table, colName, ptr, &fkDef))
		}
	}
	for _, chkSQL := range ct.CheckSQLs {
		if strings.TrimSpace(chkSQL) != "" {
			checks = append(checks, chkSQL)
		}
	}
	if len(fields) == 0 && len(checks) == 0 && len(fks) == 0 {
		return nil, nil
	}
	meta := &tableMeta{Checks: checks}
	if len(fields) != 0 {
		meta.Schema = &schemaMeta{Fields: fields}
	}
	// Pre-compile once at catalog snapshot load so steady-state writes are warm.
	cc := meta.compiledConstraintsFor()
	for i := range cc.defaults {
		if cc.defaults[i].runner.compileErr != nil {
			return nil, fmt.Errorf("vibedb: compile DEFAULT (%s): %w", cc.defaults[i].defaultSQL, cc.defaults[i].runner.compileErr)
		}
	}
	for i := range cc.checks {
		if cc.checks[i].runner.compileErr != nil {
			return nil, fmt.Errorf("vibedb: compile CHECK (%s): %w", cc.checks[i].sql, cc.checks[i].runner.compileErr)
		}
	}
	return &ClusterTableConstraints{
		meta:         meta,
		hasDefault:   len(cc.defaults) != 0,
		hasIdentity:  hasIdentity,
		hasGenerated: hasGenerated,
		hasCheck:     len(cc.checks) != 0,
		fks:          fks,
		autoPaths:    autoPaths,
	}, nil
}

func clusterFKFromDef(table, colName, ptr string, def *vibesql.ForeignKeyDef) ClusterForeignKey {
	name := def.Name
	if name == "" {
		name = table + "_" + colName + "_fkey"
	}
	refCol := ""
	if len(def.RefColumns) == 1 && def.RefColumns[0] != nil {
		refCol = strings.TrimPrefix(string(def.RefColumns[0].AppendPointer(nil)), "/")
	}
	return ClusterForeignKey{
		Name:      name,
		Column:    colName,
		Pointer:   ptr,
		RefTable:  def.RefTable,
		RefColumn: refCol,
		OnDelete:  def.OnDelete,
		OnUpdate:  def.OnUpdate,
	}
}

// HasDefaults reports whether the table declares at least one column DEFAULT,
// SERIAL/IDENTITY, or GENERATED ALWAYS AS (...) STORED column that must be
// materialized on INSERT.
func (c *ClusterTableConstraints) HasDefaults() bool {
	return c != nil && (c.hasDefault || c.hasIdentity || c.hasGenerated)
}

// HasIdentity reports whether the table declares a SERIAL or IDENTITY column.
func (c *ClusterTableConstraints) HasIdentity() bool {
	return c != nil && c.hasIdentity
}

// HasAutoValueFor reports whether the given RFC 6901 pointer (e.g. "/id") has
// a DEFAULT, SERIAL, or IDENTITY value that can populate an omitted column.
func (c *ClusterTableConstraints) HasAutoValueFor(pointer string) bool {
	if c == nil || len(c.autoPaths) == 0 {
		return false
	}
	_, ok := c.autoPaths[pointer]
	return ok
}

// ForeignKeys returns all declared single-column FOREIGN KEY constraints.
func (c *ClusterTableConstraints) ForeignKeys() []ClusterForeignKey {
	if c == nil {
		return nil
	}
	return c.fks
}

// HasGenerated reports whether the table declares at least one GENERATED ALWAYS
// AS (...) STORED column.
func (c *ClusterTableConstraints) HasGenerated() bool {
	return c != nil && c.hasGenerated
}

// HasChecks reports whether the table declares at least one CHECK constraint.
func (c *ClusterTableConstraints) HasChecks() bool {
	return c != nil && c.hasCheck
}

// ApplyDefaults injects declared column DEFAULT values and computes GENERATED
// ALWAYS AS (...) STORED columns into document on INSERT.
func (c *ClusterTableConstraints) ApplyDefaults(document []byte, maxDocumentBytes int) ([]byte, error) {
	return c.ApplyDefaultsWithIdentity(document, maxDocumentBytes, vibesql.InsertOverridingNone, nil)
}

// ApplyDefaultsWithIdentity injects DEFAULT, SERIAL/IDENTITY (using
// seqProvider), and GENERATED ALWAYS AS (...) STORED values on INSERT,
// enforcing OVERRIDING SYSTEM VALUE on GENERATED ALWAYS AS IDENTITY columns.
func (c *ClusterTableConstraints) ApplyDefaultsWithIdentity(
	document []byte,
	maxDocumentBytes int,
	overriding vibesql.InsertOverriding,
	seqProvider query.SequenceProvider,
) ([]byte, error) {
	if c == nil || (!c.hasDefault && !c.hasIdentity && !c.hasGenerated) {
		return document, nil
	}
	return applyColumnDefaultsAndIdentity(document, c.meta, maxDocumentBytes, overriding, seqProvider)
}

// ApplyGenerated recomputes all GENERATED ALWAYS AS (...) STORED columns on
// document after an UPDATE.
func (c *ClusterTableConstraints) ApplyGenerated(document []byte, maxDocumentBytes int) ([]byte, error) {
	if c == nil || !c.hasGenerated {
		return document, nil
	}
	return applyGeneratedColumns(document, c.meta, maxDocumentBytes, false)
}

// ValidateUpdateAssignments rejects explicit non-DEFAULT assignments to
// GENERATED ALWAYS AS (...) STORED columns with ErrGeneratedColumnWrite.
func (c *ClusterTableConstraints) ValidateUpdateAssignments(assignments []vibesql.UpdateAssignment) error {
	if c == nil || !c.hasGenerated {
		return nil
	}
	for i := range assignments {
		if isGeneratedColumn(c.meta, assignments[i].Column) && assignments[i].Value.Kind != vibesql.OperandDefault {
			return fmt.Errorf("%w: column %q", ErrGeneratedColumnWrite, assignments[i].Column)
		}
	}
	return nil
}

// ValidateCheck evaluates every declared CHECK constraint against document,
// returning ErrCheckViolation (SQLSTATE 23514) when any predicate evaluates to
// FALSE.
func (c *ClusterTableConstraints) ValidateCheck(document []byte) error {
	if c == nil || !c.hasCheck {
		return nil
	}
	return validateCheckConstraints(c.meta, document)
}

func validateClusterDefaultExpression(text string, pos int, column *vibesql.ColumnDef) error {
	refuse := func(reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if column.Path == nil || len(column.Path.Segments) != 1 || column.Path.Segments[0].IsIndex {
		return refuse("nested column DEFAULT is not supported on the cluster endpoint")
	}
	defaultSQL := strings.TrimSpace(column.DefaultSQL)
	if defaultSQL == "" {
		return refuse("empty column DEFAULT is not supported on the cluster endpoint")
	}
	lower := strings.ToLower(defaultSQL)
	if strings.Contains(lower, "nextval(") || strings.Contains(lower, "currval(") ||
		strings.Contains(lower, "lastval(") || strings.Contains(lower, "setval(") {
		return refuse("sequence-backed column DEFAULT is not supported on the cluster endpoint: distributed sequences are not supported")
	}
	if _, ok := parseStaticDefaultLiteralJSON(defaultSQL); ok {
		return nil
	}
	if _, err := evalDefaultExpressionJSON(defaultSQL, 64*1024, nil); err != nil {
		return refuse("column DEFAULT (" + defaultSQL + ") is not supported on the cluster endpoint: " + err.Error())
	}
	return nil
}

func validateClusterCheckExpression(text string, pos int, checkSQL string) error {
	trimmed := strings.TrimSpace(checkSQL)
	if trimmed == "" {
		return vibesql.NewFeatureNotSupportedError(text, pos, "empty CHECK constraint is not supported on the cluster endpoint")
	}
	stmt, err := query.PrepareStatement("SELECT 1 FROM _check WHERE NOT (" + trimmed + ")")
	if err != nil {
		return vibesql.NewFeatureNotSupportedError(text, pos, "CHECK constraint ("+trimmed+") cannot be evaluated on the cluster endpoint: "+err.Error())
	}
	stmt.Release()
	return nil
}

func validateClusterForeignKeyDef(text string, fk *vibesql.ForeignKeyDef) error {
	if fk == nil {
		return nil
	}
	refuse := func(reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, fk.Pos, reason)
	}
	if len(fk.Columns) > 1 || len(fk.RefColumns) > 1 {
		return refuse("composite FOREIGN KEY constraints are not supported on the cluster endpoint: only single-column foreign keys are supported")
	}
	if fk.OnDelete == vibesql.ReferentialSetDefault {
		return refuse("FOREIGN KEY ... ON DELETE SET DEFAULT is not supported on the cluster endpoint")
	}
	if fk.OnUpdate == vibesql.ReferentialSetDefault {
		return refuse("FOREIGN KEY ... ON UPDATE SET DEFAULT is not supported on the cluster endpoint")
	}
	return nil
}
