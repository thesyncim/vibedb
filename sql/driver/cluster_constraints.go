package driver

import (
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
)

// ClusterTableConstraints holds compiled DEFAULT and CHECK evaluators for a
// replicated cluster table's CREATE TABLE declaration. It reuses the embedded
// engine's zero-allocation compiled constraints so gateway write preparation
// and replicated apply evaluate identical SQL semantics.
type ClusterTableConstraints struct {
	meta         *tableMeta
	hasDefault   bool
	hasGenerated bool
	hasCheck     bool
}

// CompileClusterTableConstraints compiles all column DEFAULT, GENERATED ALWAYS
// AS (...) STORED, and column/table CHECK constraints declared in
// createTableSQL. Tables without these clauses return (nil, nil) so callers
// incur zero overhead on the fast path.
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
	hasGenerated := false
	for _, col := range ct.Columns {
		if col.Path != nil {
			var f schemaFieldMeta
			f.Path = string(col.Path.AppendPointer(nil))
			include := false
			if col.HasDefault && strings.TrimSpace(col.DefaultSQL) != "" {
				f.DefaultSQL = col.DefaultSQL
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
		}
		if strings.TrimSpace(col.CheckSQL) != "" {
			checks = append(checks, col.CheckSQL)
		}
	}
	for _, chkSQL := range ct.CheckSQLs {
		if strings.TrimSpace(chkSQL) != "" {
			checks = append(checks, chkSQL)
		}
	}
	if len(fields) == 0 && len(checks) == 0 {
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
		hasGenerated: hasGenerated,
		hasCheck:     len(cc.checks) != 0,
	}, nil
}

// HasDefaults reports whether the table declares at least one column DEFAULT or
// GENERATED ALWAYS AS (...) STORED column that must be materialized on INSERT.
func (c *ClusterTableConstraints) HasDefaults() bool {
	return c != nil && (c.hasDefault || c.hasGenerated)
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
// ALWAYS AS (...) STORED columns into document on INSERT. Rejects explicit
// values supplied for generated columns with ErrGeneratedColumnWrite.
func (c *ClusterTableConstraints) ApplyDefaults(document []byte, maxDocumentBytes int) ([]byte, error) {
	if c == nil || (!c.hasDefault && !c.hasGenerated) {
		return document, nil
	}
	return applyColumnDefaults(document, c.meta, maxDocumentBytes)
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
