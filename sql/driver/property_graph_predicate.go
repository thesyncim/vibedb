package driver

import (
	"errors"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// Each walker owns one compiled row predicate. Only filtered graphs pay
// for an executor. Never retain borrowed request or document bytes.
type graphPredicate struct {
	key    string
	runner *compiledStmtRunner
}

func buildGraphPredicateSQL(alias, expr string) string {
	return "SELECT 1 FROM \"" + strings.ReplaceAll(alias, "\"", "\"\"") + "\" WHERE (" + expr + "\n)"
}

func (f *graphPredicate) prepare(key string) error {
	if key == "" || f.key == key {
		return nil
	}
	alias, expr, ok := strings.Cut(key, "\x00")
	if !ok || alias == "" || expr == "" {
		return errors.New("vibedb: missing graph edge predicate")
	}
	sql := buildGraphPredicateSQL(alias, expr)
	tree, err := sqlast.Parse(sql)
	if err != nil {
		return err
	}
	if tree.Where == nil || len(tree.From) != 1 || tree.Params != 0 || tree.Set != nil || tree.Limit != nil || tree.Offset != nil || tree.Having != nil || len(tree.GroupBy) != 0 {
		return errors.New("vibedb: expected a graph row predicate")
	}
	if err := validateGraphPredicateExpr(tree.Where, alias, nil); err != nil {
		return err
	}
	stmt, err := query.PrepareParsedStatement(sql, tree)
	if err != nil {
		return err
	}
	if f.runner != nil {
		f.runner.stmt.Release()
		f.runner.exec.Release()
	}
	f.key = strings.Clone(key)
	f.runner = &compiledStmtRunner{stmt: stmt}
	return nil
}

// SplitPropertyGraphPredicate splits a canonical "alias\x00where" predicate.
func SplitPropertyGraphPredicate(predicate string) (alias, where string) {
	if predicate == "" {
		return "", ""
	}
	alias, where, _ = strings.Cut(predicate, "\x00")
	return alias, where
}

// JoinPropertyGraphPredicate joins an edge alias and WHERE SQL into the
// canonical "alias\x00where" predicate representation.
func JoinPropertyGraphPredicate(alias, where string) string {
	if where == "" {
		return ""
	}
	return alias + "\x00" + where
}

// ValidatePropertyGraphPredicate parses and compiles a canonical edge predicate
// without retaining the executor.
func ValidatePropertyGraphPredicate(predicate string) error {
	if predicate == "" {
		return nil
	}
	var f graphPredicate
	err := f.prepare(predicate)
	f.release()
	return err
}

func validateGraphPredicateSchema(predicate string, schema *schemaMeta) error {
	if predicate == "" {
		return nil
	}
	alias, expr := SplitPropertyGraphPredicate(predicate)
	if alias == "" || expr == "" {
		return errors.New("vibedb: missing graph edge predicate")
	}
	tree, err := sqlast.Parse(buildGraphPredicateSQL(alias, expr))
	if err != nil {
		return err
	}
	if tree.Where == nil || len(tree.From) != 1 || tree.Params != 0 || tree.Set != nil || tree.Limit != nil || tree.Offset != nil || tree.Having != nil || len(tree.GroupBy) != 0 {
		return errors.New("vibedb: expected a graph row predicate")
	}
	return validateGraphPredicateExpr(tree.Where, alias, schema)
}

func validateGraphPredicateExpr(e *sqlast.Expr, alias string, schema *schemaMeta) error {
	if e == nil {
		return nil
	}
	if e.Subquery != nil {
		return errors.New("vibedb: property graph edge WHERE predicate must not contain subqueries")
	}
	if err := validateGraphPredicatePath(e.Path, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicatePath(e.RightPath, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicateScalar(e.ScalarLeft, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicateScalar(e.ScalarRight, alias, schema); err != nil {
		return err
	}
	for _, kid := range e.Kids {
		if err := validateGraphPredicateExpr(kid, alias, schema); err != nil {
			return err
		}
	}
	return nil
}

func validateGraphPredicateScalar(s *sqlast.ScalarExpr, alias string, schema *schemaMeta) error {
	if s == nil {
		return nil
	}
	if s.Kind == sqlast.ScalarSubquery || s.Subquery() != nil || s.IsExists() {
		return errors.New("vibedb: property graph edge WHERE predicate must not contain subqueries")
	}
	if s.Kind == sqlast.ScalarPredicate {
		return validateGraphPredicateExpr(s.Predicate(), alias, schema)
	}
	if err := validateGraphPredicatePath(s.Path, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicateScalar(s.Left, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicateScalar(s.Right, alias, schema); err != nil {
		return err
	}
	if err := validateGraphPredicateScalar(s.Else, alias, schema); err != nil {
		return err
	}
	for i := range s.Whens {
		if err := validateGraphPredicateExpr(s.Whens[i].Predicate, alias, schema); err != nil {
			return err
		}
		if err := validateGraphPredicateScalar(s.Whens[i].Match, alias, schema); err != nil {
			return err
		}
		if err := validateGraphPredicateScalar(s.Whens[i].Result, alias, schema); err != nil {
			return err
		}
	}
	return nil
}

func validateGraphPredicatePath(p *sqlast.PathExpr, alias string, schema *schemaMeta) error {
	if p == nil || len(p.Segments) == 0 || schema == nil {
		return nil
	}
	if p.Segments[0].IsIndex {
		return errors.New("vibedb: invalid column reference in property graph edge WHERE predicate")
	}
	col := p.Segments[0].Key
	if len(p.Segments) >= 2 && p.Segments[0].Key == alias && !p.Segments[1].IsIndex {
		col = p.Segments[1].Key
	}
	if !schemaMetaHasColumn(schema, col) {
		return fmt.Errorf("%w: column %q does not exist in edge table for property graph WHERE predicate", query.ErrUndefinedColumn, col)
	}
	return nil
}

func schemaMetaHasColumn(schema *schemaMeta, col string) bool {
	if schema == nil {
		return false
	}
	for i := range schema.Fields {
		if name, ok := unescapeTopLevelPointerKey(schema.Fields[i].Path); ok && name == col {
			return true
		}
	}
	return false
}

func (f *graphPredicate) release() {
	if f.runner != nil {
		f.runner.stmt.Release()
		f.runner.exec.Release()
		f.runner = nil
	}
	f.key = ""
}

func (f *graphPredicate) match(doc []byte, budget int64) (bool, error) {
	r := f.runner
	r.exec.Options.IntermediateBytes = budget
	r.rawSrc.Bind(doc)
	cur, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	match := err == nil && cur.Next()
	r.rawSrc.Bind(nil)
	r.exec.ClearBorrowedViews()
	return match, err
}
