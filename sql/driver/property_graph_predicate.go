package driver

import (
	"errors"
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
