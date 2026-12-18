package driver

import (
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Each walker owns one compiled row predicate. Only filtered graphs pay
// for an executor. Never retain borrowed request or document bytes.
type graphPredicate struct {
	key    string
	runner *compiledStmtRunner
}

func (f *graphPredicate) prepare(key string) error {
	if key == "" || f.key == key {
		return nil
	}
	alias, expr, ok := strings.Cut(key, "\x00")
	if !ok || alias == "" || expr == "" {
		return errors.New("vibedb: missing graph edge predicate")
	}
	sql := "SELECT 1 FROM \"" + strings.ReplaceAll(alias, "\"", "\"\"") + "\" WHERE (" + expr + "\n)"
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
