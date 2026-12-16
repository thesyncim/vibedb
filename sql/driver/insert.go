package driver

import (
	"context"
	"errors"
	"strings"
)

// PrepareInsert prepares a typed row writer. Table and column names are
// individual identifiers, never SQL fragments. Pass values in this order to
// Prepared.Exec. Omitted columns follow the normal INSERT default rules.
func (s *Session) PrepareInsert(ctx context.Context, table string, columns ...string) (*Prepared, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	if table == "" || len(columns) == 0 {
		return nil, errors.New("vibedb: insert requires a table and columns")
	}
	var q strings.Builder
	q.WriteString("INSERT INTO ")
	q.WriteString(quoteSQLIdent(table))
	q.WriteByte('(')
	for i, c := range columns {
		if c == "" {
			return nil, errors.New("vibedb: empty insert column")
		}
		if i > 0 {
			q.WriteByte(',')
		}
		q.WriteString(quoteSQLIdent(c))
	}
	q.WriteString(") VALUES (?")
	for i := 1; i < len(columns); i++ {
		q.WriteString(",?")
	}
	q.WriteByte(')')
	return s.Prepare(ctx, q.String())
}
