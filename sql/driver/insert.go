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
	text, err := InsertSQL(table, columns...)
	if err != nil {
		return nil, err
	}
	return s.Prepare(ctx, text)
}

// InsertSQL builds the shared parameterized row writer for embedded and
// cluster sessions. Identifiers are quoted separately from values.
func InsertSQL(table string, columns ...string) (string, error) {
	if table == "" || len(columns) == 0 {
		return "", errors.New("vibedb: insert requires a table and columns")
	}
	var q strings.Builder
	q.WriteString("INSERT INTO ")
	q.WriteString(quoteSQLIdent(table))
	q.WriteByte('(')
	for i, c := range columns {
		if c == "" {
			return "", errors.New("vibedb: empty insert column")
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
	return q.String(), nil
}
