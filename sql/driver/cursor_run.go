package driver

import "github.com/thesyncim/vibedb/query"

// Runs returns the cursor's result for a caller that reads whole columns with
// [query.Cursor.NextRun] instead of rows with Next. Advancing it advances c.
// It is valid until c closes.
func (c *Cursor) Runs() *query.Cursor {
	if c == nil || c.closed || c.rows == nil {
		return new(query.Cursor)
	}
	return &c.rows.cursor
}
