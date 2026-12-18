package driver

import "github.com/thesyncim/vibedb/query"

// BorrowResultSet exposes the remaining row-major cells of an in-memory
// exported cursor without moving it. The view expires on advance or close.
// Spilled or backend-managed portals require a regular FETCH.
func (c *Cursor) BorrowResultSet(index int) ([]string, []query.OutputColumn, []query.Cell, bool) {
	if c == nil || c.closed || c.rows == nil || index < 0 || index >= len(c.rows.pendingPortals) {
		return nil, nil, nil, false
	}
	// The small in-memory prefix is below the default result budgets.
	// Explicit quotas must go through Exec.PortalRows for exact accounting.
	opts := &c.rows.conn.exec.Options
	if opts.ResultRows > 0 || opts.ResultBytes > 0 || opts.Cancel != nil && opts.Cancel.Canceled() {
		return nil, nil, nil, false
	}
	p := &c.rows.pendingPortals[index]
	if p.spill != nil || p.position < 0 || len(p.columns) == 0 || len(p.cells) != p.rowCount*len(p.columns) {
		return nil, nil, nil, false
	}
	return p.columns, p.schema, p.cells[min(p.position, p.rowCount)*len(p.columns):], true
}

// ConsumeResultSets applies FETCH ALL positions for a prefix already delivered
// by the native transport. The registry stays pinned by the CALL lease.
func (c *Cursor) ConsumeResultSets(count int) bool {
	if count <= 0 || c == nil || c.closed || c.rows == nil || count > len(c.rows.pendingPortals) {
		return false
	}
	for i := range count {
		if _, _, _, ok := c.BorrowResultSet(i); !ok {
			return false
		}
	}
	for i := range count {
		p := &c.rows.pendingPortals[i]
		p.position = p.rowCount + 1
	}
	c.rows.pendingPortals = c.rows.pendingPortals[count:]
	return true
}
