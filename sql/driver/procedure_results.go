package driver

import (
	sqldriver "database/sql/driver"
	"io"
)

var _ sqldriver.RowsNextResultSet = (*rows)(nil)

// HasNextResultSet never moves the portal. In particular database/sql
// invokes it on EOF even when the caller intends to FETCH separately.
func (r *rows) HasNextResultSet() bool {
	return !r.closed && len(r.pendingPortals) > 0
}

func (r *rows) NextResultSet() error {
	if !r.HasNextResultSet() {
		return io.EOF
	}
	// The connection pins the registry until Close, so the pending entry
	// already describes the projection. Only FETCH needs to resolve it.
	p := &r.pendingPortals[0]
	cmd := PortalCommand{Name: p.name, All: true}
	registry := &r.conn.portals
	cursor, err := cmd.Fetch(registry, &r.conn.exec)
	if err != nil {
		return err
	}
	r.pendingPortals = r.pendingPortals[1:]
	r.cursor = cursor
	r.resultColumns = p.columns
	// Metadata for the initial CALL row does not describe the portal.
	r.stmt = nil
	clear(r.schema)
	r.schema = append(r.schema[:0], p.schema...)
	r.schemaOK = true
	return nil
}

// NextResultSet advances from a CALL output row to the remaining rows of
// each exported cursor in declaration order. It is equivalent to FETCH ALL
// and leaves the portal open in its transaction. The current row, snapshots,
// and borrowed cells are invalidated. An empty set still returns true.
// A false result and nil error means no more sets are available.
func (c *Cursor) NextResultSet() (bool, error) {
	if c != nil && !c.closed && c.prepared != nil && c.prepared.backend != nil {
		return c.prepared.backend.nextResultSet()
	}
	if c == nil || c.closed || c.rows == nil || !c.rows.HasNextResultSet() {
		return false, nil
	}
	if err := c.rows.NextResultSet(); err != nil {
		return false, c.session.fail(err)
	}
	return true, nil
}
