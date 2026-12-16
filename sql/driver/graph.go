package driver

import (
	"database/sql"
	"errors"

	"github.com/thesyncim/vibedb/query"
)

// BindGraph makes a pinned graph available to SQL reads until replaced or
// detached with nil. Close the reader only after all users have detached.
func (s *Session) BindGraph(reader query.GraphReader) error {
	if err := s.live(); err != nil {
		return err
	}
	if s.current != nil {
		return ErrCursorOpen
	}
	return s.conn.bindGraph(reader)
}

func (c *conn) bindGraph(reader query.GraphReader) error {
	if c.open {
		return ErrCursorOpen
	}
	if g := c.exec.Options.Graph; g != nil && g.Catalog != nil {
		g.Reader = reader
	} else if reader != nil {
		c.exec.Options.Graph = &query.GraphBinding{Reader: reader}
	} else {
		c.exec.Options.Graph = nil
	}
	return nil
}

// BindGraph binds a reader to one checked-out database/sql connection.
// Returning the connection to the pool clears the binding on reuse.
func BindGraph(db *sql.Conn, reader query.GraphReader) error {
	return db.Raw(func(raw any) error {
		c, ok := raw.(*conn)
		if !ok {
			return errors.New("vibedb: expected a VibeDB connection")
		}
		return c.bindGraph(reader)
	})
}
