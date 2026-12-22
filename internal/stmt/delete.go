package stmt

import (
	"context"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// Delete is DELETE as a Source.
type Delete struct {
	Rows
	// KeysOnly removes the rows without reading them, when nothing after the
	// statement asks what they held.
	KeysOnly bool
}

// Each implements Source.
func (d *Delete) Each(ctx context.Context, c *tableaccess.Changes, emit func() error) error {
	if d.KeysOnly {
		d.size = maxTargetRows
		if d.Whole {
			d.size = len(d.Keys)
		}
		for {
			d.fill()
			if len(d.keys) == 0 {
				return nil
			}
			for _, key := range d.keys {
				c.Delete(key, nil)
			}
			if err := emit(); err != nil {
				return err
			}
		}
	}
	for {
		more, err := d.next(ctx)
		if err != nil || !more {
			return err
		}
		for i := range d.old.Len() {
			c.Delete(d.old.Key(i), d.old.Doc(i))
		}
		if err := emit(); err != nil {
			return err
		}
	}
}

// End drops what the statement lent and keeps the buffers.
func (d *Delete) End() {
	d.Rows.end()
	d.KeysOnly = false
}
