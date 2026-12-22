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
		keys, err := d.next(ctx)
		if err != nil || len(keys) == 0 {
			return err
		}
		for i := range keys {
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
