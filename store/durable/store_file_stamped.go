package durable

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// GetStamped is AppendRaw that also returns the row's stamp: the
// version WriteBatch.PutStamped wrote. An unversioned row, or a missing one,
// returns the zero stamp. The stamp is read from the same leaf, in the same
// pinned cut, as the value.
func (c *Table) GetStamped(
	dst []byte, key []byte,
) ([]byte, storeio.RowStamp, bool, error) {
	var stamp storeio.RowStamp
	out, found, err := c.appendRaw(dst, key, nil, &stamp)
	if !found || err != nil {
		stamp = storeio.RowStamp{}
	}
	return out, stamp, found, err
}

// RangeRawStamped is RangeFromRawCurrentBuffer that also passes each
// row's stamp to fn (zero for unversioned rows). The stamp is decoded from
// the leaf that delivered the row, two fixed-width reads a row; an unstamped
// scan pays a nil check a row.
func (c *Table) RangeRawStamped(
	lower, scratch []byte,
	fn func(key, value []byte, stamp storeio.RowStamp) error,
) ([]byte, error) {
	if fn == nil {
		return scratch, nil
	}
	var stamp storeio.RowStamp
	return c.rangeRawCurrentFrom(lower, scratch, func(key, value []byte) error {
		if len(lower) != 0 && bytes.Compare(key, lower) < 0 {
			return nil
		}
		return fn(key, value, stamp)
	}, &stamp)
}

// PutStamped is Put for a versioned row: a one-entry WriteBatch.PutStamped.
// It reports whether the key was absent before the write.
func (c *Table) PutStamped(
	key []byte, src []byte, stamp storeio.RowStamp,
) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	existed, err := c.ContainsKey(key)
	if err != nil {
		return false, err
	}
	if err := c.Update(func(batch *WriteBatch) error {
		return batch.PutStamped(key, src, stamp)
	}); err != nil {
		return false, err
	}
	return !existed, nil
}
