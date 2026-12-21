package colwire

import (
	"encoding/binary"

	"github.com/thesyncim/vibejson/x/byteview"
)

const schemaVersion = 1

// Schema describes a stream's columns. It is sent once per stream, ahead of
// its batches, which reference columns only by ordinal.
type Schema struct {
	Names []string
	Hints []Hint // same length as Names; HintNone when unknown
}

// AppendSchema appends the schema encoding of names (and optional hints,
// which must be nil or len(names) long) to dst.
func AppendSchema(dst []byte, names []string, hints []Hint) ([]byte, error) {
	if len(names) > maxColsFormat || (hints != nil && len(hints) != len(names)) {
		return dst, ErrShape
	}
	dst = append(dst, schemaVersion)
	dst = binary.AppendUvarint(dst, uint64(len(names)))
	for i, name := range names {
		dst = binary.AppendUvarint(dst, uint64(len(name)))
		dst = append(dst, name...)
		h := HintNone
		if hints != nil {
			h = hints[i]
		}
		dst = append(dst, byte(h))
	}
	return dst, nil
}

// ParseSchema parses a schema into dst, reusing its slices. Names BORROW buf:
// copy them if buf will be reused.
func ParseSchema(buf []byte, dst *Schema) error {
	r := reader{b: buf}
	v, err := r.u8()
	if err != nil {
		return err
	}
	if v != schemaVersion {
		return ErrVersion
	}
	// Each column needs at least two bytes, which bounds the allocation.
	n, err := r.count(0, min(maxColsFormat, (len(buf)-r.p)/2))
	if err != nil {
		return err
	}
	names, hints := dst.Names[:0], dst.Hints[:0]
	for i := 0; i < n; i++ {
		l, err := r.count(0, len(buf)-r.p)
		if err != nil {
			return err
		}
		b, err := r.take(l)
		if err != nil {
			return err
		}
		h, err := r.u8()
		if err != nil {
			return err
		}
		names = append(names, byteview.String(b))
		hints = append(hints, Hint(h))
	}
	if r.p != len(buf) {
		return ErrMalformed
	}
	dst.Names, dst.Hints = names, hints
	return nil
}
