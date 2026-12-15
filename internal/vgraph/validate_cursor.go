package vgraph

import (
	"errors"
	"fmt"
	"slices"
)

// Keep small opens free of temporary files. Larger file-backed graphs
// otherwise need another 8 bytes of resident heap per node just to open.
const maxHeapCursorNodes = (8 << 20) / 8

func (r *Reader) checkMirrors(offsets []uint64) error {
	if r.mapped && len(offsets) > maxHeapCursorNodes {
		err := r.checkMappedMirrors(offsets)
		if err != errors.ErrUnsupported {
			return err
		}
	}
	return r.validateMirrors(slices.Clone(offsets))
}

func (r *Reader) checkMappedMirrors(offsets []uint64) (err error) {
	// The full array, including its endpoint, already fits in the mapped
	// image. The scratch mapping is private to this validation call.
	work, unmap, err := MapGraphWork("", 8*len(offsets))
	if err == errors.ErrUnsupported {
		return err // Only the platform stub may fall back to heap storage.
	}
	if err != nil {
		return fmt.Errorf("vgraph: map incoming cursor: %w", err)
	}
	defer func() { err = errors.Join(err, unmap()) }()
	start, end := sliceAddrRange(work)
	return withFaultGuard(start, end, func() error {
		cursor, err := unsafeSlice3[uint64](work, len(offsets))
		if err != nil {
			return err
		}
		copy(cursor, offsets)
		return r.validateMirrors(cursor)
	})
}
