package pgwire

import (
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
)

// CWPTDataRowWriter streams validated CWPT passthrough wire frames (single-shape,
// masked union, and multi-shape) directly into PostgreSQL v3 DataRow frames in
// text, binary, or mixed per-column formats with zero intermediate JSON/cell
// materialization and zero heap allocations warm.
type CWPTDataRowWriter struct {
	// MaxRows and MaxBytes bound decoded CWPT frames when positive.
	MaxRows  int
	MaxBytes int

	dec             colwire.PassthroughDecoder
	plans           []cwptColPlan
	multi           [][]cwptColPlan
	multiNext       []int
	oids            []int32
	isMulti         bool
	multiDec        *colwire.PassthroughDecoder
	skipBase        int
	keepMask        []byte
	keepMaskWord    int
	keepMaskCur     uint64
	keepMaskLeafRow int
	csbaActive      bool
	csba            csbaStreamState
}

func (w *CWPTDataRowWriter) resetKeepMask(mask []byte) {
	w.keepMask = mask
	w.keepMaskWord = 0
	w.keepMaskCur = 0
	w.keepMaskLeafRow = 0
}

func (w *CWPTDataRowWriter) nextKeepMaskRow() int {
	for w.keepMaskCur == 0 {
		off := w.keepMaskWord * 8
		if off >= len(w.keepMask) {
			return -1
		}
		var word uint64
		if off+8 <= len(w.keepMask) {
			word = binary.LittleEndian.Uint64(w.keepMask[off:])
		} else {
			for i := off; i < len(w.keepMask); i++ {
				word |= uint64(w.keepMask[i]) << uint((i-off)*8)
			}
		}
		w.keepMaskCur = word
		w.keepMaskWord++
	}
	tz := bits.TrailingZeros64(w.keepMaskCur)
	w.keepMaskCur &= w.keepMaskCur - 1
	return (w.keepMaskWord-1)*64 + tz
}

func (w *CWPTDataRowWriter) beginCWPT(dec *colwire.PassthroughDecoder, cols []column, formats []int16) error {
	ncols := len(cols)
	if dec.Columns() != ncols || ncols > maxResultColumns {
		return rowWidthMismatch()
	}
	w.oids = slices.Grow(w.oids[:0], ncols)[:ncols]
	for i := range ncols {
		w.oids[i] = cols[i].typ.oid
	}
	w.isMulti = dec.IsMultiShape()
	w.multiDec = dec
	w.skipBase = dec.SkipRows()
	w.csbaActive = false
	w.resetKeepMask(dec.KeepMask())
	if dec.Rows() == 0 {
		return nil
	}
	if w.isMulti {
		sc := dec.ShapeCount()
		if cap(w.multi) < sc {
			w.multi = make([][]cwptColPlan, sc)
		} else {
			w.multi = w.multi[:sc]
		}
		w.multiNext = slices.Grow(w.multiNext[:0], sc)[:sc]
		clear(w.multiNext)
		for r := range w.skipBase {
			w.multiNext[dec.RowShape(r)]++
		}
		for s := range sc {
			if err := w.preparePlans(&w.multi[s], s, dec, w.oids, formats); err != nil {
				return err
			}
		}
		return nil
	}
	return w.preparePlans(&w.plans, -1, dec, w.oids, formats)
}

func (w *CWPTDataRowWriter) beginCSBA(src []byte, cols []column, formats []int16) (rest []byte, rows int, err error) {
	w.csbaActive = true
	return w.csba.begin(src, cols, formats)
}

func (w *CWPTDataRowWriter) appendPlannedRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if w.csbaActive {
		return w.csba.appendRange(dst, from, to, limit, largest)
	}
	width := len(w.oids)
	for row := from; row < to; row++ {
		start := len(dst)
		next := start + *largest + encodeSlack
		if next > limit && start != 0 {
			return dst, row, nil
		}
		if next > cap(dst) && cap(dst) < limit {
			grown := make([]byte, start, min(limit, max(1024, 4*cap(dst), next)))
			copy(grown, dst)
			dst = grown
		}
		if cap(dst)-len(dst) < 7+width*24 {
			dst = slices.Grow(dst, max(7+width*24, (to-row)*(7+width*16)))
		}
		var err error
		if w.keepMask != nil {
			leafRow := w.nextKeepMaskRow()
			if leafRow < 0 {
				return dst, to, nil
			}
			if w.isMulti {
				for r := w.keepMaskLeafRow; r < leafRow; r++ {
					w.multiNext[w.multiDec.RowShape(r)]++
				}
				w.keepMaskLeafRow = leafRow + 1
				s := w.multiDec.RowShape(leafRow)
				sr := w.multiNext[s]
				w.multiNext[s] = sr + 1
				dst, err = w.emitRow(dst, w.multi[s], sr, true)
			} else {
				dst, err = w.emitRow(dst, w.plans, leafRow, true)
			}
		} else {
			leafRow := w.skipBase + row
			if w.isMulti {
				s := w.multiDec.RowShape(leafRow)
				sr := w.multiNext[s]
				w.multiNext[s] = sr + 1
				dst, err = w.emitRow(dst, w.multi[s], sr, false)
			} else {
				dst, err = w.emitRow(dst, w.plans, leafRow, false)
			}
		}
		if err != nil {
			return dst[:start], row, err
		}
		*largest = max(*largest, len(dst)-start)
	}
	return dst, to, nil
}

// Release drops borrowed references into the last CWPT buffer while preserving
// slice capacities for reuse.
func (w *CWPTDataRowWriter) Release() {
	for i := range w.plans {
		w.plans[i].reset()
		clear(w.plans[i].entries[:cap(w.plans[i].entries)])
		w.plans[i].entries = w.plans[i].entries[:0]
		clear(w.plans[i].dictText[:cap(w.plans[i].dictText)])
		w.plans[i].dictText = w.plans[i].dictText[:0]
	}
	for s := range w.multi {
		for i := range w.multi[s] {
			w.multi[s][i].reset()
			clear(w.multi[s][i].entries[:cap(w.multi[s][i].entries)])
			w.multi[s][i].entries = w.multi[s][i].entries[:0]
			clear(w.multi[s][i].dictText[:cap(w.multi[s][i].dictText)])
			w.multi[s][i].dictText = w.multi[s][i].dictText[:0]
		}
	}
	w.isMulti = false
	w.multiDec = nil
	w.skipBase = 0
	w.csbaActive = false
	w.csba.release()
	w.resetKeepMask(nil)
	w.dec.Release()
}

// AppendCWPT decodes every consecutive CWPT frame in cwptBytes (failing closed
// on truncation or corrupt CRC32C) and appends PostgreSQL v3 DataRow messages
// directly to dst. oids holds one PostgreSQL type OID per column; formats holds
// PostgreSQL per-column format codes (empty for all-text, len 1 for uniform, or
// len(oids) for per-column).
func (w *CWPTDataRowWriter) AppendCWPT(dst, cwptBytes []byte, oids []int32, formats []int16) ([]byte, error) {
	w.dec.MaxRows = w.MaxRows
	w.dec.MaxBytes = w.MaxBytes
	rem := cwptBytes
	for len(rem) > 0 {
		var err error
		rem, err = w.dec.Decode(rem)
		if err != nil {
			w.Release()
			return dst, err
		}
		dst, err = w.AppendFrame(dst, &w.dec, oids, formats, nil)
		if err != nil {
			w.Release()
			return dst, err
		}
	}
	w.Release()
	return dst, nil
}

// AppendCWPTFrame decodes a single CWPT frame at the front of cwptBytes and
// appends matching rows (or all rows if keep is nil) as PostgreSQL v3 DataRow
// messages to dst, returning the remaining bytes after the frame.
func (w *CWPTDataRowWriter) AppendCWPTFrame(dst, cwptBytes []byte, oids []int32, formats []int16, keep []uint32) ([]byte, []byte, error) {
	w.dec.MaxRows = w.MaxRows
	w.dec.MaxBytes = w.MaxBytes
	rem, err := w.dec.Decode(cwptBytes)
	if err != nil {
		w.Release()
		return dst, nil, err
	}
	dst, err = w.AppendFrame(dst, &w.dec, oids, formats, keep)
	if err != nil {
		w.Release()
		return dst, nil, err
	}
	return dst, rem, nil
}

// AppendFrame writes PostgreSQL v3 DataRow messages for dec directly into dst.
// When keep is non-nil, only the ascending leaf row indices in keep are emitted
// (skipping non-matching rows before any DataRow bytes are written).
func (w *CWPTDataRowWriter) AppendFrame(
	dst []byte,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
	keep []uint32,
) ([]byte, error) {
	ncols := dec.Columns()
	if len(oids) != ncols || ncols > maxResultColumns {
		return dst, rowWidthMismatch()
	}
	rows := dec.Rows()
	if rows == 0 {
		return dst, nil
	}
	if dec.IsMultiShape() {
		return w.appendMultiShape(dst, dec, oids, formats, keep)
	}
	if err := w.preparePlans(&w.plans, -1, dec, oids, formats); err != nil {
		return dst, err
	}
	// Pre-grow once per batch to avoid per-cell growth checks on warm buffers.
	dst = slices.Grow(dst, rows*(7+ncols*16))
	skip := dec.SkipRows()
	if keep != nil {
		for _, r := range keep {
			row := int(r)
			if row < 0 || row >= rows {
				return dst, newError(sqlstateInternalError, "cwpt row index out of range")
			}
			var err error
			if dst, err = w.emitRow(dst, w.plans, skip+row, true); err != nil {
				return dst, err
			}
		}
		return dst, nil
	}
	if keep == nil {
		if km := dec.KeepMask(); km != nil {
			w.resetKeepMask(km)
			for range rows {
				leafRow := w.nextKeepMaskRow()
				if leafRow < 0 {
					break
				}
				var err error
				if dst, err = w.emitRow(dst, w.plans, leafRow, true); err != nil {
					return dst, err
				}
			}
			w.resetKeepMask(nil)
			return dst, nil
		}
	}
	for row := range rows {
		var err error
		if dst, err = w.emitRow(dst, w.plans, skip+row, false); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (w *CWPTDataRowWriter) appendMultiShape(
	dst []byte,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
	keep []uint32,
) ([]byte, error) {
	sc := dec.ShapeCount()
	if cap(w.multi) < sc {
		w.multi = make([][]cwptColPlan, sc)
	} else {
		w.multi = w.multi[:sc]
	}
	for s := range sc {
		if err := w.preparePlans(&w.multi[s], s, dec, oids, formats); err != nil {
			return dst, err
		}
	}
	var shapeNextBuf [64]int
	var shapeNext []int
	if sc <= len(shapeNextBuf) {
		shapeNext = shapeNextBuf[:sc]
	} else {
		shapeNext = make([]int, sc)
	}
	rows := dec.Rows()
	skip := dec.SkipRows()
	for r := range skip {
		shapeNext[dec.RowShape(r)]++
	}
	dst = slices.Grow(dst, rows*(7+len(oids)*16))
	if keep != nil {
		pos := 0
		for row := range rows {
			s := dec.RowShape(skip + row)
			sr := shapeNext[s]
			shapeNext[s] = sr + 1
			if pos >= len(keep) {
				break
			}
			if int(keep[pos]) != row {
				continue
			}
			pos++
			var err error
			if dst, err = w.emitRow(dst, w.multi[s], sr, true); err != nil {
				return dst, err
			}
		}
		if pos != len(keep) {
			return dst, newError(sqlstateInternalError, "cwpt row index out of range")
		}
		return dst, nil
	}
	if keep == nil {
		if km := dec.KeepMask(); km != nil {
			w.resetKeepMask(km)
			prev := 0
			for range rows {
				leafRow := w.nextKeepMaskRow()
				if leafRow < 0 {
					break
				}
				for r := prev; r < leafRow; r++ {
					shapeNext[dec.RowShape(r)]++
				}
				prev = leafRow + 1
				s := dec.RowShape(leafRow)
				sr := shapeNext[s]
				shapeNext[s] = sr + 1
				var err error
				if dst, err = w.emitRow(dst, w.multi[s], sr, true); err != nil {
					return dst, err
				}
			}
			w.resetKeepMask(nil)
			return dst, nil
		}
	}
	for row := range rows {
		s := dec.RowShape(skip + row)
		sr := shapeNext[s]
		shapeNext[s] = sr + 1
		var err error
		if dst, err = w.emitRow(dst, w.multi[s], sr, false); err != nil {
			return dst, err
		}
	}
	return dst, nil
}
