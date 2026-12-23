package pgwire

import (
	"encoding/binary"
	"math"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/query"
)

const (
	// copyExportFrameBytes coalesces many rows into large PostgreSQL CopyData
	// ('d') wire frames, slashing write(2) syscalls and triggering bufio.Writer's
	// zero-copy direct-write bypass without ever touching s.w.buf's retained cap.
	copyExportFrameBytes = 60 << 10
	copyExportBufCap     = copyExportFrameBytes + (16 << 10)
	copyExportMaxPoolCap = 1 << 20
)

type copyExportBuffer struct {
	frame []byte
	cell  []byte
}

var copyExportBufPool = sync.Pool{
	New: func() any {
		return &copyExportBuffer{
			frame: make([]byte, 0, copyExportBufCap),
			cell:  make([]byte, 0, 128),
		}
	},
}

func acquireCopyExportBuffer() *copyExportBuffer {
	b := copyExportBufPool.Get().(*copyExportBuffer)
	b.frame = b.frame[:0]
	b.cell = b.cell[:0]
	return b
}

func releaseCopyExportBuffer(b *copyExportBuffer) {
	if cap(b.frame) > copyExportMaxPoolCap {
		b.frame = make([]byte, 0, copyExportBufCap)
	} else {
		b.frame = b.frame[:0]
	}
	if cap(b.cell) > 16<<10 {
		b.cell = make([]byte, 0, 128)
	} else {
		b.cell = b.cell[:0]
	}
	copyExportBufPool.Put(b)
}

func beginCopyDataFrame(buf []byte) []byte {
	return append(buf[:0], msgCopyData, 0, 0, 0, 0)
}

func flushCopyDataFrame(w *writer, buf []byte) ([]byte, error) {
	if len(buf) <= 5 {
		return buf[:0], w.err
	}
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	w.write(buf)
	if cap(buf) > copyExportMaxPoolCap {
		buf = make([]byte, 0, copyExportBufCap)
	} else {
		buf = buf[:0]
	}
	return buf, w.err
}

// copyExportSafeOptions precomputes whether known-safe numeric/bool/timestamp
// tokens can bypass cellScratch and SWAR escaping scans for the active COPY
// formatting options.
type copyExportSafeOptions struct {
	intSafe  bool
	boolSafe bool
	tsSafe   bool
}

func computeCopyExportSafeOptions(cmd *copyCommand) copyExportSafeOptions {
	d, q, e := cmd.delimiter, cmd.quote, cmd.escape
	isDigitOrSign := func(b byte) bool {
		return b == '-' || (b >= '0' && b <= '9')
	}
	intSafe := !isDigitOrSign(d) && !isDigitOrSign(q) && !isDigitOrSign(e)
	if intSafe && len(cmd.nullStr) > 0 && isDigitOrSign(cmd.nullStr[0]) {
		intSafe = false
	}
	boolSafe := d != 't' && d != 'f' && q != 't' && q != 'f' && e != 't' && e != 'f' &&
		cmd.nullStr != "t" && cmd.nullStr != "f"
	tsSafe := !isDigitOrSign(d) && d != ':' && d != ' ' && d != '+' &&
		!isDigitOrSign(q) && q != ':' && q != ' ' && q != '+' &&
		!isDigitOrSign(e) && e != ':' && e != ' ' && e != '+'
	if tsSafe && len(cmd.nullStr) > 0 && isDigitOrSign(cmd.nullStr[0]) {
		tsSafe = false
	}
	return copyExportSafeOptions{
		intSafe:  intSafe,
		boolSafe: boolSafe,
		tsSafe:   tsSafe,
	}
}

// appendCopyCellExportFast formats one TEXT or CSV cell directly into dst,
// bypassing cellScratch and SWAR special-character scans whenever the token
// type and COPY options guarantee escaping and NULL matching are unnecessary.
func appendCopyCellExportFast(
	dst, cellScratch []byte,
	cell query.Cell,
	kind copyBinaryKind,
	cmd *copyCommand,
	safe copyExportSafeOptions,
) ([]byte, []byte) {
	if cell.IsNull() {
		return append(dst, cmd.nullStr...), cellScratch
	}
	switch cell.Type() {
	case query.TypeNumber:
		if safe.intSafe {
			if iv, ok := cell.Int64(); ok {
				return strconv.AppendInt(dst, iv, 10), cellScratch
			}
		}
	case query.TypeBool:
		if safe.boolSafe {
			if b, _ := cell.Bool(); b {
				return append(dst, 't'), cellScratch
			}
			return append(dst, 'f'), cellScratch
		}
	case query.TypeString:
		if safe.tsSafe && (kind == copyBinTimestamp || kind == copyBinTimestamptz) {
			val, _ := cell.TextBytes()
			if formatted, ok := appendTimestampText(dst, val, kind == copyBinTimestamptz); ok {
				return formatted, cellScratch
			}
		}
	}
	return appendCopyCellTyped(dst, cellScratch, cell, kind, cmd)
}

// appendCopyBinaryCellFast writes common fixed-width PG COPY BINARY cells
// directly into dst without stack array copies. Falls back to
// appendCopyBinaryCell for variable-length or uncommon types.
func appendCopyBinaryCellFast(dst, scratch []byte, cell query.Cell, kind copyBinaryKind) ([]byte, []byte, error) {
	if cell.IsNull() {
		return append(dst, 0xff, 0xff, 0xff, 0xff), scratch, nil
	}
	switch kind {
	case copyBinInt8:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary bigint")
		}
		dst = binary.BigEndian.AppendUint32(dst, 8)
		dst = binary.BigEndian.AppendUint64(dst, uint64(v))
		return dst, scratch, nil
	case copyBinInt4:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary integer")
		}
		dst = binary.BigEndian.AppendUint32(dst, 4)
		dst = binary.BigEndian.AppendUint32(dst, uint32(int32(v)))
		return dst, scratch, nil
	case copyBinInt2:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary smallint")
		}
		dst = binary.BigEndian.AppendUint32(dst, 2)
		dst = binary.BigEndian.AppendUint16(dst, uint16(int16(v)))
		return dst, scratch, nil
	case copyBinFloat8, copyBinFloatAny:
		v, ok := copyCellFloat64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-numeric cell as binary double precision")
		}
		dst = binary.BigEndian.AppendUint32(dst, 8)
		dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(v))
		return dst, scratch, nil
	case copyBinFloat4:
		v, ok := copyCellFloat64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-numeric cell as binary real")
		}
		dst = binary.BigEndian.AppendUint32(dst, 4)
		dst = binary.BigEndian.AppendUint32(dst, math.Float32bits(float32(v)))
		return dst, scratch, nil
	case copyBinBool:
		b, ok := cell.Bool()
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-boolean cell as binary bool")
		}
		if b {
			return append(dst, 0, 0, 0, 1, 1), scratch, nil
		}
		return append(dst, 0, 0, 0, 1, 0), scratch, nil
	case copyBinTimestamptz, copyBinTimestamp:
		raw, ok := cell.TextBytes()
		if !ok {
			raw = cell.Payload()
		}
		var us int64
		if at, frac, okISO := isoTimestamp(raw); okISO {
			us = at.micros(frac)
		} else {
			y, m, d, h, mi, se, micros, offset, okPG := parsePGTimestampText(trimASCIIBytes(raw))
			if !okPG {
				return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for COPY binary output")
			}
			sec := daysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offset)
			us = (sec-pgEpochDays*86400)*1_000_000 + int64(micros)
		}
		dst = binary.BigEndian.AppendUint32(dst, 8)
		dst = binary.BigEndian.AppendUint64(dst, uint64(us))
		return dst, scratch, nil
	default:
		return appendCopyBinaryCell(dst, scratch, cell, kind)
	}
}
