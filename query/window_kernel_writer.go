package query

import (
	"math"

	"github.com/thesyncim/vibejson/x/byteview"
)

const windowPayloadReserveQuantum int64 = 64 << 10

type windowOutputWriter struct {
	dst             *relationSpool
	frame           *statementFrame
	cancel          *CancelFlag
	baseCharge      int64
	payload         int64
	reservedPayload int64
	initialCap      int
	// local, when non-nil, captures payload-bearing cells into a worker-owned
	// pointer-free (noscan) buffer so parallel partition workers never race on
	// dst slab allocation or frame budget counters.
	local *windowLocalBuf
}

func windowInitialDataHint(rows, functions int) int {
	if rows <= 0 || functions <= 0 {
		return 0
	}
	cells := saturatedProduct(int64(rows), int64(functions))
	est := saturatedProduct(cells, 4)
	if est > windowPayloadReserveQuantum {
		return int(windowPayloadReserveQuantum)
	}
	return int(est)
}

func (w *windowOutputWriter) reservePayload(additional int64) error {
	if additional < 0 {
		return errWindowSize
	}
	if additional == 0 {
		return nil
	}
	nextPayload := saturatedBytes(w.payload, additional)
	if nextPayload == math.MaxInt64 || nextPayload > int64(math.MaxInt) ||
		saturatedBytes(w.baseCharge, nextPayload) == math.MaxInt64 {
		return errWindowSize
	}
	if nextPayload <= w.reservedPayload {
		w.payload = nextPayload
		return nil
	}
	deficit := nextPayload - w.reservedPayload
	grant := deficit
	if grant < windowPayloadReserveQuantum {
		grant = windowPayloadReserveQuantum
	}
	if w.frame.intermediate.limit >= 0 {
		rem := w.frame.intermediate.remaining()
		if deficit > rem {
			grant = deficit
		} else if grant > rem {
			grant = rem
		}
	}
	if err := w.frame.intermediate.reserve("window result", grant); err != nil {
		return err
	}
	w.reservedPayload += grant
	w.payload = nextPayload
	return nil
}

func (w *windowOutputWriter) remainingBudget() int64 {
	if w.frame == nil || w.frame.intermediate.limit < 0 {
		return -1
	}
	slack := w.reservedPayload - w.payload
	rem := w.frame.intermediate.remaining()
	return saturatedBytes(slack, rem)
}

func (w *windowOutputWriter) allocSpan(need int) (slabID, off uint32, dst []byte) {
	return w.dst.allocGrowHintSpan(need, w.initialCap, w.remainingBudget())
}

func (w *windowOutputWriter) writePayloadCell(
	column, row int,
	kind scalarKind,
	flags uint8,
	ival int64,
	rawSrc, extSrc []byte,
	cancelCopy bool,
) error {
	s := w.dst
	if w.local != nil {
		b := w.local
		need := len(rawSrc) + len(extSrc)
		if uint64(len(b.payload))+uint64(need) > math.MaxUint32 {
			return errWindowSize
		}
		off := uint32(len(b.payload))
		b.payload = growByteSlice(b.payload, len(rawSrc))
		raw := b.payload[off : off+uint32(len(rawSrc))]
		if cancelCopy {
			if err := copyBytesCancelable(raw, rawSrc, w.cancel); err != nil {
				return err
			}
		} else {
			copy(raw, rawSrc)
		}
		patch := windowLocalPatch{
			row:    uint32(row),
			off:    off,
			length: uint32(len(raw)),
			ival:   ival,
			column: uint16(column),
			kind:   kind,
			flags:  flags,
		}
		if len(extSrc) != 0 {
			dOff := uint32(len(b.payload))
			b.payload = growByteSlice(b.payload, len(extSrc))
			decoded := b.payload[dOff : dOff+uint32(len(extSrc))]
			if err := copyBytesCancelable(decoded, extSrc, w.cancel); err != nil {
				return err
			}
			patch.flags |= windowLocalPatchHasExt
			b.ext = append(b.ext, windowLocalExtPatch{
				patchIdx: uint32(len(b.patches)),
				dOff:     dOff,
				dLen:     uint32(len(decoded)),
			})
		}
		b.patches = append(b.patches, patch)
		return nil
	}
	need := int64(len(rawSrc)) + int64(len(extSrc))
	if err := w.reservePayload(need); err != nil {
		return err
	}
	slabID, off, raw := w.allocSpan(len(rawSrc))
	if cancelCopy {
		if err := copyBytesCancelable(raw, rawSrc, w.cancel); err != nil {
			return err
		}
	} else {
		copy(raw, rawSrc)
	}
	sc := s.makeCell(kind, len(raw) != 0, slabID, off, uint32(len(raw)))
	sc.flags |= flags
	if len(extSrc) != 0 {
		dSlab, dOff, decoded := w.allocSpan(len(extSrc))
		if err := copyBytesCancelable(decoded, extSrc, w.cancel); err != nil {
			return err
		}
		sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
	} else {
		sc.ival = ival
	}
	s.columns[column].cells[row] = sc
	return nil
}

func (w *windowOutputWriter) writeEncodedString(column, row int, text string) error {
	encoded, escaped, err := relationEncodedStringBytesCancelable(text, w.cancel)
	if err != nil {
		return err
	}
	if encoded == math.MaxInt {
		return errWindowSize
	}
	var extSrc []byte
	if escaped && len(text) != 0 {
		if len(text) > math.MaxInt-encoded {
			return errWindowSize
		}
		extSrc = byteview.Bytes(text)
	}
	var flags uint8
	if !escaped && encoded >= 2 {
		flags |= spoolFlagSameSval
	}
	s := w.dst
	if w.local != nil {
		b := w.local
		if uint64(len(b.payload))+uint64(encoded)+uint64(len(extSrc)) > math.MaxUint32 {
			return errWindowSize
		}
		off := uint32(len(b.payload))
		b.payload = growByteSlice(b.payload, encoded)
		raw := b.payload[off : off+uint32(encoded)]
		if err := encodeJSONStringInto(raw, text, escaped, w.cancel); err != nil {
			return err
		}
		patch := windowLocalPatch{
			row:    uint32(row),
			off:    off,
			length: uint32(len(raw)),
			column: uint16(column),
			kind:   kindString,
			flags:  flags,
		}
		if len(extSrc) != 0 {
			dOff := uint32(len(b.payload))
			b.payload = growByteSlice(b.payload, len(extSrc))
			decoded := b.payload[dOff : dOff+uint32(len(extSrc))]
			if err := copyBytesCancelable(decoded, extSrc, w.cancel); err != nil {
				return err
			}
			patch.flags |= windowLocalPatchHasExt
			b.ext = append(b.ext, windowLocalExtPatch{
				patchIdx: uint32(len(b.patches)),
				dOff:     dOff,
				dLen:     uint32(len(decoded)),
			})
		}
		b.patches = append(b.patches, patch)
		return nil
	}
	if err := w.reservePayload(int64(encoded) + int64(len(extSrc))); err != nil {
		return err
	}
	slabID, off, raw := w.allocSpan(encoded)
	if err := encodeJSONStringInto(raw, text, escaped, w.cancel); err != nil {
		return err
	}
	sc := s.makeCell(kindString, len(raw) != 0, slabID, off, uint32(len(raw)))
	sc.flags |= flags
	if len(extSrc) != 0 {
		dSlab, dOff, decoded := w.allocSpan(len(extSrc))
		if err := copyBytesCancelable(decoded, extSrc, w.cancel); err != nil {
			return err
		}
		sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
	}
	s.columns[column].cells[row] = sc
	return nil
}

func (w *windowOutputWriter) put(column, row int, cell Cell) error {
	if w.local != nil && (column > math.MaxUint16 || uint64(row) > math.MaxUint32) {
		return errWindowSize
	}
	col := w.dst.columns[column].cells
	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		col[row] = spoolMissingCell()
		return nil
	}
	if len(cell.raw) == 0 {
		switch cell.kind {
		case TypeNull:
			col[row] = spoolMissingCell()
			return nil
		case TypeBool:
			sc := spoolCell{flags: uint8(kindBool), slabID: spoolSlabNone, ival: -1}
			if value, _ := cell.Bool(); value {
				sc.flags |= spoolFlagBoolTrue
			}
			col[row] = sc
			return nil
		case TypeNumber:
			need := encodedCellJSONBytes(cell)
			var written []byte
			if w.local != nil {
				b := w.local
				if uint64(len(b.payload))+uint64(need) > math.MaxUint32 {
					return errWindowSize
				}
				off := uint32(len(b.payload))
				b.payload = growByteSlice(b.payload, need)
				dst := b.payload[off : off+uint32(need)]
				written = cell.AppendJSON(dst[:0])
				if len(written) != need {
					return w.dst.sizingError(0)
				}
				var flags uint8
				var ival int64
				if integer, ok := cell.Int64(); ok {
					flags |= spoolFlagIsInt
					ival = integer
				} else if packed, ok := packCompactDecimal(written); ok {
					flags |= spoolFlagCompactDec
					ival = packed
				}
				b.patches = append(b.patches, windowLocalPatch{
					row: uint32(row), off: off, length: uint32(need),
					ival: ival, column: uint16(column), kind: kindNumber, flags: flags,
				})
				return nil
			}
			if err := w.reservePayload(int64(need)); err != nil {
				return err
			}
			slabID, off, dst := w.allocSpan(need)
			written = cell.AppendJSON(dst[:0])
			if len(written) != need {
				return w.dst.sizingError(0)
			}
			sc := w.dst.makeCell(kindNumber, need != 0, slabID, off, uint32(need))
			if integer, ok := cell.Int64(); ok {
				sc.flags |= spoolFlagIsInt
				sc.ival = integer
			} else if packed, ok := packCompactDecimal(written); ok {
				sc.flags |= spoolFlagCompactDec
				sc.ival = packed
			}
			col[row] = sc
			return nil
		case TypeString:
			text, _ := cell.Text()
			return w.writeEncodedString(column, row, text)
		default:
			col[row] = spoolCell{flags: uint8(kindContainer), slabID: spoolSlabNone, ival: -1}
			return nil
		}
	}

	if cell.kind == TypeString {
		escaped, err := relationJSONStringEscapedCancelable(cell.raw, w.cancel)
		if err != nil {
			return err
		}
		needsDecoded := escaped || len(cell.raw) < 2
		var flags uint8
		var extSrc []byte
		if !needsDecoded {
			flags |= spoolFlagSameSval
		} else {
			text, _ := cell.Text()
			if len(text) > math.MaxInt-len(cell.raw) {
				return errWindowSize
			}
			if len(text) != 0 {
				extSrc = byteview.Bytes(text)
			}
		}
		return w.writePayloadCell(column, row, kindString, flags, 0, cell.raw, extSrc, true)
	}

	var kind scalarKind
	var flags uint8
	var ival int64
	switch cell.kind {
	case TypeNull:
		kind = kindNull
	case TypeBool:
		kind = kindBool
		if value, _ := cell.Bool(); value {
			flags |= spoolFlagBoolTrue
		}
	case TypeNumber:
		kind = kindNumber
		if integer, ok := cell.Int64(); ok {
			flags |= spoolFlagIsInt
			ival = integer
		} else if packed, ok := packCompactDecimal(cell.raw); ok {
			flags |= spoolFlagCompactDec
			ival = packed
		}
	default:
		kind = kindContainer
	}
	return w.writePayloadCell(column, row, kind, flags, ival, cell.raw, nil, true)
}
