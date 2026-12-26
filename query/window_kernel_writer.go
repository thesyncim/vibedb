package query

import "math"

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

func (w *windowOutputWriter) alloc(need int) []byte {
	return w.dst.allocGrowHint(need, w.initialCap, w.remainingBudget())
}

func (w *windowOutputWriter) allocSpan(need int) (slabID, off uint32, dst []byte) {
	return w.dst.allocGrowHintSpan(need, w.initialCap, w.remainingBudget())
}

func (w *windowOutputWriter) put(column, row int, cell Cell) error {
	if w.local != nil {
		return w.local.put(w.dst, column, row, cell, w.cancel)
	}
	s := w.dst
	col := s.columns[column].cells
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
			if err := w.reservePayload(int64(need)); err != nil {
				return err
			}
			slabID, off, dst := w.allocSpan(need)
			written := cell.AppendJSON(dst[:0])
			if len(written) != need {
				return s.sizingError(0)
			}
			sc := s.makeCell(kindNumber, need != 0, slabID, off, uint32(need))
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
			encoded, escaped, err := relationEncodedStringBytesCancelable(text, w.cancel)
			if err != nil {
				return err
			}
			if encoded == math.MaxInt {
				return errWindowSize
			}
			totalNeed := encoded
			if escaped {
				if len(text) > math.MaxInt-encoded {
					return errWindowSize
				}
				totalNeed = encoded + len(text)
			}
			if err := w.reservePayload(int64(totalNeed)); err != nil {
				return err
			}
			slabID, off, raw := w.allocSpan(encoded)
			if err := encodeJSONStringInto(raw, text, escaped, w.cancel); err != nil {
				return err
			}
			sc := s.makeCell(kindString, len(raw) != 0, slabID, off, uint32(len(raw)))
			if !escaped && len(raw) >= 2 {
				sc.flags |= spoolFlagSameSval
				col[row] = sc
				return nil
			}
			if len(text) != 0 {
				dSlab, dOff, decoded := w.allocSpan(len(text))
				if err := copyStringCancelable(decoded, text, w.cancel); err != nil {
					return err
				}
				sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
			}
			col[row] = sc
			return nil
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
		totalNeed := len(cell.raw)
		var text string
		if needsDecoded {
			text, _ = cell.Text()
			if len(text) > math.MaxInt-totalNeed {
				return errWindowSize
			}
			totalNeed += len(text)
		}
		if err := w.reservePayload(int64(totalNeed)); err != nil {
			return err
		}
		slabID, off, raw := w.allocSpan(len(cell.raw))
		if err := copyBytesCancelable(raw, cell.raw, w.cancel); err != nil {
			return err
		}
		sc := s.makeCell(kindString, len(raw) != 0, slabID, off, uint32(len(raw)))
		if !needsDecoded {
			sc.flags |= spoolFlagSameSval
			col[row] = sc
			return nil
		}
		if len(text) != 0 {
			dSlab, dOff, decoded := w.allocSpan(len(text))
			if err := copyStringCancelable(decoded, text, w.cancel); err != nil {
				return err
			}
			sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
		}
		col[row] = sc
		return nil
	}

	need := len(cell.raw)
	if err := w.reservePayload(int64(need)); err != nil {
		return err
	}
	slabID, off, raw := w.allocSpan(need)
	if err := copyBytesCancelable(raw, cell.raw, w.cancel); err != nil {
		return err
	}
	switch cell.kind {
	case TypeNull:
		col[row] = s.makeCell(kindNull, need != 0, slabID, off, uint32(need))
	case TypeBool:
		sc := s.makeCell(kindBool, need != 0, slabID, off, uint32(need))
		if value, _ := cell.Bool(); value {
			sc.flags |= spoolFlagBoolTrue
		}
		col[row] = sc
	case TypeNumber:
		sc := s.makeCell(kindNumber, need != 0, slabID, off, uint32(need))
		if integer, ok := cell.Int64(); ok {
			sc.flags |= spoolFlagIsInt
			sc.ival = integer
		} else if packed, ok := packCompactDecimal(raw); ok {
			sc.flags |= spoolFlagCompactDec
			sc.ival = packed
		}
		col[row] = sc
	default:
		col[row] = s.makeCell(kindContainer, need != 0, slabID, off, uint32(need))
	}
	return nil
}
