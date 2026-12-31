package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb-ext/txspill"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

func normalizeFloat4Value(v float64, typed *typedColumn) (float32, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("non-finite float value is not supported")
	}
	f32 := float32(v)
	if math.IsInf(float64(f32), 0) || (f32 == 0 && v != 0) {
		return 0, typed.floatRangeError()
	}
	if f32 == 0 {
		f32 = 0 // not -0
	}
	return f32, nil
}

func appendStoredFloat4(dst []byte, v float64, typed *typedColumn) ([]byte, error) {
	f32, err := normalizeFloat4Value(v, typed)
	if err != nil {
		return dst, err
	}
	return pginput.AppendFloat4(dst, f32), nil
}

func appendCopyBytesJSON(dst, valBuf, raw []byte, typed *typedColumn, now time.Time) (outDst, outValBuf, pkVal []byte, err error) {
	if !utf8.Valid(raw) {
		return dst, valBuf, nil, fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
	}
	if typed.kind == typedVarchar || typed.kind == typedBPChar {
		if raw, err = typed.cutText(raw); err != nil {
			return dst, valBuf, nil, err
		}
	}
	if typed.kind == typedNone || typed.kind == typedVarchar || typed.kind == typedBPChar {
		return appendJSONStringBytes(dst, raw), valBuf, raw, nil
	}
	if typed.kind == typedTimestamp || typed.kind == typedTimestampTZ {
		needUTC := typed.kind == typedTimestampTZ
		if len(raw) >= 19 && (!needUTC || (len(raw) > 19 && (raw[len(raw)-1] == 'Z' || bytes.IndexAny(raw[19:], "+-") >= 0))) {
			if out, ok := parseFastCanonicalTimestamp(valBuf[:0], raw, needUTC); ok {
				dst = append(dst, '"')
				dst = append(dst, out...)
				dst = append(dst, '"')
				return dst, out, out, nil
			}
		}
	}
	if typed.kind == typedDate || typed.kind == typedTime || typed.kind == typedTimeTZ {
		valBuf, err = appendCanonicalDateTime(valBuf[:0], typed, string(raw), now)
	} else {
		valBuf, err = appendCanonicalTypedText(valBuf[:0], typed, byteview.String(raw), now)
	}
	if err != nil {
		return dst, valBuf, nil, err
	}
	return appendJSONStringBytes(dst, valBuf), valBuf, valBuf, nil
}

func validateCopyColumnKind(name string, schemaTyp store.SchemaType, got CopyColumnKind) error {
	switch schemaTyp {
	case store.SchemaInteger:
		if got == CopyColumnInt64 {
			return nil
		}
	case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
		if got == CopyColumnFloat64 || got == CopyColumnInt64 {
			return nil
		}
	case store.SchemaBool:
		if got == CopyColumnBool {
			return nil
		}
	case store.SchemaString:
		if got == CopyColumnBytes {
			return nil
		}
	default:
		return nil
	}
	return fmt.Errorf("vibedb: COPY column %q kind mismatch", name)
}

func (w *CopyBulkWriter) validateBatch(cols []CopyColumnBatch) error {
	for i := range w.cols {
		cm := &w.cols[i]
		if cm.inputIdx < 0 {
			continue
		}
		if err := validateCopyColumnKind(cm.jsonKey, cm.schemaTyp, cols[cm.inputIdx].Kind); err != nil {
			return err
		}
	}
	return nil
}

func (w *CopyBulkWriter) checkBatchNotNull(cols []CopyColumnBatch, rows int) error {
	for i := range w.cols {
		cm := &w.cols[i]
		if cm.inputIdx < 0 || cm.nullable {
			continue
		}
		if err := checkCopyColumnNotNull(&cols[cm.inputIdx], rows, cm.jsonKey, w.table); err != nil {
			return err
		}
	}
	return nil
}

func (w *CopyBulkWriter) appendEncodedPK(dst []byte, pkInt int64, pkFloat float64, pkBool bool, pkBytes []byte) ([]byte, error) {
	switch w.pkKind {
	case CopyColumnInt64:
		return appendOrderedCopyPKNumber(dst, strconv.AppendInt(w.numBuf[:0], pkInt, 10), w.limits.MaxKeyBytes)
	case CopyColumnFloat64:
		if pkFloat == 0 {
			pkFloat = 0
		}
		if w.pkTyped.kind == typedFloat4 {
			return appendOrderedCopyPKNumber(dst, pginput.AppendFloat4(w.numBuf[:0], float32(pkFloat)), w.limits.MaxKeyBytes)
		}
		return appendOrderedCopyPKNumber(dst, pginput.AppendFloat8(w.numBuf[:0], pkFloat), w.limits.MaxKeyBytes)
	case CopyColumnBool:
		if w.limits.MaxKeyBytes < 1 {
			return dst, durable.ErrKeyTooLarge
		}
		dst, _ = orderedkey.AppendBool(dst, pkBool, orderedkey.Ascending)
		return dst, nil
	default:
		return appendOrderedCopyPKBytes(dst, pkBytes, w.limits.MaxKeyBytes)
	}
}

func (w *CopyBulkWriter) checkIntraBatchDuplicates(keyArena []byte, keyOffs []uint32, rows int) error {
	idx := slices.Grow(w.orderIdx[:0], rows)[:rows]
	for r := range rows {
		idx[r] = r
	}
	slices.SortFunc(idx, func(a, b int) int {
		return bytes.Compare(keyArena[keyOffs[a]:keyOffs[a+1]], keyArena[keyOffs[b]:keyOffs[b+1]])
	})
	w.orderIdx = idx
	for i := 1; i < rows; i++ {
		ka := keyArena[keyOffs[idx[i-1]]:keyOffs[idx[i-1]+1]]
		kb := keyArena[keyOffs[idx[i]]:keyOffs[idx[i]+1]]
		if bytes.Equal(ka, kb) {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
		}
	}
	return nil
}

func (w *CopyBulkWriter) stageBatch(keyArena, docArena []byte, keyOffs, docOffs []uint32, holeLens []uint16, trackHoles bool, rows int) error {
	if w.state.writes.Spill() == nil {
		w.state.writes.appendBulk(keyArena, keyOffs, docArena, docOffs, rows, w.state.statementRevision)
		if trackHoles {
			w.state.copyHoleLens = holeLens
		} else {
			w.state.copyHoleLensOK = false
		}
		w.bytesAdded += uint64(len(keyArena) + len(docArena))
		w.state.copyBytes = w.bytesAdded
		estHeap := w.bytesAdded + uint64(w.state.writes.count())*txSpillHeapBytesPerKey
		if txSpillSupported && estHeap > uint64(txspill.Threshold) {
			w.state.copySorted = false
			return w.tx.spillWrites(w.state)
		}
		w.state.copySorted = w.allAscending
		w.state.copyBulk = true
		return nil
	}
	w.state.copySorted = false
	if err := w.state.stageCopySpill(keyArena, docArena, keyOffs, docOffs, rows, w.state.statementRevision); err != nil {
		return err
	}
	w.bytesAdded += uint64(len(keyArena) + len(docArena))
	return nil
}

// WriteBatch encodes one column-major batch directly into canonical JSON rows
// and stages them atomically into the transaction overlay.
func (w *CopyBulkWriter) WriteBatch(cols []CopyColumnBatch, rows int) error {
	if w == nil || w.closed || rows == 0 {
		return nil
	}
	if w.mem != nil {
		return w.mem.WriteBatch(cols, rows)
	}
	if w.wide != nil {
		return w.wide.writeBatch(cols, rows)
	}
	if w.tx.done {
		return errors.New("vibedb: bulk COPY transaction state is no longer active")
	}
	if w.firstBatch {
		if err := w.validateBatch(cols); err != nil {
			return err
		}
		if w.slab == nil && w.state.writes.Spill() == nil && w.state.writes.count() == 0 {
			w.state.writes.reserve(max(rows, 4096))
		}
		w.firstBatch = false
	}
	if err := w.checkBatchNotNull(cols, rows); err != nil {
		return err
	}
	if w.slab != nil && w.state.copySlab == w.slab {
		if err := w.slab.appendBatch(cols, rows); err != nil {
			return err
		}
		w.bytesAdded = w.slab.bytesAdded
		w.state.copyBytes = w.slab.bytesAdded
		return nil
	}
	if w.slab != nil {
		w.slab = nil
		if w.state.writes.count() == 0 && w.state.writes.Spill() == nil {
			w.state.writes.reserve(max(rows, 4096))
		}
	}

	keyArena := w.keyArena[:0]
	if cap(keyArena) < max(rows*12, 64) {
		keyArena = make([]byte, 0, max(rows*12, 64))
	}
	docArena := make([]byte, 0, max(rows*88, 256))
	keyOffs := append(w.keyOffs[:0], 0)
	docOffs := append(w.docOffs[:0], 0)

	w.prevKey = w.prevKey[:0]
	w.batchAsc = true
	snap := w.state.snapshot
	trackHoles := w.state.copyHoleLensOK && w.state.copyHoleCount > 0 && len(w.state.copySegLens) == w.state.copyHoleCount+1
	var holeLens []uint16
	if trackHoles {
		holeLens = slices.Grow(w.state.copyHoleLens, rows*w.state.copyHoleCount)
	}

	for r := range rows {
		docStart := len(docArena)
		docArena = append(docArena, '{')
		var pkBytes []byte
		var pkInt int64
		var pkFloat float64
		var pkBool bool
		wroteField := false
		for i := range w.cols {
			cm := &w.cols[i]
			if cm.inputIdx < 0 {
				continue
			}
			cb := &cols[cm.inputIdx]
			if wroteField {
				docArena = append(docArena, ',')
			}
			docArena = append(docArena, cm.quotedKey...)
			holeStart := len(docArena)
			wroteField = true
			if cb.NullCount > 0 && cb.IsNull(r) {
				docArena = append(docArena, "null"...)
				if trackHoles {
					holeLens = append(holeLens, 4)
				}
				continue
			}
			switch cb.Kind {
			case CopyColumnInt64:
				v := cb.Ints[r]
				if cm.typed.kind == typedFloat4 {
					f32, ferr := normalizeFloat4Value(float64(v), &cm.typed)
					if ferr != nil {
						return ferr
					}
					docArena = pginput.AppendFloat4(docArena, f32)
					if cm.isPK {
						pkFloat = float64(f32)
					}
				} else {
					docArena = strconv.AppendInt(docArena, v, 10)
					if cm.isPK {
						if w.pkKind == CopyColumnFloat64 {
							pkFloat = float64(v)
						} else {
							pkInt = v
						}
					}
				}
			case CopyColumnFloat64:
				v := cb.Floats[r]
				if cm.typed.kind == typedFloat4 {
					f32, ferr := normalizeFloat4Value(v, &cm.typed)
					if ferr != nil {
						return ferr
					}
					docArena = pginput.AppendFloat4(docArena, f32)
					if cm.isPK {
						pkFloat = float64(f32)
					}
				} else {
					var ok bool
					if docArena, ok = appendStoredFloat(docArena, v); !ok {
						return errors.New("non-finite float value is not supported")
					}
					if cm.isPK {
						if v == 0 {
							v = 0
						}
						pkFloat = v
					}
				}
			case CopyColumnBool:
				b := cb.Bools[r]
				docArena = appendJSONBool(docArena, b)
				if cm.isPK {
					pkBool = b
				}
			case CopyColumnBytes:
				var rawPK []byte
				var err error
				docArena, w.valBuf, rawPK, err = appendCopyBytesJSON(docArena, w.valBuf, cb.BytesAt(r), &cm.typed, w.now)
				if err != nil {
					return err
				}
				if cm.isPK {
					pkBytes = rawPK
				}
			}
			if trackHoles {
				hl := len(docArena) - holeStart
				if hl > 0xFFFF {
					trackHoles = false
					w.state.copyHoleLensOK = false
				} else {
					holeLens = append(holeLens, uint16(hl))
				}
			}
		}
		docArena = append(docArena, '}')
		if w.limits.MaxDocumentBytes > 0 && len(docArena)-docStart > w.limits.MaxDocumentBytes {
			return durable.ErrDocumentTooLarge
		}
		keyStart := len(keyArena)
		var err error
		keyArena, err = w.appendEncodedPK(keyArena, pkInt, pkFloat, pkBool, pkBytes)
		if err != nil {
			return err
		}
		kb := keyArena[keyStart:]

		if w.hasMaxKey && bytes.Compare(kb, w.maxKey) <= 0 {
			w.allAscending = false
			if bytes.Compare(kb, w.minKey) >= 0 && w.state.writes.hasBytes(kb) {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
			}
		}
		if r > 0 && w.batchAsc {
			if cmp := bytes.Compare(w.prevKey, kb); cmp == 0 {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
			} else if cmp > 0 {
				w.batchAsc = false
				w.allAscending = false
			}
		}
		if w.batchAsc {
			w.prevKey = append(w.prevKey[:0], kb...)
		}
		if w.checkDisk && snap != nil {
			found, err := snap.ContainsKey(kb)
			if err != nil {
				return err
			}
			if found {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
			}
		}
		keyOffs = append(keyOffs, uint32(len(keyArena)))
		docOffs = append(docOffs, uint32(len(docArena)))
	}

	w.keyArena, w.keyOffs, w.docOffs = keyArena, keyOffs, docOffs
	if !w.batchAsc {
		if err := w.checkIntraBatchDuplicates(keyArena, keyOffs, rows); err != nil {
			return err
		}
	}
	w.updateKeyBounds(keyArena, keyOffs, rows)
	return w.stageBatch(keyArena, docArena, keyOffs, docOffs, holeLens, trackHoles, rows)
}

func (w *CopyBulkWriter) updateKeyBoundsRow(kb []byte) {
	if !w.hasMaxKey {
		w.minKey = append(w.minKey[:0], kb...)
		w.maxKey = append(w.maxKey[:0], kb...)
		w.hasMaxKey = true
	} else if bytes.Compare(kb, w.minKey) < 0 {
		w.minKey = append(w.minKey[:0], kb...)
	} else if bytes.Compare(kb, w.maxKey) > 0 {
		w.maxKey = append(w.maxKey[:0], kb...)
	}
}

func (w *CopyBulkWriter) updateKeyBounds(keyArena []byte, keyOffs []uint32, rows int) {
	if rows == 0 {
		return
	}
	if w.batchAsc {
		w.updateKeyBoundsRow(keyArena[keyOffs[0]:keyOffs[1]])
		if rows > 1 {
			w.updateKeyBoundsRow(keyArena[keyOffs[rows-1]:keyOffs[rows]])
		}
		return
	}
	for r := range rows {
		w.updateKeyBoundsRow(keyArena[keyOffs[r]:keyOffs[r+1]])
	}
}

// Close releases temporary scratch buffers retained on w.
func (w *CopyBulkWriter) Close() {
	if w == nil || w.closed {
		return
	}
	w.closed = true
	if w.mem != nil {
		w.mem.Close()
		w.mem = nil
		return
	}
	if w.wide != nil {
		// Leave state.copyWide attached so tx.Commit flushes (and tx.Rollback
		// discards) buffered wide blocks atomically; pgwire calls Commit without
		// calling Close first.
		w.wide = nil
		return
	}
	w.orderIdx = nil
	w.docBuf = nil
	w.keyBuf = nil
	w.valBuf = nil
	w.prevKey = nil
	w.minKey = nil
	w.maxKey = nil
	w.hasMaxKey = false
	w.keyOffs = nil
	w.docOffs = nil
	w.keyArena = nil
	w.docArena = nil
	w.slab = nil
}
