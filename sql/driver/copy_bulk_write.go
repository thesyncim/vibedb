package driver

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
		for i := range w.cols {
			cm := &w.cols[i]
			if cm.inputIdx < 0 {
				continue
			}
			cb := &cols[cm.inputIdx]
			switch cm.schemaTyp {
			case store.SchemaInteger:
				if cb.Kind != CopyColumnInt64 {
					return fmt.Errorf("vibedb: COPY column %q kind mismatch", cm.jsonKey)
				}
			case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
				if cb.Kind != CopyColumnFloat64 && cb.Kind != CopyColumnInt64 {
					return fmt.Errorf("vibedb: COPY column %q kind mismatch", cm.jsonKey)
				}
			case store.SchemaBool:
				if cb.Kind != CopyColumnBool {
					return fmt.Errorf("vibedb: COPY column %q kind mismatch", cm.jsonKey)
				}
			case store.SchemaString:
				if cb.Kind != CopyColumnBytes {
					return fmt.Errorf("vibedb: COPY column %q kind mismatch", cm.jsonKey)
				}
			}
		}
		if w.slab == nil && w.state.writes.pending == nil {
			w.state.writes.pending = make(map[string]*txMutation, max(rows, 4096))
		}
		w.firstBatch = false
	}

	// Fast NOT NULL check over each column's null bitset before encoding rows.
	for i := range w.cols {
		cm := &w.cols[i]
		if cm.inputIdx < 0 || cm.nullable {
			continue
		}
		if cols[cm.inputIdx].NullCount > 0 {
			for r := range rows {
				if cols[cm.inputIdx].IsNull(r) {
					return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", cm.jsonKey, w.table)
				}
			}
		}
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
		if w.state.writes.pending == nil && w.state.writes.spill == nil {
			w.state.writes.pending = make(map[string]*txMutation, max(rows, 4096))
		}
	}

	keyArena := make([]byte, 0, max(rows*12, 64))
	docArena := make([]byte, 0, max(rows*88, 256))
	keyOffs := w.keyOffs[:0]
	docOffs := w.docOffs[:0]
	keyOffs = append(keyOffs, 0)
	docOffs = append(docOffs, 0)

	w.prevKey = w.prevKey[:0]
	w.batchAsc = true
	pending := w.state.writes.pending
	snap := w.state.snapshot
	trackHoles := w.state.copyHoleLensOK && w.state.copyHoleCount > 0 && len(w.state.copySegLens) == w.state.copyHoleCount+1
	var holeLens []uint16
	if trackHoles {
		holeLens = slices.Grow(w.state.copyHoleLens, rows*w.state.copyHoleCount)
	}

	for r := range rows {
		doc := w.docBuf[:0]
		doc = append(doc, '{')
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
				doc = append(doc, ',')
			}
			doc = append(doc, cm.quotedKey...)
			holeStart := len(doc)
			wroteField = true
			if cb.NullCount > 0 && cb.IsNull(r) {
				doc = append(doc, "null"...)
				if trackHoles {
					holeLens = append(holeLens, 4)
				}
				continue
			}
			switch cb.Kind {
			case CopyColumnInt64:
				v := cb.Ints[r]
				doc = strconv.AppendInt(doc, v, 10)
				if cm.isPK {
					pkInt = v
				}
			case CopyColumnFloat64:
				v := cb.Floats[r]
				var ok bool
				if doc, ok = appendStoredFloat(doc, v); !ok {
					return errors.New("non-finite float value is not supported")
				}
				if cm.isPK {
					pkFloat = v
				}
			case CopyColumnBool:
				b := cb.Bools[r]
				if b {
					doc = append(doc, "true"...)
				} else {
					doc = append(doc, "false"...)
				}
				if cm.isPK {
					pkBool = b
				}
			case CopyColumnBytes:
				raw := cb.BytesAt(r)
				if cm.typed.kind == typedVarchar || cm.typed.kind == typedBPChar {
					var err error
					if raw, err = cutText(&cm.typed, raw); err != nil {
						return err
					}
				}
				if cm.typed.kind == typedNone || cm.typed.kind == typedVarchar || cm.typed.kind == typedBPChar {
					doc = appendJSONStringBytes(doc, raw)
					if cm.isPK {
						pkBytes = raw
					}
				} else {
					fastTS := false
					if cm.typed.kind == typedTimestamp || cm.typed.kind == typedTimestampTZ {
						if out, ok := appendFastCanonicalTimestamp27(w.valBuf[:0], raw, cm.typed.kind == typedTimestampTZ); ok {
							w.valBuf = out
							doc = appendJSONStringBytes(doc, w.valBuf)
							if cm.isPK {
								pkBytes = w.valBuf
							}
							fastTS = true
						}
					}
					if !fastTS {
						var err error
						w.valBuf, err = appendCanonicalTypedText(w.valBuf[:0], &cm.typed, byteview.String(raw), w.now)
						if err != nil {
							return err
						}
						doc = appendJSONStringBytes(doc, w.valBuf)
						if cm.isPK {
							pkBytes = w.valBuf
						}
					}
				}
			}
			if trackHoles {
				hl := len(doc) - holeStart
				if hl > 0xFFFF {
					trackHoles = false
					w.state.copyHoleLensOK = false
				} else {
					holeLens = append(holeLens, uint16(hl))
				}
			}
		}
		doc = append(doc, '}')
		w.docBuf = doc
		if w.limits.MaxDocumentBytes > 0 && len(doc) > w.limits.MaxDocumentBytes {
			return durable.ErrDocumentTooLarge
		}

		// Encode ordered primary key.
		kb := w.keyBuf[:0]
		switch w.pkKind {
		case CopyColumnInt64:
			nb := strconv.AppendInt(w.numBuf[:0], pkInt, 10)
			if sz, ok := orderedkey.NumberEncodedSize(nb); !ok || sz > w.limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
			kb, _ = orderedkey.AppendNumber(kb, nb, orderedkey.Ascending)
		case CopyColumnFloat64:
			nb := strconv.AppendFloat(w.numBuf[:0], pkFloat, 'g', -1, 64)
			if sz, ok := orderedkey.NumberEncodedSize(nb); !ok || sz > w.limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
			kb, _ = orderedkey.AppendNumber(kb, nb, orderedkey.Ascending)
		case CopyColumnBool:
			if w.limits.MaxKeyBytes < 1 {
				return durable.ErrKeyTooLarge
			}
			kb, _ = orderedkey.AppendBool(kb, pkBool, orderedkey.Ascending)
		default:
			if len(pkBytes)+2 > w.limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
			kb, _ = orderedkey.AppendString(kb, pkBytes, orderedkey.Ascending)
			if len(kb) > w.limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
		}
		w.keyBuf = kb

		// Check duplicates against prior batches in this transaction.
		// Keys outside [w.minKey, w.maxKey] cannot collide with any prior batch
		// (handles both monotonic ascending and rotated bulk COPY streams).
		if w.hasMaxKey {
			cmpMax := bytes.Compare(kb, w.maxKey)
			if cmpMax <= 0 {
				w.allAscending = false
				if bytes.Compare(kb, w.minKey) >= 0 {
					if w.state.writes.spill != nil {
						if _, ok := w.state.writes.spill.get(byteview.String(kb)); ok {
							return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
						}
					} else if _, exists := pending[byteview.String(kb)]; exists {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
					}
				}
			}
		}
		// Check intra-batch monotonicity; if out of order, verify intra-batch
		// uniqueness once after encoding via zero-map sort of w.orderIdx.
		if r > 0 && w.batchAsc {
			cmp := bytes.Compare(w.prevKey, kb)
			if cmp == 0 {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
			}
			if cmp > 0 {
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

		keyArena = append(keyArena, kb...)
		docArena = append(docArena, doc...)
		keyOffs = append(keyOffs, uint32(len(keyArena)))
		docOffs = append(docOffs, uint32(len(docArena)))
	}

	w.keyOffs = keyOffs
	w.docOffs = docOffs
	// Zero-map intra-batch duplicate detection when keys were not strictly ascending.
	if !w.batchAsc {
		idx := w.orderIdx[:0]
		if cap(idx) < rows {
			idx = make([]int, rows)
		} else {
			idx = idx[:rows]
		}
		for r := range rows {
			idx[r] = r
		}
		slices.SortFunc(idx, func(a, b int) int {
			return bytes.Compare(keyArena[keyOffs[a]:keyOffs[a+1]], keyArena[keyOffs[b]:keyOffs[b+1]])
		})
		for i := 1; i < rows; i++ {
			ka := keyArena[keyOffs[idx[i-1]]:keyOffs[idx[i-1]+1]]
			kb := keyArena[keyOffs[idx[i]]:keyOffs[idx[i]+1]]
			if bytes.Equal(ka, kb) {
				w.orderIdx = idx
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(kb))
			}
		}
		w.orderIdx = idx
	}
	for r := range rows {
		kb := keyArena[keyOffs[r]:keyOffs[r+1]]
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
	if w.state.writes.spill == nil {
		allKeys := string(keyArena)
		muts := make([]txMutation, rows)
		baseOrder := len(w.state.writes.order)
		rev := w.state.statementRevision
		w.state.writes.order = slices.Grow(w.state.writes.order, rows)[:baseOrder+rows]
		order := w.state.writes.order[baseOrder : baseOrder+rows]
		for r := range rows {
			ks := allKeys[keyOffs[r]:keyOffs[r+1]]
			m := &muts[r]
			m.bytes = docArena[docOffs[r]:docOffs[r+1]:docOffs[r+1]]
			m.conflictRevision = rev
			m.at = baseOrder + r
			pending[ks] = m
			order[r] = ks
		}
		if trackHoles {
			w.state.copyHoleLens = holeLens
		} else {
			w.state.copyHoleLensOK = false
		}
		w.bytesAdded += uint64(len(keyArena) + len(docArena))
		w.state.copyBytes = w.bytesAdded
		estHeap := w.bytesAdded + uint64(w.state.writes.count())*txSpillHeapBytesPerKey
		if txSpillSupported && estHeap > uint64(txSpillThreshold) {
			w.state.copySorted = false
			if err := w.tx.spillWrites(w.state); err != nil {
				return err
			}
		} else {
			w.state.copySorted = w.allAscending
			w.state.copyBulk = true
		}
	} else {
		w.state.copySorted = false
		rev := w.state.statementRevision
		set := w.state.writes.spill
		for r := range rows {
			ks := byteview.String(keyArena[keyOffs[r]:keyOffs[r+1]])
			doc := docArena[docOffs[r]:docOffs[r+1]:docOffs[r+1]]
			if _, existed, err := set.put(ks, doc, false, false, rev); err != nil {
				return err
			} else if !existed {
				w.state.writes.delta++
			}
		}
		w.bytesAdded += uint64(len(keyArena) + len(docArena))
	}
	return nil
}

// appendFastCanonicalTimestamp27 parses common ISO/PG timestamps directly into
// canonical 27-byte `YYYY-MM-DDTHH:MM:SS.ffffffZ` form with zero allocations.
// Non-UTC offsets and non-standard formats return ok=false so the caller falls
// back to appendCanonicalTypedText.
func appendFastCanonicalTimestamp27(dst, raw []byte, needUTC bool) ([]byte, bool) {
	n := len(raw)
	if n < 19 {
		return dst, false
	}
	if raw[4] != '-' || raw[7] != '-' || (raw[10] != ' ' && raw[10] != 'T') || raw[13] != ':' || raw[16] != ':' {
		return dst, false
	}
	digit2 := func(i int) (int, bool) {
		a, b := raw[i]-'0', raw[i+1]-'0'
		if a > 9 || b > 9 {
			return 0, false
		}
		return int(a)*10 + int(b), true
	}
	y1, ok := digit2(0)
	if !ok {
		return dst, false
	}
	y2, ok := digit2(2)
	if !ok {
		return dst, false
	}
	year := y1*100 + y2
	mon, ok := digit2(5)
	if !ok || mon < 1 || mon > 12 {
		return dst, false
	}
	day, ok := digit2(8)
	if !ok || day < 1 {
		return dst, false
	}
	var maxDay int
	switch mon {
	case 2:
		if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
			maxDay = 29
		} else {
			maxDay = 28
		}
	case 4, 6, 9, 11:
		maxDay = 30
	default:
		maxDay = 31
	}
	if day > maxDay {
		return dst, false
	}
	hour, ok := digit2(11)
	if !ok || hour > 23 {
		return dst, false
	}
	min, ok := digit2(14)
	if !ok || min > 59 {
		return dst, false
	}
	sec, ok := digit2(17)
	if !ok || sec > 59 {
		return dst, false
	}
	pos := 19
	micro := 0
	if pos < n && raw[pos] == '.' {
		pos++
		scale := 100000
		digits := 0
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			if digits < 6 {
				micro += int(raw[pos]-'0') * scale
				scale /= 10
			} else {
				return dst, false
			}
			digits++
			pos++
		}
		if digits == 0 {
			return dst, false
		}
	}
	tail := raw[pos:]
	switch len(tail) {
	case 0:
		if needUTC {
			return dst, false
		}
	case 1:
		if tail[0] != 'Z' && tail[0] != 'z' {
			return dst, false
		}
	case 3:
		if (tail[0] != '+' && tail[0] != '-') || tail[1] != '0' || tail[2] != '0' {
			return dst, false
		}
	case 6:
		if (tail[0] != '+' && tail[0] != '-') || tail[1] != '0' || tail[2] != '0' || tail[3] != ':' || tail[4] != '0' || tail[5] != '0' {
			return dst, false
		}
	default:
		return dst, false
	}
	return appendCanonicalTimestamp27(dst, year, mon, day, hour, min, sec, micro), true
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
