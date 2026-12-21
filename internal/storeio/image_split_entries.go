package storeio

import (
	"bytes"
	"encoding/binary"
)

// splitEntries validates a batch one block at a time. Headers can straddle
// blocks. Values need only a byte count. Save the last key in the now idle
// entry framing buffer, or its source offset if it exceeds that buffer.
type splitEntries struct {
	rec              RecoveryRecord
	body, start      int
	left             uint32
	header           [RecoveryBatchEntryHeaderSize]byte
	used             int
	key, done, value int
	prev             int
	keyOff, prevOff  int64
	ordered          bool
}

func (e *splitEntries) begin(block []byte, n int, source, seq uint64) bool {
	le := binary.LittleEndian
	e.rec = RecoveryRecord{Kind: le.Uint16(block[4:]), Sequence: seq, Generation: source + 1}
	e.left = le.Uint32(block[24:])
	if le.Uint32(block) != recoveryRecordMagic || le.Uint16(block[6:]) != 0 || e.left == 0 ||
		seq == 0 || le.Uint64(block[8:]) != seq || source+1 == 0 || le.Uint64(block[16:]) != source+1 {
		return false
	}
	body := RecoveryJournalRecordPrefixSize + uint64(le.Uint32(block[28:]))
	padded, ok := checkedRecoveryPadRaw(RecoveryJournalMinSectorSize, body+RecoveryJournalRecordTrailerSize)
	if !ok || padded != n {
		return false
	}
	e.body = int(body)
	e.start = RecoveryJournalRecordPrefixSize
	switch e.rec.Kind {
	case RecoveryRecordKindBatch:
	case RecoveryRecordKindConditionalBatch:
		e.rec.Conditional, ok = decodeRecoveryConditionalHeader(block[e.start:])
		if !ok {
			return false
		}
		e.start += RecoveryConditionalHeaderSize
	default:
		return false
	}
	return body >= uint64(e.start) && uint64(e.left)*(RecoveryBatchEntryHeaderSize+1) <= body-uint64(e.start) && recoveryBatchEntryArenaFits(uint64(e.left))
}

func (e *splitEntries) consume(s *recoveryRecordStream, buf, data []byte, off int64) error {
	for len(data) > 0 {
		var k int
		switch {
		case e.done < e.key:
			k = min(e.key-e.done, len(data))
			if err := e.keyPart(s, buf, data[:k]); err != nil {
				return err
			}
			e.done += k
			if e.done == e.key {
				if !e.ordered && e.key <= e.prev {
					return ErrJournalGap
				}
				e.prev, e.prevOff = e.key, e.keyOff
			}
		case e.value > 0:
			k = min(e.value, len(data))
			e.value -= k
		default:
			if e.left == 0 {
				return ErrJournalGap
			}
			k = copy(e.header[e.used:], data)
			e.used += k
			if e.used == len(e.header) {
				le := binary.LittleEndian
				key, val := le.Uint32(e.header[4:]), le.Uint32(e.header[8:])
				if !recoveryBatchEntryKindAllowed(e.rec.Kind, le.Uint16(e.header[:])) || le.Uint16(e.header[2:]) != 0 ||
					key == 0 || uint64(key)+uint64(val) > uint64(e.body) {
					return ErrJournalGap
				}
				e.key, e.value, e.keyOff = int(key), int(val), off+int64(k)
				e.used, e.done, e.ordered = 0, 0, false
				e.left--
			}
		}
		data = data[k:]
		off += int64(k)
	}
	return nil
}

func (e *splitEntries) keyPart(s *recoveryRecordStream, buf, part []byte) error {
	if !e.ordered && e.done < e.prev {
		n := min(e.prev-e.done, len(part))
		old := buf
		if e.prev <= len(buf) || e.key <= len(buf) {
			old = buf[e.done:]
		}
		old = old[:n]
		if e.prev > len(buf) {
			off := e.prevOff + int64(e.done)
			if s.scratch != nil {
				if err := readImageSpill(s.scratch, old, off); err != nil {
					return err
				}
			} else if _, err := readFullAt(s.file, old, off); err != nil {
				return err
			}
		}
		cmp := bytes.Compare(old, part[:n])
		if cmp > 0 {
			return ErrJournalGap
		}
		e.ordered = cmp < 0
	}
	if e.key <= len(buf) && e.left != 0 {
		copy(buf[e.done:], part)
	}
	return nil
}

func (e *splitEntries) complete() bool {
	return e.left == 0 && e.used == 0 && e.done == e.key && e.value == 0
}
