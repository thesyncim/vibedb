package storeio

import "encoding/binary"

// A single ordinary batch entry has no key ordering to check. Its lengths
// and kind are all in the first block. The sink keeps every block private
// until the source trailer and the rest of the window have been verified.
func (a *packedAppend) streamLargeRow(out *SplitOutput, s *recoveryRecordStream, at uint64, base int64, n int, source uint64, dst *RecoveryPosition) error {
	if len(a.buf) > 0 {
		if err := a.flushRecords(out); err != nil {
			return err
		}
	}
	a.startEntry(dst.FileOffset())
	binary.LittleEndian.PutUint32(a.buf[17:], uint32(n))
	if err := out.emit(a.buf); err != nil {
		return err
	}
	a.buf = a.buf[:0]
	var original, translated uint32
	var body int
	for pos := 0; pos < n; {
		// Leave the complete trailer together even if it straddles a block.
		k := min(imageBlock, n-pos)
		if k < n-pos && n-pos-k <= RecoveryJournalMinSectorSize {
			k -= RecoveryJournalMinSectorSize
		}
		if err := s.fillFrom(at+uint64(pos), k, base); err != nil {
			return err
		}
		block := s.buffer[:k]
		if pos == 0 {
			body = largeRowBody(block, n, source, dst.Sequence)
			if body == 0 {
				return ErrJournalGap
			}
		}
		data := block[:min(k, body-pos)]
		original = extendImageCRC(original, data)
		if source != dst.Generation {
			if pos == 0 {
				binary.LittleEndian.PutUint64(block[16:], dst.Generation+1)
			}
			translated = extendImageCRC(translated, data)
		}
		if pos+k == n {
			trailer := block[body-pos:]
			if binary.LittleEndian.Uint32(trailer) != original || binary.LittleEndian.Uint32(trailer[4:]) != ^original {
				return ErrJournalGap
			}
			if source != dst.Generation {
				binary.LittleEndian.PutUint32(trailer, translated)
				binary.LittleEndian.PutUint32(trailer[4:], ^translated)
			}
		}
		if err := out.emit(block); err != nil {
			return err
		}
		pos += k
	}
	dst.Generation++
	dst.Sequence++
	dst.Offset += uint64(n)
	return nil
}

// Fold the prior CRC into the first little-endian word of private read
// scratch so each chunk uses the same accelerated checksum as a full page.
func extendImageCRC(prev uint32, data []byte) uint32 {
	if prev == 0 {
		return PageChecksum(data)
	}
	first := binary.LittleEndian.Uint32(data)
	binary.LittleEndian.PutUint32(data, first^prev)
	sum := PageChecksum(data)
	binary.LittleEndian.PutUint32(data, first)
	return sum
}

// The caller selected a one-entry batch from the buffered prefix. Check
// the same framing and entry constraints as decodeRecoveryBatchRecord.
// A single key needs no ordering check against a predecessor.
func largeRowBody(block []byte, n int, source, seq uint64) int {
	le := binary.LittleEndian
	if le.Uint32(block) != recoveryRecordMagic || le.Uint16(block[4:]) != RecoveryRecordKindBatch ||
		le.Uint16(block[6:]) != 0 || le.Uint32(block[24:]) != 1 {
		return 0
	}
	if seq == 0 || le.Uint64(block[8:]) != seq || source+1 == 0 || le.Uint64(block[16:]) != source+1 {
		return 0
	}
	payload := uint64(le.Uint32(block[28:]))
	body := RecoveryJournalRecordPrefixSize + payload
	padded, ok := checkedRecoveryPadRaw(RecoveryJournalMinSectorSize, body+RecoveryJournalRecordTrailerSize)
	if !ok || padded != n {
		return 0
	}
	entry := block[RecoveryJournalRecordPrefixSize:]
	if !recoveryBatchEntryKindAllowed(RecoveryRecordKindBatch, le.Uint16(entry)) || le.Uint16(entry[2:]) != 0 {
		return 0
	}
	key, value := uint64(le.Uint32(entry[4:])), uint64(le.Uint32(entry[8:]))
	if key == 0 || key+value+RecoveryBatchEntryHeaderSize != payload {
		return 0
	}
	return int(body)
}
