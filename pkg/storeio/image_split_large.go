package storeio

import "encoding/binary"

// Keep output private until all entries, checksums and decisions match.
func (a *packedAppend) streamLargeBatch(out *SplitOutput, s *recoveryRecordStream, at uint64, base int64, n int, source uint64, dst *RecoveryPosition, bindings *splitBindings) error {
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
	var entries splitEntries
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
			if !entries.begin(block, n, dst.Header.SectorSize, source, dst.Sequence) {
				return ErrJournalGap
			}
		}
		body := entries.body
		data := block[:min(k, body-pos)]
		skip := max(0, entries.start-pos)
		if err := entries.consume(s, a.raw[:], data[skip:], base+int64(at)+int64(pos+skip)); err != nil {
			return err
		}
		original = extendImageCRC(original, data)
		if source != dst.Generation {
			if pos == 0 {
				binary.LittleEndian.PutUint64(block[16:], dst.Generation+1)
			}
			translated = extendImageCRC(translated, data)
		}
		if pos+k == n {
			if !entries.complete() {
				return ErrJournalGap
			}
			trailer := block[body-pos:]
			if binary.LittleEndian.Uint32(trailer) != original || binary.LittleEndian.Uint32(trailer[4:]) != ^original {
				return ErrJournalGap
			}
			if entries.rec.Kind == RecoveryRecordKindConditionalBatch && !bindings.translate(dst.Header, entries.rec, dst.Generation+1) {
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
