package storeio

import "encoding/binary"

// SplitOutput counts bytes during sizing and forwards them during replay.
// Write must consume its argument before returning. A single record larger
// than the transfer block uses a header followed by one or more body writes.
type SplitOutput struct {
	Write func([]byte) error
	Size  uint64
}

func (o *SplitOutput) emit(raw []byte) error {
	o.Size += uint64(len(raw))
	if o.Write != nil {
		return o.Write(raw)
	}
	return nil
}

func (a *packedAppend) flushRecords(output *SplitOutput) error {
	binary.LittleEndian.PutUint32(a.buf[17:], uint32(len(a.buf)-21-len(a.name)))
	err := output.emit(a.buf)
	a.buf = a.buf[:0]
	return err
}

func (a *packedAppend) streamRecord(output *SplitOutput, raw []byte, off uint64) error {
	if len(a.buf) > 0 && len(raw) > cap(a.buf)-len(a.buf) {
		if err := a.flushRecords(output); err != nil {
			return err
		}
	}
	if len(a.buf) == 0 {
		a.startEntry(off)
		if len(raw) > cap(a.buf)-len(a.buf) {
			binary.LittleEndian.PutUint32(a.buf[17:], uint32(len(raw)))
			if err := output.emit(a.buf); err != nil {
				return err
			}
			a.buf = a.buf[:0]
			return output.emit(raw)
		}
	}
	a.buf = append(a.buf, raw...)
	return nil
}

// countImageEntries mirrors streamRecord packing for mixed record sizes.
// Sizing may rewrite private decision bytes from prepare headers. Replay
// starts with the original decisions and verifies each complete record.
// The publisher compares the two decision digests before publication.
func (s *recoveryRecordStream) countImageEntries(base int64, dst *RecoveryPosition, room, count, source uint64, b *splitBindings) (uint64, error) {
	var entries, free, index uint64
	for at := uint64(0); at < s.capacity; {
		if index == count {
			return 0, ErrJournalGap
		}
		n, err := s.imageRecordLength(at, dst.Header.SectorSize, base)
		if err != nil {
			return 0, err
		}
		if b.decisions.raw != nil {
			prefix := s.buffer[at-s.start:]
			if binary.LittleEndian.Uint16(prefix[4:]) == RecoveryRecordKindConditionalBatch {
				const need = RecoveryJournalRecordPrefixSize + RecoveryConditionalHeaderSize
				if n < need {
					return 0, ErrJournalGap
				}
				if len(prefix) < need {
					if err := s.fillFrom(at, need, base); err != nil {
						return 0, err
					}
					prefix = s.buffer
				}
				conditional, ok := decodeRecoveryConditionalHeader(prefix[RecoveryJournalRecordPrefixSize:need])
				rec := RecoveryRecord{Kind: RecoveryRecordKindConditionalBatch, Sequence: dst.Sequence + index, Generation: source + index + 1, Conditional: conditional}
				if !ok || binary.LittleEndian.Uint64(prefix[8:]) != rec.Sequence ||
					binary.LittleEndian.Uint64(prefix[16:]) != rec.Generation ||
					!b.translate(dst.Header, rec, dst.Generation+index+1) {
					return 0, ErrJournalGap
				}
			}
		}
		index++
		size := uint64(n)
		if size > free {
			entries++
			free = room
		}
		free -= min(free, size)
		at += size
	}
	if index != count {
		return 0, ErrJournalGap
	}
	return entries, nil
}

func (a *packedAppend) startEntry(off uint64) {
	a.buf = a.buf[:21+len(a.name)]
	a.buf[0] = byte(len(a.name))
	binary.LittleEndian.PutUint64(a.buf[1:], off)
	binary.LittleEndian.PutUint64(a.buf[9:], 0)
	copy(a.buf[21:], a.name)
}

func (a *packedAppend) streamGrowth(output *SplitOutput, dst *RecoveryPosition, n uint64) error {
	growth := ImageDelta(a.raw[:0])
	if err := dst.growImage(&growth, a.name, n); err != nil {
		return err
	}
	if len(growth) != 0 {
		return output.emit(growth)
	}
	return nil
}
