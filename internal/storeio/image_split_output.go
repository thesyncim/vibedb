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
	if output.Write == nil {
		// Measuring needs the same entry boundaries, without a payload copy.
		a.buf = a.buf[:len(a.buf)+len(raw)]
	} else {
		a.buf = append(a.buf, raw...)
	}
	return nil
}

// countImageEntries mirrors streamRecord packing for mixed record sizes.
// Prefixes determine framing only. Replay validates the payload before
// publication, including records larger than the read buffer.
func (s *recoveryRecordStream) countImageEntries(base int64, sector uint32, room, count uint64) (uint64, error) {
	var entries, free uint64
	for at := uint64(0); at < s.capacity; {
		if count == 0 {
			return 0, ErrJournalGap
		}
		n, err := s.imageRecordLength(at, sector, base)
		if err != nil {
			return 0, err
		}
		count--
		size := uint64(n)
		if size > free {
			entries++
			free = room
		}
		free -= min(free, size)
		at += size
	}
	if count != 0 {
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
