package storeio

import "encoding/binary"

// SplitOutput counts bytes during sizing and forwards them during replay.
// Write must consume its argument before returning. A single record larger
// than the transfer block uses separate header and body writes.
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

func (a *packedAppend) flushRecords() error {
	binary.LittleEndian.PutUint32(a.buf[17:], uint32(len(a.buf)-21-len(a.name)))
	err := a.stream.emit(a.buf)
	a.buf = a.buf[:0]
	return err
}

func (a *packedAppend) streamRecord(raw []byte, off uint64) error {
	if len(a.buf) > 0 && len(raw) > cap(a.buf)-len(a.buf) {
		if err := a.flushRecords(); err != nil {
			return err
		}
	}
	if len(a.buf) == 0 {
		a.buf = a.buf[:21+len(a.name)]
		a.buf[0] = byte(len(a.name))
		binary.LittleEndian.PutUint64(a.buf[1:], off)
		binary.LittleEndian.PutUint64(a.buf[9:], 0)
		copy(a.buf[21:], a.name)
		if len(raw) > cap(a.buf)-len(a.buf) {
			binary.LittleEndian.PutUint32(a.buf[17:], uint32(len(raw)))
			if err := a.stream.emit(a.buf); err != nil {
				return err
			}
			a.buf = a.buf[:0]
			return a.stream.emit(raw)
		}
	}
	if a.stream.Write == nil {
		// Measuring needs the same entry boundaries, without a payload copy.
		a.buf = a.buf[:len(a.buf)+len(raw)]
	} else {
		a.buf = append(a.buf, raw...)
	}
	return nil
}
