package sealed

import (
	"encoding/binary"
	"io"
	"math"
)

func WriteUint64SliceLE(w io.Writer, src []uint64) error {
	buf := make([]byte, 0, 64<<10)
	for _, v := range src {
		if cap(buf)-len(buf) < 8 {
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}

func WriteFloat32SliceLE(w io.Writer, src []float32) error {
	buf := make([]byte, 0, 64<<10)
	for _, v := range src {
		if cap(buf)-len(buf) < 4 {
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
		buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
	}
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}
