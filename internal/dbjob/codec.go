package dbjob

import (
	"encoding/binary"

	"github.com/thesyncim/vibejson/x/byteview"
)

// Records are length delimited and borrow immutable snapshot bytes. Only active builds retain
// the canonical schema plan. A version byte precedes counts.
func encode(d *directory) ([]byte, error) {
	return encodeInto(nil, d)
}
func encodeSize(d *directory) (int, error) {
	if len(d.Active) > maxActive || len(d.History) > historyLimit {
		return 0, ErrJobDirectory
	}
	size := 13
	for i := range d.Active {
		a := &d.Active[i]
		size += 32 + 8*4 + len(a.Kind) + len(a.Table) + len(a.Operation) + len(a.State) + len(a.Owner) + len(a.Coordinator) + len(a.Checkpoint) + len(a.Plan)
	}
	for i := range d.History {
		a := &d.History[i]
		size += 32 + 8*4 + len(a.Kind) + len(a.Table) + len(a.Operation) + len(a.State) + len(a.Owner) + len(a.Coordinator) + len(a.Checkpoint) + len(a.Plan)
	}
	if size > MaxBytes {
		return 0, ErrJobDirectory
	}
	return size, nil
}

func putString(dst []byte, off int, s string) int {
	binary.LittleEndian.PutUint32(dst[off:], uint32(len(s)))
	off += 4
	copy(dst[off:], s)
	return off + len(s)
}

func putRecords(dst []byte, off int, records []Record) int {
	for i := range records {
		a := &records[i]
		binary.LittleEndian.PutUint64(dst[off:], a.ID)
		binary.LittleEndian.PutUint64(dst[off+8:], a.Progress)
		binary.LittleEndian.PutUint64(dst[off+16:], a.Pulse)
		binary.LittleEndian.PutUint64(dst[off+24:], a.Attempt)
		off += 32
		off = putString(dst, off, a.Kind)
		off = putString(dst, off, a.Table)
		off = putString(dst, off, a.Operation)
		off = putString(dst, off, a.State)
		off = putString(dst, off, a.Owner)
		off = putString(dst, off, a.Coordinator)
		off = putString(dst, off, a.Checkpoint)
		off = putString(dst, off, a.Plan)
	}
	return off
}

func encodeInto(buf []byte, d *directory) ([]byte, error) {
	size, err := encodeSize(d)
	if err != nil {
		return nil, err
	}
	if cap(buf) < size {
		buf = make([]byte, size)
	}
	raw := buf[:size]
	raw[0] = 3
	binary.LittleEndian.PutUint64(raw[1:], d.Revision)
	binary.LittleEndian.PutUint16(raw[9:], uint16(len(d.Active)))
	binary.LittleEndian.PutUint16(raw[11:], uint16(len(d.History)))
	off := putRecords(raw, 13, d.Active)
	putRecords(raw, off, d.History)
	return raw, nil
}

const maxActive = 256

func decode(raw []byte, d *directory) error {
	return decodeInto(raw, d, nil)
}
func decodeInto(raw []byte, d *directory, records []Record) error {
	return parseImage(raw, d, records, nil)
}
func parseImage(raw []byte, d *directory, records []Record, remaining *int) error {
	if len(raw) < 13 || len(raw) > MaxBytes || (raw[0] != 1 && raw[0] != 2 && raw[0] != 3) {
		return ErrJobDirectory
	}
	version := raw[0]
	d.Revision = binary.LittleEndian.Uint64(raw[1:])
	active := int(binary.LittleEndian.Uint16(raw[9:]))
	history := int(binary.LittleEndian.Uint16(raw[11:]))
	if d.Revision == 0 || active > maxActive || history > historyLimit {
		return ErrJobDirectory
	}
	raw = raw[13:]
	n := active + history + 2
	if cap(records) < n {
		records = make([]Record, n)
	} else {
		records = records[:n]
	}
	d.Active = records[: active : active+1]
	d.History = records[active+1 : active+1+history]
	for _, rows := range [][]Record{d.Active, d.History} {
		for i := range rows {
			a := &rows[i]
			if len(raw) < 16 {
				return ErrJobDirectory
			}
			a.ID = binary.LittleEndian.Uint64(raw)
			a.Progress = binary.LittleEndian.Uint64(raw[8:])
			raw = raw[16:]
			a.Pulse = 0
			if version >= 2 {
				if len(raw) < 8 {
					return ErrJobDirectory
				}
				a.Pulse = binary.LittleEndian.Uint64(raw)
				raw = raw[8:]
			}
			a.Attempt = 0
			a.Plan = ""
			if version >= 3 {
				if len(raw) < 8 {
					return ErrJobDirectory
				}
				a.Attempt = binary.LittleEndian.Uint64(raw)
				raw = raw[8:]
			}
			for index, s := range [...]*string{&a.Kind, &a.Table, &a.Operation, &a.State, &a.Owner, &a.Coordinator, &a.Checkpoint, &a.Plan} {
				if index == 7 && version < 3 {
					break
				}
				if len(raw) < 4 {
					return ErrJobDirectory
				}
				n := binary.LittleEndian.Uint32(raw)
				raw = raw[4:]
				if uint64(n) > uint64(len(raw)) {
					return ErrJobDirectory
				}
				*s = byteview.String(raw[:n])
				raw = raw[n:]
			}
			if a.ID == 0 || a.Operation == "" || a.State == "" {
				return ErrJobDirectory
			}
		}
	}
	if remaining != nil {
		*remaining = len(raw)
		return nil
	}
	if len(raw) != 0 {
		return ErrJobDirectory
	}
	return nil
}
