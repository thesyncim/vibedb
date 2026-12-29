package storeio

import (
	"encoding/binary"
	"os"
	"slices"
)

// ImageDelta is a bounded group of physical appends from one database cut.
// The outer WAL frame authenticates and publishes the entire group at once.
type ImageDelta []byte

const MaxImageDelta = int(RecoveryJournalMaxCapacityBytes)

// Entries carry a name, physical append offset, final file length and data.
// Only marker creation and adaptive journal growth specify a file length.
func (d *ImageDelta) add(f *os.File, name string, off, size, n uint64) error {
	b, err := d.reserve(name, off, size, n)
	if err != nil {
		return err
	}
	_, err = f.ReadAt(b, int64(off))
	return err
}

func encodeImageEntryHeader(dst []byte, name string, off, size uint64, length uint32) {
	dst[0] = byte(len(name))
	binary.LittleEndian.PutUint64(dst[1:], off)
	binary.LittleEndian.PutUint64(dst[9:], size)
	binary.LittleEndian.PutUint32(dst[17:], length)
	copy(dst[21:], name)
}

func (d *ImageDelta) reserve(name string, off, size, n uint64) ([]byte, error) {
	if len(name) > 255 || n == 0 || n > uint64(MaxImageDelta) {
		return nil, ErrJournalGap
	}
	k := 21 + len(name) + int(n)
	if len(*d)+k > MaxImageDelta {
		if err := d.compact(); err != nil {
			return nil, err
		}
		if len(*d)+k > MaxImageDelta {
			if off == 0 && size != 0 {
				return nil, ErrImageOverflow
			}
			return nil, ErrJournalGap
		}
	}
	start := len(*d)
	*d = slices.Grow(*d, k)[:start+k]
	b := (*d)[start:]
	encodeImageEntryHeader(b, name, off, size, uint32(n))
	return b[21+len(name):], nil
}

func (d *ImageDelta) Take() (name []byte, off, size uint64, data []byte, err error) {
	b := *d
	if len(b) < 21 {
		return nil, 0, 0, nil, ErrJournalGap
	}
	start := 21 + int(b[0])
	n := binary.LittleEndian.Uint32(b[17:])
	if n == 0 || uint64(n)+uint64(start) > uint64(len(b)) {
		return nil, 0, 0, nil, ErrJournalGap
	}
	end := start + int(n)
	*d = b[end:]
	return b[21:start], binary.LittleEndian.Uint64(b[1:]), binary.LittleEndian.Uint64(b[9:]), b[start:end], nil
}

type MarkerPosition struct {
	Header           TxnMarkerHeader
	Offset, Sequence uint64
}

func (m *TxnMarker) ImagePosition() MarkerPosition {
	if m == nil {
		return MarkerPosition{}
	}
	return MarkerPosition{m.header, txnMarkerRegionStart + m.cursor, m.nextSequence}
}

func (m *TxnMarker) AppendImage(d *ImageDelta, base MarkerPosition) error {
	end := m.ImagePosition()
	if base == end {
		return nil
	}
	if m == nil || len(m.writeBuf) != 0 || base.Offset >= end.Offset {
		return ErrJournalGap
	}
	var size uint64
	if base.Offset == 0 {
		size = txnMarkerRegionStart + m.header.Capacity
	} else if base.Header != end.Header {
		return ErrJournalGap
	}
	start := len(*d) + 21 + len("txn.vtm")
	if err := d.add(m.file, "txn.vtm", base.Offset, size, end.Offset-base.Offset); err != nil {
		return err
	}
	if base.Offset == 0 {
		start += txnMarkerRegionStart
		base.Sequence = m.header.BaseSequence + 1
	}
	var refs [TxnMarkerMaxTables]TxnTableRef
	for b := (*d)[start:]; len(b) > 0; {
		_, n, err := decodeTxnMarkerInto(b, base.Sequence, refs[:])
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) {
			return ErrJournalGap
		}
		base.Sequence++
		b = b[n:]
	}
	if base.Sequence != end.Sequence {
		return ErrJournalGap
	}
	return nil
}

// GrewFrom checks whether growth published new header slots without moving any live records.
// A recycle changes the base sequence and must never pass this test.
func (next RecoveryJournalHeader) GrewFrom(h RecoveryJournalHeader) bool {
	if !h.AdaptiveCapacity || h.Capacity >= next.Capacity || h.RecycleCount >= next.RecycleCount {
		return false
	}
	h.Capacity, h.RecycleCount = next.Capacity, next.RecycleCount
	h.InitialCapacity = next.InitialCapacity
	return h == next
}

func (r *RecoveryJournal) AppendImage(d *ImageDelta, name string, p RecoveryPosition) error {
	if r == nil || r.cursor <= p.Offset || r.hasBufferedBytes.Load() {
		return ErrJournalGap
	}
	// Adaptive journals occasionally send a second entry with the new
	// header slots. When allocating the first frame, leave room for that
	// entry so an equal-sized backlog won't force a second allocation.
	if cap(*d) == 0 && r.header.AdaptiveCapacity && len(name) <= 255 {
		need := r.cursor - p.Offset + recoveryJournalRegionStart + uint64(2*(21+len(name)))
		if need <= uint64(MaxImageDelta) {
			*d = make(ImageDelta, 0, int(need))
		}
	}
	if r.header != p.Header {
		if !r.header.GrewFrom(p.Header) {
			return ErrJournalGap
		}
		if err := d.add(r.file, name, 0, recoveryJournalRegionStart+r.header.Capacity, recoveryJournalRegionStart); err != nil {
			return err
		}
	}
	length := int(r.cursor - p.Offset)
	if err := d.add(r.file, name, p.FileOffset(), 0, r.cursor-p.Offset); err != nil {
		if err == ErrJournalGap {
			return r.appendPacked(d, name, p)
		}
		return err
	}
	b := (*d)[len(*d)-length:]

	vjwSc := r.replayScratch.takeVJW()
	defer func() { r.replayScratch.putVJW(vjwSc) }()
	for len(b) > 0 {
		_, n, err := scanRecoveryRecordWithVJW(b, r.header.SectorSize, p.Sequence, nil, &vjwSc, true)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) {
			return ErrJournalGap
		}
		b = b[n:]
		p.Sequence++
	}
	if p.Sequence != r.nextSequence {
		return ErrJournalGap
	}
	return nil
}
