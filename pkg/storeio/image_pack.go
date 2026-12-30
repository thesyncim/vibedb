package storeio

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibecodec/backupimage"
	"github.com/thesyncim/vibedb/pkg/imageblock"
)

const packedImageOffset uint64 = backupimage.PackedOffsetBit
const imageBlock = imageblock.Size

type imagePacker = backupimage.BlockPacker

func borrowImagePacker() *imagePacker { return backupimage.BorrowBlockPacker() }

func mapBackupImageErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, backupimage.ErrGap):
		return ErrJournalGap
	case errors.Is(err, backupimage.ErrOverflow):
		return ErrImageOverflow
	default:
		return err
	}
}

// Finish packs the final appends of a cut that already required packing.
func (d *ImageDelta) Finish() error {
	return mapBackupImageErr((*backupimage.Delta)(d).Finish("txn.vtm"))
}

// compact packs completed appends in place only when the next append would
// overflow the frame.
func (d *ImageDelta) compact() error {
	return mapBackupImageErr((*backupimage.Delta)(d).Compact("txn.vtm"))
}

// packedAppend keeps the frame length private until all records and boundary
// positions have been verified. Blocks can span split windows.
type packedAppend struct {
	encoded        int
	name           string
	packer         *imagePacker
	raw, read      *imageblock.Block
	out            ImageDelta
	start, payload int
	buf            []byte
	left           uint64
}

func (a *packedAppend) borrowBlocks() {
	a.raw = imageblock.Borrow()
	a.read = imageblock.Borrow()
}

func (a *packedAppend) release() {
	a.packer.Release()
	a.read.Release()
	a.raw.Release()
}

func (a *packedAppend) begin(d ImageDelta, name string, off, length uint64) error {
	if len(name) > backupimage.MaxNameLen || length > RecoveryJournalMaxCapacityBytes {
		return ErrJournalGap
	}
	if length < imageBlock || len(d)+backupimage.EntryHeaderLen+len(name) >= MaxImageDelta {
		return ErrImageOverflow
	}
	a.borrowBlocks()
	a.packer = borrowImagePacker()
	a.left = length
	a.buf = a.raw[:0]
	a.start = len(d)
	a.payload = len(d) + backupimage.EntryHeaderLen + len(name)
	if cap(d) < a.payload {
		next := make(ImageDelta, a.payload)
		copy(next, d)
		a.out = next
	} else {
		a.out = d[:a.payload]
	}
	encodeImageEntryHeader(a.out[a.start:], name, off|packedImageOffset, length, 0)
	return nil
}

func (a *packedAppend) write(raw []byte) error { return a.writeTo(raw, nil) }
func (a *packedAppend) writeTo(raw []byte, emit func([]byte) error) error {
	if uint64(len(raw)) > a.left {
		return ErrJournalGap
	}
	a.left -= uint64(len(raw))
	for len(raw) > 0 {
		k := min(len(raw), imageBlock-len(a.buf))
		a.buf = append(a.buf, raw[:k]...)
		raw = raw[k:]
		if len(a.buf) == imageBlock || a.left == 0 && len(raw) == 0 {
			stored := a.packer.CompressBlock(a.buf)
			if emit != nil {
				a.encoded += 4 + len(stored)
				if err := emit(binary.LittleEndian.AppendUint32(a.read[:0], uint32(len(stored)))); err != nil {
					return err
				}
				if err := emit(stored); err != nil {
					return err
				}
			} else {
				if len(a.out)+4+len(stored) > MaxImageDelta {
					return ErrImageOverflow
				}
				a.out = binary.LittleEndian.AppendUint32(a.out, uint32(len(stored)))
				a.out = append(a.out, stored...)
			}
			a.buf = a.buf[:0]
		}
	}
	return nil
}

func (a *packedAppend) finish(d *ImageDelta) error {
	size := len(a.out) - a.payload
	if a.left != 0 {
		return ErrJournalGap
	}
	if uint64(size) >= binary.LittleEndian.Uint64(a.out[a.start+9:]) {
		return ErrImageOverflow
	}
	binary.LittleEndian.PutUint32(a.out[a.start+17:], uint32(size))
	*d = a.out
	return nil
}

func (r *RecoveryJournal) appendPacked(d *ImageDelta, name string, p RecoveryPosition) error {
	var a packedAppend
	if err := a.begin(*d, name, p.FileOffset(), r.cursor-p.Offset); err != nil {
		return err
	}
	defer a.release()
	stream := recoveryRecordStream{file: r.file, capacity: r.cursor, buffer: a.read[:0]}
	for p.Offset < r.cursor {
		raw, err := stream.imageRecord(p.Offset, r.header.SectorSize, int64(recoveryJournalRegionStart))
		if err != nil {
			return err
		}
		_, got, err := scanRecoveryRecord(raw, r.header.SectorSize, p.Sequence, nil, true)
		if err != nil {
			return err
		}
		if got != len(raw) {
			return ErrJournalGap
		}
		if err = a.write(raw); err != nil {
			return err
		}
		p.Sequence++
		p.Offset += uint64(len(raw))
	}
	if p.Sequence != r.nextSequence {
		return ErrJournalGap
	}
	return a.finish(d)
}

func (s *recoveryRecordStream) imageRecordLength(at uint64, sector uint32, base int64) (int, error) {
	if s.capacity-at < RecoveryJournalRecordPrefixSize {
		return 0, ErrJournalGap
	}
	if at-s.start+RecoveryJournalRecordPrefixSize > uint64(len(s.buffer)) {
		if err := s.fillFrom(at, RecoveryJournalRecordPrefixSize, base); err != nil {
			return 0, err
		}
	}
	b := s.buffer[at-s.start:]
	n, ok := imageRecordSize(b, sector)
	if !ok || n <= 0 || uint64(n) > min(s.capacity-at, RecoveryJournalMaxCapacityBytes) {
		return 0, ErrJournalGap
	}
	return n, nil
}

func (s *recoveryRecordStream) imageRecord(at uint64, sector uint32, base int64) ([]byte, error) {
	n, err := s.imageRecordLength(at, sector, base)
	if err != nil {
		return nil, err
	}
	return s.imageRecordBody(at, base, n, nil)
}

func (s *recoveryRecordStream) imageRecordBody(at uint64, base int64, n int, wide *splitRecordBuffer) ([]byte, error) {
	b := s.buffer[at-s.start:]
	if n > len(b) {
		if wide != nil && n > cap(s.buffer) {
			buf := wide.reserve(n)
			s.buffer = append(buf[:0], b...)
			s.start = at
		}
		if err := s.fillFrom(at, n, base); err != nil {
			return nil, err
		}
		b = s.buffer
	}
	return b[:n], nil
}

// ImageInflater delegates LZ4 block inflation to vibecodec/backupimage.
type ImageInflater struct{ inner backupimage.Inflater }

func (z *ImageInflater) Take(d *ImageDelta) (name []byte, off, size uint64, data []byte, err error) {
	name, off, size, data, err = z.inner.Take((*backupimage.Delta)(d), recoveryJournalRegionStart, recoveryJournalRegionStart+ReplicaJournalMaxBytes, RecoveryJournalMaxCapacityBytes, "txn.vtm")
	return name, off, size, data, mapBackupImageErr(err)
}

func (z *ImageInflater) Apply(d *ImageDelta, patch func(string, int64, uint64, []byte) error) error {
	return mapBackupImageErr(z.inner.Apply((*backupimage.Delta)(d), recoveryJournalRegionStart, recoveryJournalRegionStart+ReplicaJournalMaxBytes, RecoveryJournalMaxCapacityBytes, "txn.vtm", patch))
}

func imageRecordSize(b []byte, sector uint32) (int, bool) {
	body := uint64(binary.LittleEndian.Uint32(b[28:]))
	switch binary.LittleEndian.Uint16(b[4:]) {
	case RecoveryRecordKindPut, RecoveryRecordKindDelete:
		body += uint64(binary.LittleEndian.Uint32(b[24:]))
	}
	return checkedRecoveryPadRaw(sector, RecoveryJournalRecordPrefixSize+body+RecoveryJournalRecordTrailerSize)
}
