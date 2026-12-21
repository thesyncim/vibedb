package storeio

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// ErrImageReused means a borrowed range changed during replay. Discard
// the private frame and retry from the acknowledged cut. Retained split
// history may still cover it.
var ErrImageReused = fmt.Errorf("borrowed journal range was reused: %w", ErrJournalGap)

// ImageRange borrows a committed append prefix. The publisher must discard
// the private frame if physical journal reuse overlaps the read.
type ImageRange struct {
	journal *RecoveryJournal
	epoch   uint64
	packed  int
}

// FreezeAppend runs under the table writer. Snapshot mutable header slots
// and the frame entry header now, then stream the immutable body later.
func (r *RecoveryJournal) FreezeAppend(name string, p RecoveryPosition, write func([]byte) error, view *ImageRange) error {
	if r == nil || r.cursor <= p.Offset || r.hasBufferedBytes.Load() || len(name) > 255 {
		return ErrJournalGap
	}
	length := r.cursor - p.Offset
	total := length + uint64(21+len(name))
	if r.header != p.Header {
		if !r.header.GrewFrom(p.Header) {
			return ErrJournalGap
		}
		total += recoveryJournalRegionStart + uint64(21+len(name))
	}
	if total > uint64(MaxImageDelta) {
		return ErrImageOverflow
	}
	block := imageblock.Borrow()
	defer block.Release()
	var header ImageDelta = block[:0]
	if r.header != p.Header {
		if err := header.add(r.file, name, 0, recoveryJournalRegionStart+r.header.Capacity, recoveryJournalRegionStart); err != nil {
			return err
		}
	}
	entry := block[len(header):]
	entry[0] = byte(len(name))
	binary.LittleEndian.PutUint64(entry[1:], p.FileOffset())
	binary.LittleEndian.PutUint64(entry[9:], 0)
	binary.LittleEndian.PutUint32(entry[17:], uint32(length))
	copy(entry[21:], name)
	if err := write(block[:len(header)+21+len(name)]); err != nil {
		return err
	}
	*view = ImageRange{journal: r, epoch: r.imageEpoch.Load()}
	return nil
}

func (v ImageRange) Active() bool { return v.journal != nil }

// Stream runs outside writer gates. Only the immutable file handle and
// the atomic reuse epoch may be read from the live journal here.
func (v ImageRange) Stream(p, end RecoveryPosition, write func([]byte) error) error {
	if v.packed == 0 {
		return v.stream(p, end, write)
	}
	n, err := v.pack(p, end, write)
	if err == nil && n != v.packed {
		return ErrJournalGap
	}
	return err
}

// SizePacked patches the private append header only if packing saves space.
// The second pass verifies the same journal epoch and exact encoded length.
func (v *ImageRange) SizePacked(p, end RecoveryPosition, header []byte) (uint64, error) {
	length := end.Offset - p.Offset
	if length < imageBlock || length > RecoveryJournalMaxCapacityBytes {
		return length, nil
	}
	// Only measure block lengths here. Replay validates every record
	// before publication, including blocks that cross record boundaries.
	b := imageblock.Borrow()
	defer b.Release()
	compressor := borrowImagePacker()
	defer imagePackers.Put(compressor)
	n := 0
	for at := uint64(0); at < length; at += imageBlock {
		if v.epoch != v.journal.imageEpoch.Load() {
			return 0, ErrImageReused
		}
		raw := b[:min(length-at, imageBlock)]
		if _, err := v.journal.file.ReadAt(raw, int64(p.FileOffset()+at)); err != nil {
			return 0, v.readError(err)
		}
		n += 4 + len(compressor.compress(raw))
	}
	if uint64(n) >= length {
		return length, nil
	}
	binary.LittleEndian.PutUint64(header[1:], p.FileOffset()|packedImageOffset)
	binary.LittleEndian.PutUint64(header[9:], length)
	binary.LittleEndian.PutUint32(header[17:], uint32(n))
	v.packed = n
	return uint64(n), nil
}

// UseRaw restores the original entry if the packed group still overflows.
func (v *ImageRange) UseRaw(p, end RecoveryPosition, header []byte) {
	v.packed = 0
	binary.LittleEndian.PutUint64(header[1:], p.FileOffset())
	binary.LittleEndian.PutUint64(header[9:], 0)
	binary.LittleEndian.PutUint32(header[17:], uint32(end.Offset-p.Offset))
}

func (v ImageRange) pack(p, end RecoveryPosition, write func([]byte) error) (int, error) {
	a := packedAppend{left: end.Offset - p.Offset, packer: borrowImagePacker()}
	a.borrowBlocks()
	defer a.release()
	a.buf = a.raw[:0]
	if err := v.stream(p, end, func(raw []byte) error { return a.writeTo(raw, write) }); err != nil {
		return 0, err
	}
	if a.left != 0 {
		return 0, ErrJournalGap
	}
	return a.encoded, nil
}

// Prefer the retry signal when a concurrent recycle caused a short
// read or invalid record. Never mask errors from the destination writer.
func (v ImageRange) readError(err error) error {
	if v.epoch != v.journal.imageEpoch.Load() {
		return ErrImageReused
	}
	return err
}

func (v ImageRange) stream(p, end RecoveryPosition, write func([]byte) error) error {
	r := v.journal
	if r == nil || end.Offset <= p.Offset || end.Offset > end.Header.Capacity {
		return ErrJournalGap
	}
	if v.epoch != r.imageEpoch.Load() {
		return ErrImageReused
	}
	block := imageblock.Borrow()
	defer block.Release()
	stream := recoveryRecordStream{file: r.file, capacity: end.Offset, buffer: block[:0]}
	var wide splitRecordBuffer
	defer wide.release()
	for p.Offset < end.Offset {
		n, err := stream.imageRecordLength(p.Offset, p.Header.SectorSize, recoveryJournalRegionStart)
		if err != nil {
			return v.readError(err)
		}
		_, err = stream.imageRecordBody(p.Offset, recoveryJournalRegionStart, n, &wide)
		if err != nil {
			return v.readError(err)
		}
		// Send complete records together so narrow rows do not turn
		// into a write syscall per sector.
		window := stream.buffer[p.Offset-stream.start:]
		used := 0
		for {
			_, got, err := scanRecoveryRecord(window[used:used+n], p.Header.SectorSize, p.Sequence, nil, true)
			if err != nil {
				return v.readError(err)
			}
			if got != n {
				return v.readError(ErrJournalGap)
			}
			used += n
			p.Sequence++
			if len(window)-used < RecoveryJournalRecordPrefixSize {
				break
			}
			next, ok := imageRecordSize(window[used:], p.Header.SectorSize)
			if !ok || next <= 0 || next > len(window)-used {
				break
			}
			n = next
		}
		if err = write(window[:used]); err != nil {
			return err
		}
		p.Offset += uint64(used)
		if v.epoch != r.imageEpoch.Load() {
			return ErrImageReused
		}
	}
	if p.Sequence != end.Sequence {
		return ErrJournalGap
	}
	return nil
}
