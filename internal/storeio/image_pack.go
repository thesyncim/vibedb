package storeio

import (
	"encoding/binary"
	"slices"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/scratchlease"
)

// Only physical journal appends can be packed. The high offset bit
// makes older readers reject this entry instead of installing block data.
const packedImageOffset uint64 = 1 << 63
const imageBlock = imageblock.Size

type imagePacker struct {
	compressor lz4.Compressor
	scratch    [imageBlock]byte
}

var imagePackers scratchlease.Pool[imagePacker]

func borrowImagePacker() *imagePacker {
	if p := imagePackers.Get(); p != nil {
		return p
	}
	return new(imagePacker)
}

// Finish packs the final appends of a cut that already required packing.
// Ordinary cuts keep their original representation.
func (d *ImageDelta) Finish() error {
	if len(*d) < imageBlock {
		return nil
	}
	for rest := *d; len(rest) > 0; {
		_, off, _, _, err := rest.Take()
		if err != nil {
			return err
		}
		if off&packedImageOffset != 0 {
			return d.compact()
		}
	}
	return nil
}

// compact packs completed appends in place only when the next append
// would overflow the frame. Leave the marker mutable for split rebinding.
func (d *ImageDelta) compact() error {
	var packer *imagePacker
	defer func() {
		if packer != nil {
			imagePackers.Put(packer)
		}
	}()
	rest := *d
	out := rest[:0]
	for len(rest) > 0 {
		entry := rest
		name, off, size, data, err := rest.Take()
		if err != nil {
			return err
		}
		head := entry[:21+len(name)]
		if off != 0 && size == 0 && off&packedImageOffset == 0 && string(name) != "txn.vtm" && len(data) >= imageBlock {
			if packer == nil {
				packer = borrowImagePacker()
			}
			if packed := packer.pack(data); len(packed) < len(data) {
				binary.LittleEndian.PutUint64(head[1:], off|packedImageOffset)
				binary.LittleEndian.PutUint64(head[9:], uint64(len(data)))
				binary.LittleEndian.PutUint32(head[17:], uint32(len(packed)))
				data = packed
			}
		}
		out = append(out, head...)
		out = append(out, data...)
	}
	*d = out
	return nil
}

// Find a block that pays for every length word. Until then leave the
// input untouched. Shift any raw prefix backwards from the end so each
// length word lands in space freed by the compressed block.
func (p *imagePacker) pack(data []byte) []byte {
	overhead := 4 * ((len(data) + imageBlock - 1) / imageBlock)
	out := data[:0]
	for at := 0; at < len(data); at += imageBlock {
		block := data[at:min(at+imageBlock, len(data))]
		stored := p.compress(block)
		if len(out) == 0 {
			if len(stored)+overhead >= len(block) {
				continue
			}
			for i := at/imageBlock - 1; i >= 0; i-- {
				pos := i * (imageBlock + 4)
				copy(data[pos+4:], data[i*imageBlock:(i+1)*imageBlock])
				binary.LittleEndian.PutUint32(data[pos:], imageBlock)
			}
			out = data[:at+4*(at/imageBlock)]
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(stored)))
		out = append(out, stored...)
	}
	if len(out) == 0 {
		return data
	}
	return out
}

func (p *imagePacker) compress(block []byte) []byte {
	n, err := p.compressor.CompressBlock(block, p.scratch[:len(block)])
	if err == nil && n > 0 && n < len(block) {
		return p.scratch[:n]
	}
	return block
}

// packedAppend keeps the frame length private until all records and
// boundary positions have been verified. Blocks can span split windows.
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

// Direct replay needs only transfer blocks. Borrow the compressor
// separately when an in-memory frame actually needs packing.
func (a *packedAppend) borrowBlocks() {
	a.raw = imageblock.Borrow()
	a.read = imageblock.Borrow()
}

func (a *packedAppend) release() {
	if a.packer != nil {
		imagePackers.Put(a.packer)
	}
	a.read.Release()
	a.raw.Release()
}

func (a *packedAppend) begin(d ImageDelta, name string, off, length uint64) error {
	if len(name) > 255 || length > RecoveryJournalMaxCapacityBytes {
		return ErrJournalGap
	}
	if length < imageBlock || len(d)+21+len(name) >= MaxImageDelta {
		return ErrImageOverflow
	}
	a.borrowBlocks()
	a.packer = borrowImagePacker()
	a.left = length
	a.buf = a.raw[:0]
	a.start = len(d)
	a.payload = len(d) + 21 + len(name)
	a.out = slices.Grow(d, 21+len(name))[:a.payload]
	header := a.out[a.start:]
	header[0] = byte(len(name))
	binary.LittleEndian.PutUint64(header[1:], off|packedImageOffset)
	binary.LittleEndian.PutUint64(header[9:], length)
	copy(header[21:], name)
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
			stored := a.packer.compress(a.buf)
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

// Size only the candidate read from the prefix. The normal scanner
// authenticates the whole record, including its sequence, before use.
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

// ImageInflater reuses at most one journal's worth of decoded bytes.
// Unpacked entries borrow the original frame without touching scratch.
type ImageInflater struct{ raw []byte }

func (z *ImageInflater) Take(d *ImageDelta) (name []byte, off, size uint64, data []byte, err error) {
	return z.take(d, nil)
}

// Apply streams a packed entry into a private restore copy. Discard the
// copy on any error, including a malformed final block.
func (z *ImageInflater) Apply(d *ImageDelta, patch func(string, int64, uint64, []byte) error) error {
	name, off, size, data, err := z.take(d, patch)
	if err != nil || data == nil {
		return err
	}
	return patch(string(name), int64(off), size, data)
}

func (z *ImageInflater) take(d *ImageDelta, patch func(string, int64, uint64, []byte) error) (name []byte, off, size uint64, data []byte, err error) {
	name, off, size, data, err = d.Take()
	if err != nil || off&packedImageOffset == 0 {
		return
	}
	off &^= packedImageOffset
	if off < recoveryJournalRegionStart || string(name) == "txn.vtm" || size > RecoveryJournalMaxCapacityBytes || uint64(len(data)) >= size || off > recoveryJournalRegionStart+ReplicaJournalMaxBytes-size {
		return nil, 0, 0, nil, ErrJournalGap
	}
	need := int(size)
	var target string
	if patch != nil {
		need = min(need, imageBlock)
		target = string(name)
	}
	if cap(z.raw) < need {
		z.raw = make([]byte, need)
	}
	z.raw = z.raw[:need]
	dst := z.raw
	for left := int(size); left > 0; {
		if len(data) < 4 {
			return nil, 0, 0, nil, ErrJournalGap
		}
		n := binary.LittleEndian.Uint32(data)
		data = data[4:]
		block := dst[:min(left, imageBlock)]
		if n == 0 || n > uint32(len(block)) || int(n) > len(data) {
			return nil, 0, 0, nil, ErrJournalGap
		}
		if int(n) == len(block) {
			copy(block, data[:n])
		} else if got, e := lz4.UncompressBlock(data[:n], block); e != nil || got != len(block) {
			return nil, 0, 0, nil, ErrJournalGap
		}
		data = data[n:]
		left -= len(block)
		if patch != nil {
			if err := patch(target, int64(off), 0, block); err != nil {
				return nil, 0, 0, nil, err
			}
			off += uint64(len(block))
		} else {
			dst = dst[len(block):]
		}
	}
	if len(data) != 0 {
		return nil, 0, 0, nil, ErrJournalGap
	}
	if patch != nil {
		return nil, 0, 0, nil, nil
	}
	return name, off, 0, z.raw, nil
}

func imageRecordSize(b []byte, sector uint32) (int, bool) {
	body := uint64(binary.LittleEndian.Uint32(b[28:]))
	switch binary.LittleEndian.Uint16(b[4:]) {
	case RecoveryRecordKindPut, RecoveryRecordKindDelete:
		body += uint64(binary.LittleEndian.Uint32(b[24:]))
	}
	return checkedRecoveryPadRaw(sector, RecoveryJournalRecordPrefixSize+body+RecoveryJournalRecordTrailerSize)
}
