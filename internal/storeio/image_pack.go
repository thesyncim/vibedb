package storeio

import (
	"encoding/binary"
	"slices"
	"sync"

	"github.com/pierrec/lz4/v4"
)

// Only physical journal appends can be packed. The high offset bit
// makes older readers reject this entry instead of installing block data.
const packedImageOffset uint64 = 1 << 63
const imageBlock = 64 << 10

type imagePacker struct {
	compressor lz4.Compressor
	scratch    [imageBlock]byte
}

var imagePackers = sync.Pool{New: func() any { return new(imagePacker) }}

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
	packer := imagePackers.Get().(*imagePacker)
	defer imagePackers.Put(packer)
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

// When earlier entries cannot shrink enough, verify the next journal
// record by record and append its packed bytes directly to the frame.
type imageStream struct {
	imagePacker
	raw  [imageBlock]byte
	read [imageBlock]byte
}

var imageStreams = sync.Pool{New: func() any { return new(imageStream) }}

func (r *RecoveryJournal) appendPacked(d *ImageDelta, name string, p RecoveryPosition) error {
	length := r.cursor - p.Offset
	if len(name) > 255 || length > RecoveryJournalMaxCapacityBytes || length < imageBlock || len(*d)+21+len(name) >= MaxImageDelta {
		return ErrJournalGap
	}
	s := imageStreams.Get().(*imageStream)
	defer imageStreams.Put(s)
	stream := recoveryRecordStream{file: r.file, capacity: r.cursor, buffer: s.read[:0]}
	start := len(*d)
	out := slices.Grow(*d, 21+len(name))[:start+21+len(name)]
	header := out[start:]
	header[0] = byte(len(name))
	binary.LittleEndian.PutUint64(header[1:], p.FileOffset()|packedImageOffset)
	binary.LittleEndian.PutUint64(header[9:], length)
	copy(header[21:], name)
	payload := len(out)
	buf := s.raw[:0]
	for p.Offset < r.cursor {
		raw, err := stream.imageRecord(p.Offset, r.header.SectorSize, p.Sequence)
		if err != nil {
			return err
		}
		p.Sequence++
		p.Offset += uint64(len(raw))
		for len(raw) > 0 {
			k := min(len(raw), imageBlock-len(buf))
			buf = append(buf, raw[:k]...)
			raw = raw[k:]
			if len(buf) == imageBlock || p.Offset == r.cursor && len(raw) == 0 {
				stored := s.compress(buf)
				if len(out)+4+len(stored) > MaxImageDelta {
					return ErrJournalGap
				}
				out = binary.LittleEndian.AppendUint32(out, uint32(len(stored)))
				out = append(out, stored...)
				buf = buf[:0]
			}
		}
	}
	if p.Sequence != r.nextSequence || uint64(len(out)-payload) >= length {
		return ErrJournalGap
	}
	binary.LittleEndian.PutUint32(out[start+17:], uint32(len(out)-payload))
	*d = out
	return nil
}

// Size only the candidate read from the prefix. The normal scanner
// authenticates the whole record, including its sequence, before use.
func (s *recoveryRecordStream) imageRecord(at uint64, sector uint32, seq uint64) ([]byte, error) {
	if s.capacity-at < RecoveryJournalRecordPrefixSize {
		return nil, ErrJournalGap
	}
	if at-s.start+RecoveryJournalRecordPrefixSize > uint64(len(s.buffer)) {
		if err := s.fill(at, RecoveryJournalRecordPrefixSize); err != nil {
			return nil, err
		}
	}
	b := s.buffer[at-s.start:]
	body := uint64(binary.LittleEndian.Uint32(b[28:]))
	switch binary.LittleEndian.Uint16(b[4:]) {
	case RecoveryRecordKindPut, RecoveryRecordKindDelete:
		body += uint64(binary.LittleEndian.Uint32(b[24:]))
	}
	n, ok := checkedRecoveryPadRaw(sector, RecoveryJournalRecordPrefixSize+body+RecoveryJournalRecordTrailerSize)
	if !ok || n <= 0 || uint64(n) > s.capacity-at {
		return nil, ErrJournalGap
	}
	if n > len(b) {
		if err := s.fill(at, n); err != nil {
			return nil, err
		}
		b = s.buffer
	}
	_, got, err := scanRecoveryRecord(b[:n], sector, seq, nil, true)
	if err != nil {
		return nil, err
	}
	if got != n {
		return nil, ErrJournalGap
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
	if off < recoveryJournalRegionStart || string(name) == "txn.vtm" || size > RecoveryJournalMaxCapacityBytes || uint64(len(data)) >= size || off+size > recoveryJournalRegionStart+RecoveryJournalMaxCapacityBytes {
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
