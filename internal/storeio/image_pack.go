package storeio

import (
	"encoding/binary"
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

// The first block must save enough to cover every length word. Thus even
// an incompressible suffix can be moved without overwriting unread input.
func (p *imagePacker) pack(data []byte) []byte {
	out := data[:0]
	for src := data; len(src) > 0; {
		block := src[:min(len(src), imageBlock)]
		n, err := p.compressor.CompressBlock(block, p.scratch[:len(block)])
		if len(out) == 0 && (err != nil || n <= 0 || n+4*((len(data)+imageBlock-1)/imageBlock) >= len(block)) {
			return data
		}
		if err == nil && n > 0 && n < len(block) {
			block = p.scratch[:n]
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(block)))
		out = append(out, block...)
		src = src[min(len(src), imageBlock):]
	}
	return out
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
