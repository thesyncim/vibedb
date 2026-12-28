package memlife

import "math"

// ByteVec is a pointer-free packed byte vector storing concatenated payloads in
// data and element boundaries in offs (len(items)+1 uint32 offsets).
//
// When backend is non-nil, data grows via backend.Alloc charged to tag and must
// be released via Release. Zero value is an empty heap-backed ByteVec ready
// for use. Not safe for concurrent use.
type ByteVec struct {
	data    []byte
	offs    []uint32
	dataReg *Region
	backend Backend
	tag     Tag
}

// NewByteVec returns an empty ByteVec whose data buffer is allocated from
// backend and charged to tag. If backend is nil, data grows on the Go heap.
func NewByteVec(tag Tag, backend Backend) ByteVec {
	if !validTag(tag) {
		tag = TagByteMap
	}
	return ByteVec{
		backend: backend,
		tag:     tag,
	}
}

// Len returns the number of items stored in the vector.
func (v *ByteVec) Len() int {
	if len(v.offs) <= 1 {
		return 0
	}
	return len(v.offs) - 1
}

// ByteLen returns the total payload byte length across all items.
func (v *ByteVec) ByteLen() int {
	return len(v.data)
}

// At returns a clipped slice aliasing item i, or nil if i is out of range.
// The returned slice is invalidated by Append, AppendString, Reserve, Reset,
// or Release.
func (v *ByteVec) At(i int) []byte {
	if i < 0 || i >= v.Len() {
		return nil
	}
	lo := int(v.offs[i])
	hi := int(v.offs[i+1])
	return v.data[lo:hi:hi]
}

// Append appends item b to the vector.
func (v *ByteVec) Append(b []byte) {
	end := v.checkAppendLen(len(b))
	v.ensureOffsHeader()
	v.growData(len(b))
	v.data = append(v.data, b...)
	v.offs = append(v.offs, end)
}

// AppendString appends string s to the vector without allocating a []byte copy.
func (v *ByteVec) AppendString(s string) {
	end := v.checkAppendLen(len(s))
	v.ensureOffsHeader()
	v.growData(len(s))
	v.data = append(v.data, s...)
	v.offs = append(v.offs, end)
}

// Reserve ensures capacity for at least count items and bytes total payload
// bytes without reallocating.
func (v *ByteVec) Reserve(count, bytes int) {
	if count > 0 {
		needOffs := count + 1
		if cap(v.offs) < needOffs {
			next := make([]uint32, len(v.offs), needOffs)
			copy(next, v.offs)
			v.offs = next
		}
	}
	if bytes > 0 {
		if uint64(bytes) > math.MaxUint32 {
			panic("memlife: ByteVec exceeds uint32 offset limit")
		}
		if cap(v.data) < bytes {
			v.reallocData(bytes)
		}
	}
}

// Reset clears all items while retaining backing capacity for zero-allocation
// reuse. Any backend-managed data region remains active until Release.
func (v *ByteVec) Reset() {
	v.data = v.data[:0]
	if len(v.offs) > 0 {
		v.offs = v.offs[:1]
		v.offs[0] = 0
	}
}

// Release releases any backend-managed data region and detaches backing slices.
// Idempotent.
func (v *ByteVec) Release() {
	if v.dataReg != nil {
		_ = v.dataReg.Close()
		v.dataReg = nil
	}
	v.data = nil
	v.offs = nil
}

func (v *ByteVec) checkAppendLen(add int) uint32 {
	if uint64(len(v.data))+uint64(add) > math.MaxUint32 {
		panic("memlife: ByteVec exceeds uint32 offset limit")
	}
	return uint32(len(v.data) + add)
}

func (v *ByteVec) ensureOffsHeader() {
	if len(v.offs) == 0 {
		v.offs = append(v.offs, 0)
	}
}

func (v *ByteVec) growData(add int) {
	if add <= cap(v.data)-len(v.data) {
		return
	}
	need := len(v.data) + add
	newCap := cap(v.data) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 64 {
		newCap = 64
	}
	const maxByteVecCap = min(uint64(math.MaxUint32), uint64(math.MaxInt))
	if uint64(newCap) > maxByteVecCap {
		newCap = int(maxByteVecCap)
	}
	v.reallocData(newCap)
}

func (v *ByteVec) reallocData(newCap int) {
	if v.backend != nil {
		if reg, err := v.backend.Alloc(newCap, v.tag); err == nil {
			if buf, berr := reg.Bytes(); berr == nil {
				buf = buf[:len(v.data)]
				copy(buf, v.data)
				if v.dataReg != nil {
					_ = v.dataReg.Close()
				}
				v.data = buf
				v.dataReg = reg
				return
			}
			_ = reg.Close()
		}
	}
	buf := make([]byte, len(v.data), newCap)
	copy(buf, v.data)
	if v.dataReg != nil {
		_ = v.dataReg.Close()
		v.dataReg = nil
	}
	v.data = buf
}
