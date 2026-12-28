package index

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	efMagic0 = 'E'
	efMagic1 = 'F'
	efMagic2 = '0'
	efMagic3 = '1'

	efVersion = 1
	efHdrLen  = 64

	efCRC32CLen = 4
)

var (
	efCRC32CTable = crc32c.Table

	errEFTruncated = errors.New("index: elias-fano data truncated")
	errEFMagic     = errors.New("index: elias-fano bad magic")
	errEFVersion   = errors.New("index: elias-fano unsupported version")
	errEFFlags     = errors.New("index: elias-fano invalid header flags")
	errEFChecksum  = errors.New("index: elias-fano crc32c mismatch")
	errEFCorrupt   = errors.New("index: elias-fano corrupt payload")
)

// SerializedSize returns the exact byte length produced by MarshalInto.
func (ef *EliasFano) SerializedSize() int {
	return efHdrLen + ef.SizeBytes() + efCRC32CLen
}

// MarshalInto encodes ef into the fail-closed Castagnoli CRC32C-verified EF01
// wire format, appending to dst[:0].
func (ef *EliasFano) MarshalInto(dst []byte) ([]byte, error) {
	need := ef.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}

	dst[0] = efMagic0
	dst[1] = efMagic1
	dst[2] = efMagic2
	dst[3] = efMagic3
	dst[4] = efVersion
	dst[5] = 0
	dst[6] = ef.lowBits
	dst[7] = 0
	binary.LittleEndian.PutUint64(dst[8:16], ef.n)
	binary.LittleEndian.PutUint64(dst[16:24], ef.base)
	binary.LittleEndian.PutUint64(dst[24:32], ef.last)
	binary.LittleEndian.PutUint32(dst[32:36], uint32(len(ef.lower)))
	binary.LittleEndian.PutUint32(dst[36:40], uint32(len(ef.upper)))
	binary.LittleEndian.PutUint32(dst[40:44], uint32(len(ef.sel1Super)))
	binary.LittleEndian.PutUint32(dst[44:48], uint32(len(ef.sel1Long)))
	binary.LittleEndian.PutUint32(dst[48:52], uint32(len(ef.sel0Super)))
	binary.LittleEndian.PutUint32(dst[52:56], uint32(len(ef.sel0Long)))
	binary.LittleEndian.PutUint64(dst[56:64], ef.upperBits)

	off := efHdrLen
	for _, v := range ef.lower {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.upper {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.sel1Super {
		binary.LittleEndian.PutUint32(dst[off:off+4], v)
		off += 4
	}
	for _, v := range ef.sel1Long {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.sel0Super {
		binary.LittleEndian.PutUint32(dst[off:off+4], v)
		off += 4
	}
	for _, v := range ef.sel0Long {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}

	crc := crc32.Checksum(dst[:off], efCRC32CTable)
	binary.LittleEndian.PutUint32(dst[off:off+4], crc)
	return dst, nil
}

// UnmarshalEliasFano validates and decodes an EF01 wire buffer into a new
// EliasFano value. Every header field, length, padding bit, directory entry,
// bitmap popcount, and Castagnoli CRC32C checksum is checked fail-closed.
func UnmarshalEliasFano(src []byte) (*EliasFano, error) {
	ef := &EliasFano{}
	if err := ef.UnmarshalInto(src); err != nil {
		return nil, err
	}
	return ef, nil
}

// UnmarshalInto validates and decodes src into ef, reusing ef's backing slices
// when capacity permits. On error, ef is reset to empty.
func (ef *EliasFano) UnmarshalInto(src []byte) error {
	if len(src) < efHdrLen+efCRC32CLen {
		return errEFTruncated
	}
	if src[0] != efMagic0 || src[1] != efMagic1 || src[2] != efMagic2 || src[3] != efMagic3 {
		return errEFMagic
	}
	if src[4] != efVersion {
		return errEFVersion
	}
	if src[5] != 0 || src[7] != 0 {
		return errEFFlags
	}

	payloadEnd := len(src) - efCRC32CLen
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	gotCRC := crc32.Checksum(src[:payloadEnd], efCRC32CTable)
	if gotCRC != wantCRC {
		return errEFChecksum
	}

	lowBits := src[6]
	n := binary.LittleEndian.Uint64(src[8:16])
	base := binary.LittleEndian.Uint64(src[16:24])
	last := binary.LittleEndian.Uint64(src[24:32])
	lowWords := uint64(binary.LittleEndian.Uint32(src[32:36]))
	upperWords := uint64(binary.LittleEndian.Uint32(src[36:40]))
	sel1SuperLen := uint64(binary.LittleEndian.Uint32(src[40:44]))
	sel1LongLen := uint64(binary.LittleEndian.Uint32(src[44:48]))
	sel0SuperLen := uint64(binary.LittleEndian.Uint32(src[48:52]))
	sel0LongLen := uint64(binary.LittleEndian.Uint32(src[52:56]))
	upperBits := binary.LittleEndian.Uint64(src[56:64])

	if n == 0 {
		if base != 0 || last != 0 || lowBits != 0 || upperBits != 0 ||
			lowWords != 0 || upperWords != 0 ||
			sel1SuperLen != 0 || sel1LongLen != 0 ||
			sel0SuperLen != 0 || sel0LongLen != 0 ||
			payloadEnd != efHdrLen {
			return errEFCorrupt
		}
		ef.reset()
		return nil
	}

	if last < base || lowBits > 63 || n >= uint64(efSelLongFlag) {
		return errEFCorrupt
	}
	universe := last - base
	maxHi := universe >> lowBits
	if maxHi >= uint64(efSelLongFlag) || n+maxHi+1 >= uint64(efSelLongFlag) {
		return errEFCorrupt
	}
	wantUpperBits := n + maxHi + 1
	if upperBits != wantUpperBits {
		return errEFCorrupt
	}
	if lowWords != efLowWordCount(n, lowBits) {
		return errEFCorrupt
	}
	if upperWords != (upperBits+63)>>6 {
		return errEFCorrupt
	}
	if sel1SuperLen != (n+efSelStep-1)/efSelStep {
		return errEFCorrupt
	}
	numZeros := maxHi + 1
	if sel0SuperLen != (numZeros+efSelStep-1)/efSelStep {
		return errEFCorrupt
	}

	exactPayload := (lowWords+upperWords+sel1LongLen+sel0LongLen)*8 + (sel1SuperLen+sel0SuperLen)*4
	if uint64(payloadEnd-efHdrLen) != exactPayload {
		return errEFCorrupt
	}

	ef.n = n
	ef.base = base
	ef.last = last
	ef.maxHi = maxHi
	ef.upperBits = upperBits
	ef.lowBits = lowBits
	if lowBits == 0 {
		ef.lowMask = 0
	} else {
		ef.lowMask = (uint64(1) << lowBits) - 1
	}

	ef.lower = reuseSlice(ef.lower, int(lowWords))
	ef.upper = reuseSlice(ef.upper, int(upperWords))
	ef.sel1Super = reuseSlice(ef.sel1Super, int(sel1SuperLen))
	ef.sel1Long = reuseSlice(ef.sel1Long, int(sel1LongLen))
	ef.sel0Super = reuseSlice(ef.sel0Super, int(sel0SuperLen))
	ef.sel0Long = reuseSlice(ef.sel0Long, int(sel0LongLen))

	off := efHdrLen
	for i := range ef.lower {
		ef.lower[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.upper {
		ef.upper[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.sel1Super {
		ef.sel1Super[i] = binary.LittleEndian.Uint32(src[off : off+4])
		off += 4
	}
	for i := range ef.sel1Long {
		ef.sel1Long[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.sel0Super {
		ef.sel0Super[i] = binary.LittleEndian.Uint32(src[off : off+4])
		off += 4
	}
	for i := range ef.sel0Long {
		ef.sel0Long[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}

	if err := ef.validateLoaded(); err != nil {
		ef.reset()
		return err
	}
	return nil
}

func (ef *EliasFano) validateLoaded() error {
	// Check lower unused tail bits are zero.
	if ef.lowBits > 0 && len(ef.lower) > 0 {
		usedTail := (ef.n * uint64(ef.lowBits)) & 63
		if usedTail != 0 && (ef.lower[len(ef.lower)-1]>>usedTail) != 0 {
			return errEFCorrupt
		}
	}

	// Check upper unused tail bits are zero and popcount matches n.
	if rem := ef.upperBits & 63; rem != 0 {
		if (ef.upper[len(ef.upper)-1] >> rem) != 0 {
			return errEFCorrupt
		}
	}
	// Sentinel bit at upperBits-1 must be 0.
	sentPos := ef.upperBits - 1
	if (ef.upper[sentPos>>6] & (uint64(1) << (sentPos & 63))) != 0 {
		return errEFCorrupt
	}
	var ones uint64
	for _, w := range ef.upper {
		ones += uint64(bits.OnesCount64(w))
	}
	if ones != ef.n {
		return errEFCorrupt
	}

	if err := validateSelectDir(ef.upper, ef.upperBits, ef.n, false, ef.sel1Super, ef.sel1Long); err != nil {
		return err
	}
	if err := validateSelectDir(ef.upper, ef.upperBits, ef.maxHi+1, true, ef.sel0Super, ef.sel0Long); err != nil {
		return err
	}
	return nil
}

func validateSelectDir(upper []uint64, upperBits, totalTargets uint64, zeros bool, super []uint32, longTab []uint64) error {
	var prevPos uint64
	var longUsed uint64
	for s, raw := range super {
		var count uint64 = efSelStep
		if s == len(super)-1 {
			count = totalTargets - uint64(s)*efSelStep
		}
		var pos uint64
		if raw&efSelLongFlag != 0 {
			longBase := uint64(raw & efSelLongMask)
			if longBase != longUsed || longBase+count > uint64(len(longTab)) {
				return errEFCorrupt
			}
			for j := uint64(0); j < count; j++ {
				lp := longTab[longBase+j]
				if lp >= upperBits || !bitMatches(upper, lp, zeros) {
					return errEFCorrupt
				}
				if (s > 0 || j > 0) && lp <= prevPos {
					return errEFCorrupt
				}
				prevPos = lp
			}
			longUsed += count
			continue
		}
		pos = uint64(raw)
		if pos >= upperBits || !bitMatches(upper, pos, zeros) {
			return errEFCorrupt
		}
		if s > 0 && pos <= prevPos {
			return errEFCorrupt
		}
		prevPos = pos
	}
	if longUsed != uint64(len(longTab)) {
		return errEFCorrupt
	}
	return nil
}

func bitMatches(upper []uint64, pos uint64, zeros bool) bool {
	set := (upper[pos>>6] & (uint64(1) << (pos & 63))) != 0
	if zeros {
		return !set
	}
	return set
}
