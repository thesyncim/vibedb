package storeio

import (
	"encoding/binary"
	"math"
)

// Bit-exact Gorilla XOR streaming decode/validation and random-access helpers.

// decodeGorillaCore executes the Gorilla XOR bit decoder for full-stream
// validation/decoding and prefix random-access without a per-row call frame.
func decodeGorillaCore(src []byte, n int, checkEnd bool, dstU []uint64, dstF []float64) (uint64, error) {
	if len(src) < 8 || n <= 0 {
		return 0, ErrCascadeCorrupt
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	if dstU != nil {
		dstU = dstU[:n]
		dstU[0] = prev
	} else if dstF != nil {
		dstF = dstF[:n]
		dstF[0] = math.Float64frombits(prev)
	}
	if n == 1 {
		if checkEnd && len(src) != 8 {
			return 0, ErrCascadeCorrupt
		}
		return prev, nil
	}
	br := cascadeBitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return 0, ErrCascadeCorrupt
		}
		if b0 != 0 {
			b1, ok := br.readBits(1)
			if !ok {
				return 0, ErrCascadeCorrupt
			}
			if b1 == 0 {
				if prevLead == 255 {
					return 0, ErrCascadeCorrupt
				}
				bitsVal, ok := br.readBits(prevSig)
				if !ok {
					return 0, ErrCascadeCorrupt
				}
				prev ^= bitsVal << uint(prevTrail)
			} else {
				leadU, ok := br.readBits(5)
				if !ok {
					return 0, ErrCascadeCorrupt
				}
				sigMinus1, ok := br.readBits(6)
				if !ok {
					return 0, ErrCascadeCorrupt
				}
				lead := int(leadU)
				sig := int(sigMinus1) + 1
				if lead+sig > 64 {
					return 0, ErrCascadeCorrupt
				}
				trail := 64 - lead - sig
				bitsVal, ok := br.readBits(sig)
				if !ok {
					return 0, ErrCascadeCorrupt
				}
				prev ^= bitsVal << uint(trail)
				prevLead, prevTrail, prevSig = lead, trail, sig
			}
		}
		if dstU != nil {
			dstU[i] = prev
		} else if dstF != nil {
			dstF[i] = math.Float64frombits(prev)
		}
	}
	if checkEnd && !br.doneZero() {
		return 0, ErrCascadeCorrupt
	}
	return prev, nil
}

func decodeGorillaU64Into(dst []uint64, src []byte, n int) error {
	_, err := decodeGorillaCore(src, n, true, dst, nil)
	return err
}

func decodeGorillaFloat64Into(dst []float64, src []byte, n int) error {
	_, err := decodeGorillaCore(src, n, true, nil, dst)
	return err
}

func validateGorillaStream(src []byte, n int) error {
	_, err := decodeGorillaCore(src, n, true, nil, nil)
	return err
}

func decodeGorillaAt(src []byte, row int) (uint64, bool) {
	if row < 0 {
		return 0, false
	}
	v, err := decodeGorillaCore(src, row+1, false, nil, nil)
	if err != nil {
		return 0, false
	}
	return v, true
}

func decodeDoubleDeltaAt(src []byte, row int) (uint64, bool) {
	if len(src) < 25 || row < 0 {
		return 0, false
	}
	first := binary.LittleEndian.Uint64(src[0:8])
	if row == 0 {
		return first, true
	}
	firstD := binary.LittleEndian.Uint64(src[8:16])
	cur := first + firstD
	if row == 1 {
		return cur, true
	}
	baseDD := binary.LittleEndian.Uint64(src[16:24])
	width := int(src[24])
	prevD := firstD
	if width == 0 {
		for i := 2; i <= row; i++ {
			d := prevD + baseDD
			cur += d
			prevD = d
		}
		return cur, true
	}
	br := cascadeBitReader{src: src[25:]}
	for i := 2; i <= row; i++ {
		dd, ok := br.readBits(width)
		if !ok {
			return 0, false
		}
		d := prevD + baseDD + dd
		cur += d
		prevD = d
	}
	return cur, true
}
