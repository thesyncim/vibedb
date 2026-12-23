package storeio

import (
	"encoding/binary"
	"math"
)

// Bit-exact Gorilla XOR streaming decode/validation and random-access helpers.

func decodeGorillaU64Into(dst []uint64, src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	dst[0] = prev
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := cascadeBitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			dst[i] = prev
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(prevTrail)
			dst[i] = prev
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(trail)
			dst[i] = prev
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func decodeGorillaFloat64Into(dst []float64, src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	dst[0] = math.Float64frombits(prev)
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := cascadeBitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			dst[i] = math.Float64frombits(prev)
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(prevTrail)
			dst[i] = math.Float64frombits(prev)
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return ErrCascadeCorrupt
			}
			prev ^= bitsVal << uint(trail)
			dst[i] = math.Float64frombits(prev)
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func validateGorillaStream(src []byte, n int) error {
	if len(src) < 8 || n <= 0 {
		return ErrCascadeCorrupt
	}
	if n == 1 {
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		return nil
	}
	br := cascadeBitReader{src: src[8:]}
	prevLead, prevSig := 255, 0
	for i := 1; i < n; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b0 == 0 {
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return ErrCascadeCorrupt
		}
		if b1 == 0 {
			if prevLead == 255 {
				return ErrCascadeCorrupt
			}
			if _, ok := br.readBits(prevSig); !ok {
				return ErrCascadeCorrupt
			}
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return ErrCascadeCorrupt
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return ErrCascadeCorrupt
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return ErrCascadeCorrupt
			}
			if _, ok := br.readBits(sig); !ok {
				return ErrCascadeCorrupt
			}
			prevLead, prevSig = lead, sig
		}
	}
	if !br.doneZero() {
		return ErrCascadeCorrupt
	}
	return nil
}

func decodeGorillaAt(src []byte, row int) (uint64, bool) {
	if len(src) < 8 || row < 0 {
		return 0, false
	}
	prev := binary.LittleEndian.Uint64(src[0:8])
	if row == 0 {
		return prev, true
	}
	br := cascadeBitReader{src: src[8:]}
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i <= row; i++ {
		b0, ok := br.readBits(1)
		if !ok {
			return 0, false
		}
		if b0 == 0 {
			continue
		}
		b1, ok := br.readBits(1)
		if !ok {
			return 0, false
		}
		if b1 == 0 {
			if prevLead == 255 {
				return 0, false
			}
			bitsVal, ok := br.readBits(prevSig)
			if !ok {
				return 0, false
			}
			prev ^= bitsVal << uint(prevTrail)
		} else {
			leadU, ok := br.readBits(5)
			if !ok {
				return 0, false
			}
			sigMinus1, ok := br.readBits(6)
			if !ok {
				return 0, false
			}
			lead := int(leadU)
			sig := int(sigMinus1) + 1
			if lead+sig > 64 {
				return 0, false
			}
			trail := 64 - lead - sig
			bitsVal, ok := br.readBits(sig)
			if !ok {
				return 0, false
			}
			prev ^= bitsVal << uint(trail)
			prevLead, prevTrail, prevSig = lead, trail, sig
		}
	}
	return prev, true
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

// Keep unused imports silent if none.
