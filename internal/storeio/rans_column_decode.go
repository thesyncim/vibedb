package storeio

import (
	"encoding/binary"
	"hash/crc32"
	"math"
)

// DecodeRANSInto validates and decodes a VRA1 frame into dst[:0], returning the
// extended slice and frame mode. All checks (magic, flags, Castagnoli CRC32C,
// length limits, frequency table sum, initial states, stream bounds, and final
// terminal state == ransL on every lane) fail closed.
//
// When sc is non-nil and dst has capacity >= origLen, decoding performs zero
// heap allocations.
func DecodeRANSInto(dst, frame []byte, maxOrigLen int, sc *RANSScratch) ([]byte, RANSMode, error) {
	if len(frame) < ransMinFrame {
		return dst[:0], RANSModeRaw, ErrRANSCorrupt
	}
	if string(frame[0:4]) != ransMagic {
		return dst[:0], RANSModeRaw, ErrRANSCorrupt
	}
	if frame[5] != 0 {
		return dst[:0], RANSModeRaw, ErrRANSCorrupt
	}
	crcOff := len(frame) - ransCRCSize
	wantCRC := binary.LittleEndian.Uint32(frame[crcOff:])
	if crc32.Checksum(frame[:crcOff], ransCRCTable) != wantCRC {
		return dst[:0], RANSModeRaw, ErrRANSCorrupt
	}

	mode := RANSMode(frame[4])
	origLenU := binary.LittleEndian.Uint32(frame[6:10])
	if (maxOrigLen > 0 && uint64(origLenU) > uint64(maxOrigLen)) || uint64(origLenU) > uint64(math.MaxInt) {
		return dst[:0], mode, ErrRANSInputLimit
	}
	origLen := int(origLenU)
	payload := frame[ransHeaderSize:crcOff]

	if cap(dst) < origLen {
		dst = make([]byte, origLen)
	} else {
		dst = dst[:origLen]
	}

	switch mode {
	case RANSModeRaw:
		if len(payload) != origLen {
			return dst[:0], mode, ErrRANSCorrupt
		}
		copy(dst, payload)
		return dst, mode, nil
	case RANSModeConst:
		if len(payload) != 1 || origLen == 0 {
			return dst[:0], mode, ErrRANSCorrupt
		}
		val := payload[0]
		for i := range dst {
			dst[i] = val
		}
		return dst, mode, nil
	case RANSModeRANS, RANSModeDeltaRANS, RANSModeXorRANS:
		if origLen == 0 {
			return dst[:0], mode, ErrRANSCorrupt
		}
		sc, pooled := acquireRANSScratch(sc)
		defer releaseRANSScratch(sc, pooled)
		if err := decodeRANSStream(dst, payload, sc); err != nil {
			return dst[:0], mode, err
		}
		if mode == RANSModeDeltaRANS {
			acc := dst[0]
			for i := 1; i < len(dst); i++ {
				acc += dst[i]
				dst[i] = acc
			}
		} else if mode == RANSModeXorRANS {
			acc := dst[0]
			for i := 1; i < len(dst); i++ {
				acc ^= dst[i]
				dst[i] = acc
			}
		}
		return dst, mode, nil
	default:
		return dst[:0], mode, ErrRANSCorrupt
	}
}

func decodeRANSStream(dst, payload []byte, sc *RANSScratch) error {
	if len(payload) < 2 {
		return ErrRANSCorrupt
	}
	numSyms := int(binary.LittleEndian.Uint16(payload[0:2]))
	if numSyms < 2 || numSyms > 256 {
		return ErrRANSCorrupt
	}
	off := 2
	needTab := numSyms * 3
	if len(payload)-off < needTab+ransLanes*4+4 {
		return ErrRANSCorrupt
	}

	// Build L1-resident 4096-entry packed decode table while checking table invariants.
	var seen [256]bool
	slot := uint32(0)
	decTab := &sc.decTab
	for range numSyms {
		sym := payload[off]
		freq := uint32(binary.LittleEndian.Uint16(payload[off+1 : off+3]))
		off += 3
		if seen[sym] || freq == 0 || slot+freq > ransScale {
			return ErrRANSCorrupt
		}
		seen[sym] = true
		entry := (uint32(sym) << 24) | freq
		tab := decTab[slot : slot+freq]
		for bias := range tab {
			tab[bias] = entry
			entry += 1 << 12
		}
		slot += freq
	}
	if slot != ransScale {
		return ErrRANSCorrupt
	}

	var s0, s1, s2, s3, s4, s5, s6, s7 uint32
	s0 = binary.LittleEndian.Uint32(payload[off : off+4])
	s1 = binary.LittleEndian.Uint32(payload[off+4 : off+8])
	s2 = binary.LittleEndian.Uint32(payload[off+8 : off+12])
	s3 = binary.LittleEndian.Uint32(payload[off+12 : off+16])
	s4 = binary.LittleEndian.Uint32(payload[off+16 : off+20])
	s5 = binary.LittleEndian.Uint32(payload[off+20 : off+24])
	s6 = binary.LittleEndian.Uint32(payload[off+24 : off+28])
	s7 = binary.LittleEndian.Uint32(payload[off+28 : off+32])
	off += ransLanes * 4

	if s0 < ransL || s1 < ransL || s2 < ransL || s3 < ransL ||
		s4 < ransL || s5 < ransL || s6 < ransL || s7 < ransL {
		return ErrRANSCorrupt
	}

	streamCountU := binary.LittleEndian.Uint32(payload[off : off+4])
	off += 4
	streamBytes64 := uint64(streamCountU) * 2
	if streamBytes64 != uint64(len(payload)-off) {
		return ErrRANSCorrupt
	}
	streamBytes := int(streamBytes64)
	stream := payload[off:]
	pos := 0
	n := len(dst)

	// 8-way interleaved fast loop hides multiply-add and table-load latency.
	// Guarding pos+16 <= streamBytes once per iteration eliminates all 8
	// per-lane bounds checks on the steady-state hot path.
	i := 0
	for ; i+8 <= n && pos+16 <= streamBytes; i += 8 {
		e0 := decTab[s0&ransMask]
		e1 := decTab[s1&ransMask]
		e2 := decTab[s2&ransMask]
		e3 := decTab[s3&ransMask]
		e4 := decTab[s4&ransMask]
		e5 := decTab[s5&ransMask]
		e6 := decTab[s6&ransMask]
		e7 := decTab[s7&ransMask]

		word := uint64(byte(e0>>24)) |
			uint64(byte(e1>>24))<<8 |
			uint64(byte(e2>>24))<<16 |
			uint64(byte(e3>>24))<<24 |
			uint64(byte(e4>>24))<<32 |
			uint64(byte(e5>>24))<<40 |
			uint64(byte(e6>>24))<<48 |
			uint64(byte(e7>>24))<<56
		binary.LittleEndian.PutUint64(dst[i:i+8], word)

		s0 = (e0&0xfff)*(s0>>ransProbBits) + ((e0 >> 12) & 0xfff)
		s1 = (e1&0xfff)*(s1>>ransProbBits) + ((e1 >> 12) & 0xfff)
		s2 = (e2&0xfff)*(s2>>ransProbBits) + ((e2 >> 12) & 0xfff)
		s3 = (e3&0xfff)*(s3>>ransProbBits) + ((e3 >> 12) & 0xfff)
		s4 = (e4&0xfff)*(s4>>ransProbBits) + ((e4 >> 12) & 0xfff)
		s5 = (e5&0xfff)*(s5>>ransProbBits) + ((e5 >> 12) & 0xfff)
		s6 = (e6&0xfff)*(s6>>ransProbBits) + ((e6 >> 12) & 0xfff)
		s7 = (e7&0xfff)*(s7>>ransProbBits) + ((e7 >> 12) & 0xfff)

		// Conditional 8-lane renormalization: predicted not-taken on skewed streams
		// where most states stay >= ransL, avoiding unnecessary loads and serial
		// prefix-sum dependency chains.
		win := stream[pos : pos+16]
		k := 0
		if s0 < ransL {
			s0 = (s0 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s1 < ransL {
			s1 = (s1 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s2 < ransL {
			s2 = (s2 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s3 < ransL {
			s3 = (s3 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s4 < ransL {
			s4 = (s4 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s5 < ransL {
			s5 = (s5 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s6 < ransL {
			s6 = (s6 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		if s7 < ransL {
			s7 = (s7 << 16) | uint32(binary.LittleEndian.Uint16(win[k:]))
			k += 2
		}
		pos += k
	}

	// Bounds-checked tail for the final <= 8 stream words or < 8 symbols.
	states := [ransLanes]uint32{s0, s1, s2, s3, s4, s5, s6, s7}
	for ; i < n; i++ {
		lane := i & (ransLanes - 1)
		x := states[lane]
		e := decTab[x&ransMask]
		dst[i] = byte(e >> 24)
		x = (e&0xfff)*(x>>ransProbBits) + ((e >> 12) & 0xfff)
		if x < ransL {
			if pos+2 > streamBytes {
				return ErrRANSCorrupt
			}
			x = (x << 16) | uint32(binary.LittleEndian.Uint16(stream[pos:]))
			pos += 2
		}
		states[lane] = x
	}
	if pos != streamBytes {
		return ErrRANSCorrupt
	}
	for l := range ransLanes {
		if states[l] != ransL {
			return ErrRANSCorrupt
		}
	}
	return nil
}
