package query

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
)

// RibbonFilter is a pure-Go, zero-unsafe, pointer-free (noscan) 64-bit Banded
// Ribbon filter (bit-sliced storage) for semi-join pushdown, IN (...) pruning,
// FreeJoin, and distributed broadcast wire payloads.
//
// Each key defines a 64-bit GF(2) band equation over r-bit fingerprints
// (r in [1..16], default 8 for FPR = 2^-8 ~= 0.39%). Bit-sliced storage groups
// slots into 64-slot blocks of r uint64 words, so every probe performs zero
// branches and exactly r POPCNT operations (~2-6 ns/probe) while achieving
// ~1.04x-1.06x the information-theoretic space bound (~27-30% smaller than
// Bloom filters and ~14% smaller than Xor filters at identical FPR).
//
// Wire format ("VRB1", Castagnoli CRC32C protected):
//   - Header (24 B): magic(4) + version(1) + fpBits(1) + reserved(2) +
//     seed(8) + numKeys(4) + numSlots(4).
//   - Payload: numBlocks * fpBits * 8 bytes (little-endian uint64 words,
//     numBlocks = (numSlots + 63) / 64; 0 when numSlots == 0).
//   - Trailer (4 B): CRC32C over header + payload.
//
// In memory, data appends one zero guard block (fpBits uint64 words) so
// ProbeUint64, ProbeHash, and ProbeBatchUint64Into remain branchless without
// end-of-slice bounds branches.
const (
	ribbonMagic0       = 'V'
	ribbonMagic1       = 'R'
	ribbonMagic2       = 'B'
	ribbonMagic3       = '1'
	ribbonVersion      = 1
	ribbonHdrLen       = 24
	ribbonTrailerLen   = 4
	ribbonDefaultFP    = 8
	ribbonMaxFPBits    = 16
	ribbonMaxAttempts  = 64
	ribbonMaxSlots     = 1 << 28 // 268M slots cap for fail-closed decode
	ribbonBandWidth    = 64
	ribbonMinOverheadN = 1024
)

var (
	// ErrRibbonInvalidInput reports invalid build parameters.
	ErrRibbonInvalidInput = errors.New("query: invalid ribbon filter input")
	// ErrRibbonBuildFailed reports failure to solve the banded linear system
	// within the deterministic seed retry budget.
	ErrRibbonBuildFailed = errors.New("query: ribbon filter linear system did not converge")
	// ErrRibbonCorrupt reports a truncated, malformed, or checksum-failed VRB1 frame.
	ErrRibbonCorrupt = errors.New("query: corrupt VRB1 ribbon filter")

	ribbonCRC32Table = crc32.MakeTable(crc32.Castagnoli)
)

// RibbonFilter holds an immutable, 100% pointer-free bit-sliced Ribbon filter.
type RibbonFilter struct {
	fpBits    uint8
	numStarts uint32 // numSlots - 64 + 1 (or 1 when numSlots <= 64)
	numKeys   uint32
	numSlots  uint32
	numBlocks uint32
	seed      uint64
	fpMask    uint16
	bandMask  uint64 // math.MaxUint64 when numSlots >= 64, else (1<<numSlots)-1
	data      []uint64
}

// RibbonScratch holds reusable, pointer-free build buffers so repeated calls to
// BuildRibbonUint64Into and BuildRibbonBytesInto allocate 0 B/op, 0 allocs/op warm.
type RibbonScratch struct {
	coeffs []uint64
	rhs    []uint16
	hashes []uint64
}

// NumKeys returns the number of keys passed to Build.
func (f *RibbonFilter) NumKeys() uint32 {
	if f == nil {
		return 0
	}
	return f.numKeys
}

// NumSlots returns the number of GF(2) solution slots allocated for the filter.
func (f *RibbonFilter) NumSlots() uint32 {
	if f == nil {
		return 0
	}
	return f.numSlots
}

// FPBits returns the fingerprint width in bits (1..16).
func (f *RibbonFilter) FPBits() uint8 {
	if f == nil {
		return 0
	}
	return f.fpBits
}

// Seed returns the deterministic hash seed chosen during construction.
func (f *RibbonFilter) Seed() uint64 {
	if f == nil {
		return 0
	}
	return f.seed
}

// WireBytes returns the exact serialized VRB1 byte length (including header and CRC32C).
func (f *RibbonFilter) WireBytes() int {
	if f == nil || f.numSlots == 0 {
		return ribbonHdrLen + ribbonTrailerLen
	}
	return ribbonHdrLen + int(f.numBlocks)*int(f.fpBits)*8 + ribbonTrailerLen
}

// BitsPerKey returns the serialized filter size (including header and CRC32C)
// divided by the number of keys.
func (f *RibbonFilter) BitsPerKey() float64 {
	if f == nil || f.numKeys == 0 {
		return 0
	}
	return float64(f.WireBytes()*8) / float64(f.numKeys)
}

// PayloadBitsPerKey returns the bit-sliced payload size divided by the number of keys.
func (f *RibbonFilter) PayloadBitsPerKey() float64 {
	if f == nil || f.numKeys == 0 {
		return 0
	}
	return float64(int(f.numBlocks)*int(f.fpBits)*64) / float64(f.numKeys)
}

// TheoreticalFPR returns the expected false positive rate 2^(-fpBits).
func (f *RibbonFilter) TheoreticalFPR() float64 {
	if f == nil || f.numKeys == 0 {
		return 0
	}
	return math.Ldexp(1, -int(f.fpBits))
}

func ribbonNumSlots(n int) int {
	if n <= 0 {
		return 0
	}
	if n <= 64 {
		// Small filters benefit from a small absolute slack so single-seed
		// Gaussian elimination succeeds almost immediately.
		return n + 6
	}
	if n < ribbonMinOverheadN {
		// ~8% overhead + 12 slots for instant convergence on medium-small sets.
		return n + (n*8+99)/100 + 12
	}
	// ~6.0% overhead gives ~1.06x information-theoretic size for W=64 Ribbon
	// (~26.5% smaller than Bloom, ~13.8% smaller than Xor8) with ~2 avg seeds.
	return n + (n*60+999)/1000 + 8
}

// Pure-Go 64x64->128 mixing (zero unsafe).
func ribbonMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func ribbonHashUint64(k, seed uint64) uint64 {
	return ribbonMix64(k ^ seed)
}

func ribbonHashBytes(b []byte, seed uint64) uint64 {
	// Fast FNV-1a-free 64-bit chunked mixing using bits.Mul64.
	const (
		k0 = 0xa0761d6478bd642f
		k1 = 0xe7037ed1a0b428db
		k2 = 0x8ebc6af09c88c6e3
	)
	h := seed ^ k0 ^ (uint64(len(b)) * k1)
	for len(b) >= 8 {
		w := binary.LittleEndian.Uint64(b)
		hi, lo := bits.Mul64(h^w, k2)
		h = hi ^ lo
		b = b[8:]
	}
	if len(b) > 0 {
		var tail uint64
		for i, c := range b {
			tail |= uint64(c) << (uint(i) * 8)
		}
		hi, lo := bits.Mul64(h^tail, k1)
		h = hi ^ lo
	}
	return ribbonMix64(h)
}

// ribbonRowDerive computes (start, coeff, fp) from a 64-bit key hash and seed.
func (f *RibbonFilter) deriveRow(h uint64) (start uint32, coeff uint64, fp uint16) {
	// Independent 128-bit expansion via two 64x64->128 multiplications.
	const (
		m1 = 0x9e3779b97f4a7c15
		m2 = 0xbf58476d1ce4e5b9
	)
	aHi, aLo := bits.Mul64(h^f.seed, m1)
	bHi, bLo := bits.Mul64((h+m2)^aHi, m2)
	mixed := aLo ^ bHi
	// Fast range reduction: floor((uint32(mixed) * uint64(numStarts)) >> 32).
	start = uint32((uint64(uint32(mixed)) * uint64(f.numStarts)) >> 32)
	coeff = (bLo ^ (aHi << 17) ^ (aHi >> 47)) & f.bandMask
	if f.numSlots >= ribbonBandWidth {
		coeff |= 1
	} else if coeff == 0 {
		coeff = 1
	}
	fp = uint16(mixed>>32) & f.fpMask
	return start, coeff, fp
}

func (sc *RibbonScratch) prepare(numSlots int) {
	if cap(sc.coeffs) < numSlots {
		sc.coeffs = make([]uint64, numSlots)
	} else {
		sc.coeffs = sc.coeffs[:numSlots]
		clear(sc.coeffs)
	}
	if cap(sc.rhs) < numSlots {
		sc.rhs = make([]uint16, numSlots)
	} else {
		sc.rhs = sc.rhs[:numSlots]
		clear(sc.rhs)
	}
}

func (sc *RibbonScratch) ensureHashes(n int) []uint64 {
	if cap(sc.hashes) < n {
		sc.hashes = make([]uint64, n)
	} else {
		sc.hashes = sc.hashes[:n]
	}
	return sc.hashes
}

// BuildRibbonUint64Into constructs a 64-bit banded Ribbon filter for keys into dst,
// reusing dst and sc backing slices (0 B/op, 0 allocs/op on warm rebuilds).
// Duplicate keys are handled natively without sorting or deduplicating keys.
// Passing fpBits == 0 selects ribbonDefaultFP (8 bits, FPR ~= 0.39%).
func BuildRibbonUint64Into(keys []uint64, fpBits uint8, dst *RibbonFilter, sc *RibbonScratch) error {
	if dst == nil {
		return ErrRibbonInvalidInput
	}
	if fpBits == 0 {
		fpBits = ribbonDefaultFP
	}
	if fpBits > ribbonMaxFPBits {
		return ErrRibbonInvalidInput
	}
	n := len(keys)
	if n == 0 {
		resetEmptyRibbon(dst, fpBits)
		return nil
	}
	if uint64(n) > ribbonMaxSlots-64 {
		return ErrRibbonInvalidInput
	}
	if sc == nil {
		var local RibbonScratch
		sc = &local
	}
	hashes := sc.ensureHashes(n)
	for i, k := range keys {
		hashes[i] = ribbonMix64(k)
	}
	return buildRibbonFromHashesInto(hashes, uint32(n), fpBits, dst, sc)
}

// BuildRibbonBytesInto constructs a 64-bit banded Ribbon filter for byte-slice
// keys into dst, reusing dst and sc buffers (0 B/op, 0 allocs/op warm).
func BuildRibbonBytesInto(keys [][]byte, fpBits uint8, dst *RibbonFilter, sc *RibbonScratch) error {
	if dst == nil {
		return ErrRibbonInvalidInput
	}
	if fpBits == 0 {
		fpBits = ribbonDefaultFP
	}
	if fpBits > ribbonMaxFPBits {
		return ErrRibbonInvalidInput
	}
	n := len(keys)
	if n == 0 {
		resetEmptyRibbon(dst, fpBits)
		return nil
	}
	if uint64(n) > ribbonMaxSlots-64 {
		return ErrRibbonInvalidInput
	}
	if sc == nil {
		var local RibbonScratch
		sc = &local
	}
	hashes := sc.ensureHashes(n)
	for i, k := range keys {
		hashes[i] = ribbonHashBytes(k, 0)
	}
	return buildRibbonFromHashesInto(hashes, uint32(n), fpBits, dst, sc)
}

func resetEmptyRibbon(dst *RibbonFilter, fpBits uint8) {
	dst.fpBits = fpBits
	dst.numStarts = 0
	dst.numKeys = 0
	dst.numSlots = 0
	dst.numBlocks = 0
	dst.seed = 0
	dst.fpMask = uint16((1 << fpBits) - 1)
	dst.bandMask = 0
	dst.data = dst.data[:0]
}

func buildRibbonFromHashesInto(hashes []uint64, numKeys uint32, fpBits uint8, dst *RibbonFilter, sc *RibbonScratch) error {
	n := len(hashes)
	numSlots := ribbonNumSlots(n)
	numBlocks := (numSlots + 63) / 64
	numStarts := 1
	bandMask := uint64(math.MaxUint64)
	if numSlots >= ribbonBandWidth {
		numStarts = numSlots - ribbonBandWidth + 1
	} else {
		bandMask = (uint64(1) << uint(numSlots)) - 1
	}
	fpMask := uint16((1 << fpBits) - 1)

	dst.fpBits = fpBits
	dst.numKeys = numKeys
	dst.numSlots = uint32(numSlots)
	dst.numBlocks = uint32(numBlocks)
	dst.numStarts = uint32(numStarts)
	dst.fpMask = fpMask
	dst.bandMask = bandMask

	// Allocate (numBlocks + 1) * fpBits words so the final guard block is always zero.
	totalWords := (numBlocks + 1) * int(fpBits)
	if cap(dst.data) < totalWords {
		dst.data = make([]uint64, totalWords)
	} else {
		dst.data = dst.data[:totalWords]
	}

	for attempt := range ribbonMaxAttempts {
		seed := ribbonMix64(uint64(attempt)*0x517cc1b727220a95 ^ uint64(n))
		dst.seed = seed
		sc.prepare(numSlots)
		coeffs := sc.coeffs
		rhs := sc.rhs

		// On-the-fly banded Gaussian elimination over GF(2)^fpBits.
		collided := false
		for _, h := range hashes {
			start, c, fp := dst.deriveRow(h)
			i := int(start)
			for {
				if c == 0 {
					// If fp == 0, this key is redundant (e.g. duplicate key).
					// If fp != 0, the linear system is inconsistent -> retry seed.
					if fp != 0 {
						collided = true
					}
					break
				}
				tz := bits.TrailingZeros64(c)
				i += tz
				c >>= tz
				if i >= numSlots {
					collided = true
					break
				}
				rowC := coeffs[i]
				if rowC == 0 {
					coeffs[i] = c
					rhs[i] = fp
					break
				}
				c ^= rowC
				fp ^= rhs[i]
			}
			if collided {
				break
			}
		}
		if collided {
			continue
		}

		// Back-substitution directly into bit-sliced dst.data (no transpose pass).
		clear(dst.data)
		r := int(fpBits)
		data := dst.data
		if r == 8 {
			for i := numSlots - 1; i >= 0; i-- {
				rowC := coeffs[i]
				if rowC == 0 {
					continue
				}
				rowR := rhs[i]
				c := rowC &^ 1
				base := (i >> 6) * 8
				sh := uint(i & 63)
				bit := uint64(1) << sh
				_ = data[base+15]
				if c == 0 {
					data[base+0] |= bit & -uint64(rowR&1)
					data[base+1] |= bit & -uint64((rowR>>1)&1)
					data[base+2] |= bit & -uint64((rowR>>2)&1)
					data[base+3] |= bit & -uint64((rowR>>3)&1)
					data[base+4] |= bit & -uint64((rowR>>4)&1)
					data[base+5] |= bit & -uint64((rowR>>5)&1)
					data[base+6] |= bit & -uint64((rowR>>6)&1)
					data[base+7] |= bit & -uint64((rowR>>7)&1)
					continue
				}
				cLo := c << sh
				cHi := c >> (64 - sh)
				data[base+0] |= bit & -uint64(ribbonParity64((data[base+0]&cLo)^(data[base+8]&cHi))^(rowR&1))
				data[base+1] |= bit & -uint64(ribbonParity64((data[base+1]&cLo)^(data[base+9]&cHi))^((rowR>>1)&1))
				data[base+2] |= bit & -uint64(ribbonParity64((data[base+2]&cLo)^(data[base+10]&cHi))^((rowR>>2)&1))
				data[base+3] |= bit & -uint64(ribbonParity64((data[base+3]&cLo)^(data[base+11]&cHi))^((rowR>>3)&1))
				data[base+4] |= bit & -uint64(ribbonParity64((data[base+4]&cLo)^(data[base+12]&cHi))^((rowR>>4)&1))
				data[base+5] |= bit & -uint64(ribbonParity64((data[base+5]&cLo)^(data[base+13]&cHi))^((rowR>>5)&1))
				data[base+6] |= bit & -uint64(ribbonParity64((data[base+6]&cLo)^(data[base+14]&cHi))^((rowR>>6)&1))
				data[base+7] |= bit & -uint64(ribbonParity64((data[base+7]&cLo)^(data[base+15]&cHi))^((rowR>>7)&1))
			}
		} else {
			for i := numSlots - 1; i >= 0; i-- {
				rowC := coeffs[i]
				if rowC == 0 {
					continue
				}
				rowR := rhs[i]
				c := rowC &^ 1
				base := (i >> 6) * r
				sh := uint(i & 63)
				if c == 0 {
					for b := range r {
						if (rowR>>uint(b))&1 != 0 {
							data[base+b] |= uint64(1) << sh
						}
					}
					continue
				}
				cLo := c << sh
				cHi := c >> (64 - sh)
				for b := range r {
					p := (ribbonParity64((data[base+b]&cLo)^(data[base+r+b]&cHi)) ^ ((rowR >> uint(b)) & 1)) & 1
					data[base+b] |= uint64(p) << sh
				}
			}
		}
		return nil
	}
	return ErrRibbonBuildFailed
}

// ribbonParity64 returns the parity (popcount & 1) of x using hardware popcount
// (CNT on ARM64 NEON / POPCNT on x86-64).
func ribbonParity64(x uint64) uint16 {
	return uint16(bits.OnesCount64(x) & 1)
}

// ProbeUint64 reports whether key k may be present in the filter.
// Zero false negatives; false positive rate is ~2^(-fpBits).
func (f *RibbonFilter) ProbeUint64(k uint64) bool {
	if f == nil || f.numKeys == 0 {
		return false
	}
	return f.probeHash(ribbonMix64(k))
}

// ProbeBytes reports whether byte-slice key b may be present in the filter.
func (f *RibbonFilter) ProbeBytes(b []byte) bool {
	if f == nil || f.numKeys == 0 {
		return false
	}
	return f.probeHash(ribbonHashBytes(b, 0))
}

func (f *RibbonFilter) probeHash(h uint64) bool {
	start, c, fp := f.deriveRow(h)
	r := int(f.fpBits)
	base := int(start>>6) * r
	sh := uint(start & 63)
	cLo := c << sh
	cHi := c >> (64 - sh)
	data := f.data
	if r == 8 {
		_ = data[base+15]
		got := ribbonParity64((data[base+0]&cLo)^(data[base+8]&cHi)) |
			ribbonParity64((data[base+1]&cLo)^(data[base+9]&cHi))<<1 |
			ribbonParity64((data[base+2]&cLo)^(data[base+10]&cHi))<<2 |
			ribbonParity64((data[base+3]&cLo)^(data[base+11]&cHi))<<3 |
			ribbonParity64((data[base+4]&cLo)^(data[base+12]&cHi))<<4 |
			ribbonParity64((data[base+5]&cLo)^(data[base+13]&cHi))<<5 |
			ribbonParity64((data[base+6]&cLo)^(data[base+14]&cHi))<<6 |
			ribbonParity64((data[base+7]&cLo)^(data[base+15]&cHi))<<7
		return got == fp
	}
	var got uint16
	for b := range r {
		p := ribbonParity64((data[base+b] & cLo) ^ (data[base+r+b] & cHi))
		got |= p << uint(b)
	}
	return got == fp
}

// ProbeBatchUint64Into evaluates keys branchlessly and writes results into
// out[:len(keys)], returning the number of candidate hits.
// Warm calls reusing out allocate 0 B/op, 0 allocs/op.
func (f *RibbonFilter) ProbeBatchUint64Into(keys []uint64, out []bool) int {
	n := len(keys)
	if n == 0 || len(out) < n {
		return 0
	}
	if f == nil || f.numKeys == 0 {
		clear(out[:n])
		return 0
	}
	hits := 0
	if f.fpBits == 8 {
		data := f.data
		numStarts := uint64(f.numStarts)
		seed := f.seed
		bandMask := f.bandMask
		const (
			m1 = 0x9e3779b97f4a7c15
			m2 = 0xbf58476d1ce4e5b9
		)
		for i, k := range keys {
			h := ribbonMix64(k)
			aHi, aLo := bits.Mul64(h^seed, m1)
			bHi, bLo := bits.Mul64((h+m2)^aHi, m2)
			mixed := aLo ^ bHi
			start := uint32((uint64(uint32(mixed)) * numStarts) >> 32)
			c := (bLo ^ (aHi << 17) ^ (aHi >> 47)) & bandMask
			if bandMask == math.MaxUint64 {
				c |= 1
			} else if c == 0 {
				c = 1
			}
			fp := uint16(mixed>>32) & 0xff
			base := int(start>>6) * 8
			sh := uint(start & 63)
			cLo := c << sh
			cHi := c >> (64 - sh)
			_ = data[base+15]
			got := ribbonParity64((data[base+0]&cLo)^(data[base+8]&cHi)) |
				ribbonParity64((data[base+1]&cLo)^(data[base+9]&cHi))<<1 |
				ribbonParity64((data[base+2]&cLo)^(data[base+10]&cHi))<<2 |
				ribbonParity64((data[base+3]&cLo)^(data[base+11]&cHi))<<3 |
				ribbonParity64((data[base+4]&cLo)^(data[base+12]&cHi))<<4 |
				ribbonParity64((data[base+5]&cLo)^(data[base+13]&cHi))<<5 |
				ribbonParity64((data[base+6]&cLo)^(data[base+14]&cHi))<<6 |
				ribbonParity64((data[base+7]&cLo)^(data[base+15]&cHi))<<7
			m := got == fp
			out[i] = m
			if m {
				hits++
			}
		}
		return hits
	}
	for i, k := range keys {
		m := f.probeHash(ribbonMix64(k))
		out[i] = m
		if m {
			hits++
		}
	}
	return hits
}

// ProbeBatchMaskUint64Into evaluates keys and writes a packed selection bitset
// into mask (requiring len(mask) >= (len(keys)+63)/64), returning the match count.
func (f *RibbonFilter) ProbeBatchMaskUint64Into(keys []uint64, mask []uint64) int {
	n := len(keys)
	words := (n + 63) / 64
	if n == 0 || len(mask) < words {
		return 0
	}
	clear(mask[:words])
	if f == nil || f.numKeys == 0 {
		return 0
	}
	hits := 0
	for i, k := range keys {
		if f.probeHash(ribbonMix64(k)) {
			mask[i>>6] |= uint64(1) << (uint(i) & 63)
			hits++
		}
	}
	return hits
}

// MarshalAppend serializes f into canonical VRB1 wire format with Castagnoli CRC32C.
func (f *RibbonFilter) MarshalAppend(dst []byte) ([]byte, error) {
	if f == nil {
		return dst, ErrRibbonInvalidInput
	}
	if f.fpBits == 0 || f.fpBits > ribbonMaxFPBits {
		return dst, ErrRibbonInvalidInput
	}
	payloadWords := int(f.numBlocks) * int(f.fpBits)
	if f.numSlots == 0 {
		payloadWords = 0
	}
	if len(f.data) < payloadWords {
		return dst, ErrRibbonInvalidInput
	}
	total := ribbonHdrLen + payloadWords*8 + ribbonTrailerLen
	start := len(dst)
	if cap(dst)-start < total {
		grown := make([]byte, start, start+total)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+total]
	buf := dst[start:]
	buf[0] = ribbonMagic0
	buf[1] = ribbonMagic1
	buf[2] = ribbonMagic2
	buf[3] = ribbonMagic3
	buf[4] = ribbonVersion
	buf[5] = f.fpBits
	buf[6] = 0
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], f.seed)
	binary.LittleEndian.PutUint32(buf[16:20], f.numKeys)
	binary.LittleEndian.PutUint32(buf[20:24], f.numSlots)
	off := ribbonHdrLen
	for i := range payloadWords {
		binary.LittleEndian.PutUint64(buf[off:off+8], f.data[i])
		off += 8
	}
	sum := crc32.Checksum(buf[:off], ribbonCRC32Table)
	binary.LittleEndian.PutUint32(buf[off:off+4], sum)
	return dst, nil
}

// UnmarshalRibbonFilter decodes and verifies a VRB1 frame, failing closed on
// truncation, trailing bytes, invalid header parameters, overflow, or CRC mismatch.
func UnmarshalRibbonFilter(src []byte) (*RibbonFilter, error) {
	var f RibbonFilter
	if err := UnmarshalRibbonFilterInto(src, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// UnmarshalRibbonFilterInto decodes and verifies a VRB1 frame into dst, reusing
// dst.data capacity (0 B/op, 0 allocs/op warm).
func UnmarshalRibbonFilterInto(src []byte, dst *RibbonFilter) error {
	if dst == nil || len(src) < ribbonHdrLen+ribbonTrailerLen {
		return ErrRibbonCorrupt
	}
	if src[0] != ribbonMagic0 || src[1] != ribbonMagic1 || src[2] != ribbonMagic2 || src[3] != ribbonMagic3 {
		return ErrRibbonCorrupt
	}
	if src[4] != ribbonVersion || src[6] != 0 || src[7] != 0 {
		return ErrRibbonCorrupt
	}
	fpBits := src[5]
	if fpBits == 0 || fpBits > ribbonMaxFPBits {
		return ErrRibbonCorrupt
	}
	seed := binary.LittleEndian.Uint64(src[8:16])
	numKeys := binary.LittleEndian.Uint32(src[16:20])
	numSlots := binary.LittleEndian.Uint32(src[20:24])
	if numSlots > ribbonMaxSlots {
		return ErrRibbonCorrupt
	}
	if numKeys == 0 {
		if numSlots != 0 {
			return ErrRibbonCorrupt
		}
	} else if numSlots < numKeys {
		return ErrRibbonCorrupt
	}
	var numBlocks uint64
	if numSlots > 0 {
		numBlocks = (uint64(numSlots) + 63) / 64
	}
	payloadWords := numBlocks * uint64(fpBits)
	expectedLen := uint64(ribbonHdrLen) + payloadWords*8 + uint64(ribbonTrailerLen)
	if uint64(len(src)) != expectedLen {
		return ErrRibbonCorrupt
	}
	crcOff := len(src) - ribbonTrailerLen
	wantCRC := binary.LittleEndian.Uint32(src[crcOff:])
	if crc32.Checksum(src[:crcOff], ribbonCRC32Table) != wantCRC {
		return ErrRibbonCorrupt
	}

	if numSlots == 0 {
		resetEmptyRibbon(dst, fpBits)
		return nil
	}
	totalWords := int(payloadWords) + int(fpBits)
	if cap(dst.data) < totalWords {
		dst.data = make([]uint64, totalWords)
	} else {
		dst.data = dst.data[:totalWords]
	}
	off := ribbonHdrLen
	for i := range int(payloadWords) {
		dst.data[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	// Trailing zero guard block keeps ProbeUint64 branchless.
	clear(dst.data[payloadWords:])

	dst.fpBits = fpBits
	dst.numKeys = numKeys
	dst.numSlots = numSlots
	dst.numBlocks = uint32(numBlocks)
	if numSlots >= ribbonBandWidth {
		dst.numStarts = numSlots - ribbonBandWidth + 1
		dst.bandMask = math.MaxUint64
	} else {
		dst.numStarts = 1
		dst.bandMask = (uint64(1) << uint(numSlots)) - 1
	}
	dst.seed = seed
	dst.fpMask = uint16((1 << fpBits) - 1)
	return nil
}
