package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
)

// BWV1Op selects a predicate evaluated directly over MSB-first ByteSlice banks.
type BWV1Op uint8

const (
	BWV1OpEq BWV1Op = iota
	BWV1OpGT
	BWV1OpGE
	BWV1OpLT
	BWV1OpLE
	BWV1OpBetween
)

const (
	bwv1Magic             = "BWV1"
	bwv1Version      byte = 1
	bwv1HeaderBytes       = 32
	bwv1TrailerBytes      = 4
	bwv1FlagSigned        = 1 << 0
	bwv1KnownFlags        = bwv1FlagSigned
	bwv1MaxCount          = uint64(math.MaxUint32)
)

var (
	bwv1CRC32CTable = crc32c.Table

	ErrBWV1Corrupt = errors.New("storeio: corrupt BWV1 column")
	ErrBWV1Op      = errors.New("storeio: invalid BWV1 predicate op")
)

// BWV1Column is an immutable MSB-first ByteSlice / BitWeaving-V column view.
// All banks are contiguous pointer-free byte slices (zero unsafe, zero GC scan).
// Signed int64 columns are stored with the sign bit flipped so signed order
// equals unsigned lexicographical byte order across banks 0..7.
// Leading constant byte banks shared by all rows [0..firstDiff-1] are elided
// from storage and skipped during every scan.
type BWV1Column struct {
	count     int
	signed    bool
	firstDiff int // 0..7; if all values equal (constant column), firstDiff == 8.
	minKey    uint64
	maxKey    uint64
	banks     [8][]byte
}

// Count returns the number of rows in the column.
func (c *BWV1Column) Count() int { return c.count }

// Signed reports whether the column encodes signed int64 values.
func (c *BWV1Column) Signed() bool { return c.signed }

// FirstDiffBank returns the index of the first non-constant MSB byte bank
// (0..7), or 8 when all values in a non-empty column are identical.
func (c *BWV1Column) FirstDiffBank() int { return c.firstDiff }

// StoredBanks returns the number of materialized byte banks (0..8).
func (c *BWV1Column) StoredBanks() int {
	if c.count == 0 || c.firstDiff >= 8 {
		return 0
	}
	return 8 - c.firstDiff
}

// DataBytes returns the total payload bytes stored across non-constant banks.
func (c *BWV1Column) DataBytes() int { return c.count * c.StoredBanks() }

// MinMaxKeys returns the order-preserving unsigned min and max keys.
func (c *BWV1Column) MinMaxKeys() (minKey, maxKey uint64) { return c.minKey, c.maxKey }

// EncodeBWV1Int64 encodes vals as a signed BWV1 column into dst (reusing dst
// when cap is sufficient) and returns the serialized bytes with CRC32C trailer.
func EncodeBWV1Int64(dst []byte, vals []int64) ([]byte, error) {
	if uint64(len(vals)) > bwv1MaxCount {
		return nil, ErrBWV1Corrupt
	}
	n := len(vals)
	if n == 0 {
		return finalizeBWV1(dst, 0, true, 0, 0, 0), nil
	}
	minKey := uint64(vals[0]) ^ (1 << 63)
	maxKey := minKey
	for _, v := range vals[1:] {
		k := uint64(v) ^ (1 << 63)
		if k < minKey {
			minKey = k
		}
		if k > maxKey {
			maxKey = k
		}
	}
	firstDiff := bwv1FirstDiffBank(minKey, maxKey)
	stored := 8 - firstDiff
	out := finalizeBWV1(dst, n, true, firstDiff, minKey, maxKey)
	if stored > 0 {
		body := out[bwv1HeaderBytes : bwv1HeaderBytes+n*stored]
		var banks [8][]byte
		for b := firstDiff; b < 8; b++ {
			off := (b - firstDiff) * n
			banks[b] = body[off : off+n]
		}
		for i, v := range vals {
			k := uint64(v) ^ (1 << 63)
			for b := firstDiff; b < 8; b++ {
				banks[b][i] = byte(k >> uint((7-b)*8))
			}
		}
	}
	crc := crc32.Checksum(out[:len(out)-bwv1TrailerBytes], bwv1CRC32CTable)
	binary.LittleEndian.PutUint32(out[len(out)-bwv1TrailerBytes:], crc)
	return out, nil
}

// EncodeBWV1Uint64 encodes vals as an unsigned BWV1 column into dst and returns
// the serialized bytes with CRC32C trailer.
func EncodeBWV1Uint64(dst []byte, vals []uint64) ([]byte, error) {
	if uint64(len(vals)) > bwv1MaxCount {
		return nil, ErrBWV1Corrupt
	}
	n := len(vals)
	if n == 0 {
		return finalizeBWV1(dst, 0, false, 0, 0, 0), nil
	}
	minKey := vals[0]
	maxKey := vals[0]
	for _, k := range vals[1:] {
		if k < minKey {
			minKey = k
		}
		if k > maxKey {
			maxKey = k
		}
	}
	firstDiff := bwv1FirstDiffBank(minKey, maxKey)
	stored := 8 - firstDiff
	out := finalizeBWV1(dst, n, false, firstDiff, minKey, maxKey)
	if stored > 0 {
		body := out[bwv1HeaderBytes : bwv1HeaderBytes+n*stored]
		var banks [8][]byte
		for b := firstDiff; b < 8; b++ {
			off := (b - firstDiff) * n
			banks[b] = body[off : off+n]
		}
		for i, k := range vals {
			for b := firstDiff; b < 8; b++ {
				banks[b][i] = byte(k >> uint((7-b)*8))
			}
		}
	}
	crc := crc32.Checksum(out[:len(out)-bwv1TrailerBytes], bwv1CRC32CTable)
	binary.LittleEndian.PutUint32(out[len(out)-bwv1TrailerBytes:], crc)
	return out, nil
}

func finalizeBWV1(dst []byte, n int, signed bool, firstDiff int, minKey, maxKey uint64) []byte {
	stored := 0
	if n > 0 && firstDiff < 8 {
		stored = 8 - firstDiff
	}
	total := bwv1HeaderBytes + n*stored + bwv1TrailerBytes
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	copy(dst[0:4], bwv1Magic)
	dst[4] = bwv1Version
	flags := byte(0)
	if signed {
		flags |= bwv1FlagSigned
	}
	dst[5] = flags
	dst[6] = byte(firstDiff)
	dst[7] = 0
	binary.LittleEndian.PutUint32(dst[8:12], uint32(n))
	binary.LittleEndian.PutUint64(dst[12:20], minKey)
	binary.LittleEndian.PutUint64(dst[20:28], maxKey)
	binary.LittleEndian.PutUint32(dst[28:32], 0)
	if n == 0 {
		crc := crc32.Checksum(dst[:len(dst)-bwv1TrailerBytes], bwv1CRC32CTable)
		binary.LittleEndian.PutUint32(dst[len(dst)-bwv1TrailerBytes:], crc)
	}
	return dst
}

func bwv1FirstDiffBank(minKey, maxKey uint64) int {
	diff := minKey ^ maxKey
	for b := 0; b < 8; b++ {
		if byte(diff>>uint((7-b)*8)) != 0 {
			return b
		}
	}
	return 8
}

// OpenBWV1View validates CRC32C and header invariants fail-closed and returns a
// zero-copy, zero-allocation view over data.
func OpenBWV1View(data []byte) (BWV1Column, error) {
	if len(data) < bwv1HeaderBytes+bwv1TrailerBytes {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	if string(data[0:4]) != bwv1Magic || data[4] != bwv1Version {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	flags := data[5]
	if flags&^bwv1KnownFlags != 0 || data[7] != 0 {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	if binary.LittleEndian.Uint32(data[28:32]) != 0 {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	firstDiff := int(data[6])
	count := uint64(binary.LittleEndian.Uint32(data[8:12]))
	minKey := binary.LittleEndian.Uint64(data[12:20])
	maxKey := binary.LittleEndian.Uint64(data[20:28])
	if minKey > maxKey {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	if count == 0 {
		if firstDiff != 0 || minKey != 0 || maxKey != 0 {
			return BWV1Column{}, ErrBWV1Corrupt
		}
	} else {
		if firstDiff > 8 || firstDiff != bwv1FirstDiffBank(minKey, maxKey) {
			return BWV1Column{}, ErrBWV1Corrupt
		}
	}
	stored := uint64(0)
	if count > 0 && firstDiff < 8 {
		stored = uint64(8 - firstDiff)
	}
	bodyBytes := count * stored
	wantLen := uint64(bwv1HeaderBytes) + bodyBytes + uint64(bwv1TrailerBytes)
	if uint64(len(data)) != wantLen {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-bwv1TrailerBytes:])
	gotCRC := crc32.Checksum(data[:len(data)-bwv1TrailerBytes], bwv1CRC32CTable)
	if gotCRC != wantCRC {
		return BWV1Column{}, ErrBWV1Corrupt
	}
	col := BWV1Column{
		count:     int(count),
		signed:    flags&bwv1FlagSigned != 0,
		firstDiff: firstDiff,
		minKey:    minKey,
		maxKey:    maxKey,
	}
	if stored > 0 {
		body := data[bwv1HeaderBytes : bwv1HeaderBytes+int(bodyBytes)]
		n := int(count)
		for b := firstDiff; b < 8; b++ {
			off := (b - firstDiff) * n
			col.banks[b] = body[off : off+n]
		}
	}
	return col, nil
}

// DecodeInt64At returns the signed int64 value at row i.
func (c *BWV1Column) DecodeInt64At(i int) int64 {
	return int64(c.decodeKeyAt(i) ^ (1 << 63))
}

// DecodeUint64At returns the unsigned uint64 value at row i.
func (c *BWV1Column) DecodeUint64At(i int) uint64 {
	return c.decodeKeyAt(i)
}

func (c *BWV1Column) decodeKeyAt(i int) uint64 {
	k := c.minKey
	if c.firstDiff >= 8 {
		return k
	}
	for b := c.firstDiff; b < 8; b++ {
		shift := uint((7 - b) * 8)
		k = (k &^ (uint64(0xff) << shift)) | (uint64(c.banks[b][i]) << shift)
	}
	return k
}

func (c *BWV1Column) keyOfInt64(v int64) uint64 { return uint64(v) ^ (1 << 63) }

// unpackTargetBytes expands a uint64 key into MSB-first bytes.
func bwv1KeyBytes(k uint64) [8]byte {
	return [8]byte{
		byte(k >> 56), byte(k >> 48), byte(k >> 40), byte(k >> 32),
		byte(k >> 24), byte(k >> 16), byte(k >> 8), byte(k),
	}
}

// zoneCheck classifies a predicate purely from [minKey, maxKey]:
// return -1 = none match, 1 = all match, 0 = must scan banks.
func (c *BWV1Column) zoneCheck(op BWV1Op, lo, hi uint64) int {
	if c.count == 0 {
		return -1
	}
	switch op {
	case BWV1OpEq:
		if lo < c.minKey || lo > c.maxKey {
			return -1
		}
		if c.minKey == c.maxKey {
			return 1
		}
	case BWV1OpGT:
		if c.maxKey <= lo {
			return -1
		}
		if c.minKey > lo {
			return 1
		}
	case BWV1OpGE:
		if c.maxKey < lo {
			return -1
		}
		if c.minKey >= lo {
			return 1
		}
	case BWV1OpLT:
		if c.minKey >= lo {
			return -1
		}
		if c.maxKey < lo {
			return 1
		}
	case BWV1OpLE:
		if c.minKey > lo {
			return -1
		}
		if c.maxKey <= lo {
			return 1
		}
	case BWV1OpBetween:
		if lo > hi || c.maxKey < lo || c.minKey > hi {
			return -1
		}
		if c.minKey >= lo && c.maxKey <= hi {
			return 1
		}
	}
	return 0
}

// CountInt64 returns (matchCount, bytesRead) for a signed int64 predicate.
// bytesRead reports exact bank bytes touched after zone-map pruning and SIMD
// MSB-first early stopping. Zero allocations.
func (c *BWV1Column) CountInt64(op BWV1Op, lo, hi int64) (matches int, bytesRead int) {
	return c.countKeys(op, c.keyOfInt64(lo), c.keyOfInt64(hi))
}

// CountUint64 returns (matchCount, bytesRead) for an unsigned uint64 predicate.
// Zero allocations.
func (c *BWV1Column) CountUint64(op BWV1Op, lo, hi uint64) (matches int, bytesRead int) {
	return c.countKeys(op, lo, hi)
}

func (c *BWV1Column) countKeys(op BWV1Op, lo, hi uint64) (matches int, bytesRead int) {
	switch c.zoneCheck(op, lo, hi) {
	case -1:
		return 0, 0
	case 1:
		return c.count, 0
	}
	if op == BWV1OpBetween {
		if lo < c.minKey {
			lo = c.minKey
		}
		if hi > c.maxKey {
			hi = c.maxKey
		}
	}
	loB := bwv1KeyBytes(lo)
	hiB := bwv1KeyBytes(hi)
	return bwv1CountDispatch(&c.banks, c.firstDiff, c.count, op, loB, hiB)
}

// FilterInt64Into appends matching row indices in strict ascending order into
// dst[:0] and returns (dst, bytesRead). Zero allocations warm when cap(dst) >= matches.
func (c *BWV1Column) FilterInt64Into(dst []uint32, op BWV1Op, lo, hi int64) ([]uint32, int) {
	return c.filterKeysInto(dst, op, c.keyOfInt64(lo), c.keyOfInt64(hi))
}

// FilterUint64Into appends matching row indices in strict ascending order into
// dst[:0] and returns (dst, bytesRead). Zero allocations warm when cap(dst) >= matches.
func (c *BWV1Column) FilterUint64Into(dst []uint32, op BWV1Op, lo, hi uint64) ([]uint32, int) {
	return c.filterKeysInto(dst, op, lo, hi)
}

func (c *BWV1Column) filterKeysInto(dst []uint32, op BWV1Op, lo, hi uint64) ([]uint32, int) {
	dst = dst[:0]
	switch c.zoneCheck(op, lo, hi) {
	case -1:
		return dst, 0
	case 1:
		if cap(dst) < c.count {
			dst = make([]uint32, c.count)
		} else {
			dst = dst[:c.count]
		}
		for i := range c.count {
			dst[i] = uint32(i)
		}
		return dst, 0
	}
	if op == BWV1OpBetween {
		if lo < c.minKey {
			lo = c.minKey
		}
		if hi > c.maxKey {
			hi = c.maxKey
		}
	}
	loB := bwv1KeyBytes(lo)
	hiB := bwv1KeyBytes(hi)
	return bwv1FilterDispatch(dst, &c.banks, c.firstDiff, c.count, op, loB, hiB)
}

// bwv1EvalRowScalar evaluates one row using MSB-first early stopping and
// returns (matched, banksRead).
func bwv1EvalRowScalar(banks *[8][]byte, firstDiff, i int, op BWV1Op, loB, hiB [8]byte) (bool, int) {
	read := 0
	switch op {
	case BWV1OpEq:
		for b := firstDiff; b < 8; b++ {
			read++
			if banks[b][i] != loB[b] {
				return false, read
			}
		}
		return true, read
	case BWV1OpGT:
		for b := firstDiff; b < 8; b++ {
			read++
			v := banks[b][i]
			if v > loB[b] {
				return true, read
			}
			if v < loB[b] {
				return false, read
			}
		}
		return false, read
	case BWV1OpGE:
		for b := firstDiff; b < 8; b++ {
			read++
			v := banks[b][i]
			if v > loB[b] {
				return true, read
			}
			if v < loB[b] {
				return false, read
			}
		}
		return true, read
	case BWV1OpLT:
		for b := firstDiff; b < 8; b++ {
			read++
			v := banks[b][i]
			if v < loB[b] {
				return true, read
			}
			if v > loB[b] {
				return false, read
			}
		}
		return false, read
	case BWV1OpLE:
		for b := firstDiff; b < 8; b++ {
			read++
			v := banks[b][i]
			if v < loB[b] {
				return true, read
			}
			if v > loB[b] {
				return false, read
			}
		}
		return true, read
	case BWV1OpBetween:
		eqLo, eqHi := true, true
		for b := firstDiff; b < 8; b++ {
			read++
			v := banks[b][i]
			if eqLo {
				if v < loB[b] {
					return false, read
				}
				if v > loB[b] {
					eqLo = false
				}
			}
			if eqHi {
				if v > hiB[b] {
					return false, read
				}
				if v < hiB[b] {
					eqHi = false
				}
			}
			if !eqLo && !eqHi {
				return true, read
			}
		}
		return true, read
	default:
		return false, 0
	}
}

func bwv1CountScalar(banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) (int, int) {
	matches, bytesRead := 0, 0
	for i := range count {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			matches++
		}
	}
	return matches, bytesRead
}

func bwv1FilterScalar(dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) ([]uint32, int) {
	bytesRead := 0
	for i := range count {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			dst = append(dst, uint32(i))
		}
	}
	return dst, bytesRead
}
