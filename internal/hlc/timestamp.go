package hlc

import (
	"encoding/binary"
	"errors"
	"math"
	"strconv"
)

// BinarySize is the fixed wire/key length of an encoded Timestamp in bytes:
// 8 bytes for WallTime (order-preserving big-endian) + 4 bytes for Logical (order-preserving big-endian).
const BinarySize = 12

const (
	signBit64 = uint64(1) << 63
	signBit32 = uint32(1) << 31
)

var (
	// ErrInvalidBinaryLength is returned by DecodeBinary when the input slice is not exactly BinarySize bytes.
	ErrInvalidBinaryLength = errors.New("hlc: invalid binary timestamp length")
)

// Timestamp is a pointer-free, GC-invisible Hybrid Logical Clock timestamp.
// WallTime is physical time in nanoseconds (typically Unix nanoseconds) and
// Logical is a monotonically increasing tie-breaker counter within the same WallTime.
type Timestamp struct {
	WallTime int64
	Logical  int32
}

// Compare returns -1 if t < other, 0 if t == other, and +1 if t > other.
func (t Timestamp) Compare(other Timestamp) int {
	if t.WallTime < other.WallTime {
		return -1
	}
	if t.WallTime > other.WallTime {
		return 1
	}
	if t.Logical < other.Logical {
		return -1
	}
	if t.Logical > other.Logical {
		return 1
	}
	return 0
}

// Less reports whether t is strictly less than other.
func (t Timestamp) Less(other Timestamp) bool {
	return t.WallTime < other.WallTime || (t.WallTime == other.WallTime && t.Logical < other.Logical)
}

// LessEq reports whether t is less than or equal to other.
func (t Timestamp) LessEq(other Timestamp) bool {
	return t.WallTime < other.WallTime || (t.WallTime == other.WallTime && t.Logical <= other.Logical)
}

// Equal reports whether t and other have identical WallTime and Logical components.
func (t Timestamp) Equal(other Timestamp) bool {
	return t.WallTime == other.WallTime && t.Logical == other.Logical
}

// IsEmpty reports whether t is the zero Timestamp.
func (t Timestamp) IsEmpty() bool {
	return t.WallTime == 0 && t.Logical == 0
}

// Next returns the smallest Timestamp strictly greater than t, saturating at
// {math.MaxInt64, math.MaxInt32}.
func (t Timestamp) Next() Timestamp {
	if t.Logical < math.MaxInt32 {
		return Timestamp{WallTime: t.WallTime, Logical: t.Logical + 1}
	}
	if t.WallTime < math.MaxInt64 {
		return Timestamp{WallTime: t.WallTime + 1, Logical: 0}
	}
	return Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}
}

// Prev returns the largest Timestamp strictly less than t within the HLC domain.
// The zero Timestamp saturates at zero, and {math.MinInt64, math.MinInt32} saturates at itself.
func (t Timestamp) Prev() Timestamp {
	if t.WallTime == 0 && t.Logical == 0 {
		return Timestamp{}
	}
	if t.Logical > 0 {
		return Timestamp{WallTime: t.WallTime, Logical: t.Logical - 1}
	}
	if t.Logical == 0 {
		if t.WallTime > math.MinInt64 {
			return Timestamp{WallTime: t.WallTime - 1, Logical: math.MaxInt32}
		}
		return Timestamp{WallTime: math.MinInt64, Logical: 0}
	}
	// Negative logical domain (non-HLC arbitrary values): decrement without underflow.
	if t.Logical > math.MinInt32 {
		return Timestamp{WallTime: t.WallTime, Logical: t.Logical - 1}
	}
	if t.WallTime > math.MinInt64 {
		return Timestamp{WallTime: t.WallTime - 1, Logical: math.MaxInt32}
	}
	return Timestamp{WallTime: math.MinInt64, Logical: math.MinInt32}
}

// Add returns a new Timestamp offset by wallDelta nanoseconds and logicalDelta
// logical ticks, using saturating arithmetic so neither component wraps around.
func (t Timestamp) Add(wallDelta int64, logicalDelta int32) Timestamp {
	return Timestamp{
		WallTime: saturateAddInt64(t.WallTime, wallDelta),
		Logical:  saturateAddInt32(t.Logical, logicalDelta),
	}
}

// AppendBinary appends the 12-byte big-endian, lexicographically order-preserving
// encoding of t to dst and returns the extended slice.
// Sign bits are flipped so bytes.Compare(a.AppendBinary(nil), b.AppendBinary(nil))
// matches a.Compare(b) across the entire int64/int32 domain.
func (t Timestamp) AppendBinary(dst []byte) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(t.WallTime)^signBit64)
	dst = binary.BigEndian.AppendUint32(dst, uint32(t.Logical)^signBit32)
	return dst
}

// DecodeBinary decodes a 12-byte big-endian Timestamp produced by AppendBinary.
func DecodeBinary(src []byte) (Timestamp, error) {
	if len(src) != BinarySize {
		return Timestamp{}, ErrInvalidBinaryLength
	}
	wall := int64(binary.BigEndian.Uint64(src[0:8]) ^ signBit64)
	logical := int32(binary.BigEndian.Uint32(src[8:12]) ^ signBit32)
	return Timestamp{WallTime: wall, Logical: logical}, nil
}

// String returns a human-readable "wall,logical" representation of t.
func (t Timestamp) String() string {
	var buf [32]byte
	b := strconv.AppendInt(buf[:0], t.WallTime, 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(t.Logical), 10)
	return string(b)
}

func saturateAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func saturateAddInt32(a, b int32) int32 {
	sum := int64(a) + int64(b)
	if sum > math.MaxInt32 {
		return math.MaxInt32
	}
	if sum < math.MinInt32 {
		return math.MinInt32
	}
	return int32(sum)
}
