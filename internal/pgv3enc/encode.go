// Package pgv3enc provides pure, zero-allocation, mid-stack-inlinable
// PostgreSQL v3 DataRow ('D') wire encoding primitives built on internal/fastconv.
//
// All functions append directly to a caller-owned destination buffer without
// heap allocations when dst has sufficient spare capacity. A nil []byte passed
// to AppendBytes encodes as a zero-length non-NULL value; callers must invoke
// AppendNull explicitly for SQL NULL columns.
package pgv3enc

import (
	"encoding/binary"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/fastconv"
)

// BeginDataRow appends the 7-byte PGv3 DataRow ('D') message header with a
// placeholder length field and returns the updated slice together with start,
// the byte offset of the 'D' tag to pass to FinishDataRow.
func BeginDataRow(dst []byte, numCols uint16) (out []byte, start int) {
	start = len(dst)
	out = append(dst, 'D', 0, 0, 0, 0, byte(numCols>>8), byte(numCols))
	return out, start
}

// FinishDataRow patches the PGv3 DataRow length field at start+1..start+5 with
// the encoded message length (excluding the leading 'D' type byte).
func FinishDataRow(dst []byte, start int) []byte {
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

// AppendNull appends a PGv3 SQL NULL column sentinel (int32 length -1).
func AppendNull(dst []byte) []byte {
	return append(dst, 0xff, 0xff, 0xff, 0xff)
}

// AppendBoolText appends a PGv3 text-format boolean column ("t" or "f").
func AppendBoolText(dst []byte, v bool) []byte {
	if v {
		return append(dst, 0, 0, 0, 1, 't')
	}
	return append(dst, 0, 0, 0, 1, 'f')
}

// AppendBoolBin appends a PGv3 binary-format boolean column (0x01 or 0x00).
func AppendBoolBin(dst []byte, v bool) []byte {
	if v {
		return append(dst, 0, 0, 0, 1, 1)
	}
	return append(dst, 0, 0, 0, 1, 0)
}

// AppendInt16Bin appends a PGv3 binary-format int2 column.
func AppendInt16Bin(dst []byte, v int16) []byte {
	return append(dst, 0, 0, 0, 2, byte(v>>8), byte(v))
}

// AppendInt32Bin appends a PGv3 binary-format int4 column.
func AppendInt32Bin(dst []byte, v int32) []byte {
	return append(dst, 0, 0, 0, 4, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// AppendInt64Bin appends a PGv3 binary-format int8 column.
func AppendInt64Bin(dst []byte, v int64) []byte {
	return append(dst, 0, 0, 0, 8,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// AppendInt64Text appends a PGv3 text-format integer column using
// fastconv.AppendInt64 for zero-allocation base-10 formatting.
func AppendInt64Text(dst []byte, v int64) []byte {
	at := len(dst)
	dst = fastconv.AppendInt64(append(dst, 0, 0, 0, 0), v)
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

// AppendFloat64Text appends a PGv3 text-format float8 column matching
// pgwire.appendFloat8Text byte-for-byte ("NaN", "Infinity", "-Infinity", and
// shortest exact decimal or scientific notation).
func AppendFloat64Text(dst []byte, v float64) []byte {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	switch abs := math.Abs(v); {
	case v != v:
		dst = append(dst, "NaN"...)
	case abs > math.MaxFloat64:
		if v < 0 {
			dst = append(dst, '-')
		}
		dst = append(dst, "Infinity"...)
	default:
		fmtByte := byte('e')
		if abs >= 1e-4 && abs < 1e15 || abs == 0 {
			fmtByte = 'f'
		}
		dst = strconv.AppendFloat(dst, v, fmtByte, -1, 64)
	}
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

// AppendFloat64Bin appends a PGv3 binary-format IEEE-754 float8 column.
func AppendFloat64Bin(dst []byte, v float64) []byte {
	u := math.Float64bits(v)
	return append(dst, 0, 0, 0, 8,
		byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
		byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
}

// AppendBytes appends a length-prefixed PGv3 column payload from b.
// A nil slice encodes as length 0 (not SQL NULL).
func AppendBytes(dst []byte, b []byte) []byte {
	n := uint32(len(b))
	dst = append(dst, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	return append(dst, b...)
}

// AppendString appends a length-prefixed PGv3 column payload from s.
func AppendString(dst []byte, s string) []byte {
	n := uint32(len(s))
	dst = append(dst, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	return append(dst, s...)
}
