package storeio

import (
	"encoding/binary"

	"github.com/thesyncim/vibecodec/bwv1"
)

// alphabetNumbers is what the codes of an alphabet stream of integers and nulls
// mean.
type alphabetNumbers struct {
	digits [16]uint8 // the digit, digitMinus or digitLetter
	// packed tells that codes have four bits and follow the order of their
	// symbols: the sign, ten digits from zero on, and the letters.
	packed            bool
	zero, minus, past uint64 // codes of 0, of the sign or 16, and after 9
}

const (
	digitLetter = 0x80 // of null
	digitMinus  = 0x40
)

// alphabetDigits returns what each code of v means if v spells integers and
// nulls only.
func (v *compactStreamView) alphabetDigits() (numbers alphabetNumbers, ok bool) {
	if v.kind != compactStreamAlphabet || v.width == 0 || v.width > 4 {
		return numbers, false
	}
	alphabet, prefix, suffix, ok := v.alphabetParts()
	if !ok || len(prefix)+len(suffix) != 0 || len(alphabet) > len(numbers.digits) {
		return numbers, false
	}
	numbers.minus = 16
	count := uint64(0)
	for code, symbol := range alphabet {
		switch symbol {
		case '-':
			numbers.digits[code], numbers.minus = digitMinus, uint64(code)
		case 'n', 'u', 'l':
			numbers.digits[code] = digitLetter
		case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			if count == 0 {
				numbers.zero = uint64(code)
			}
			count++
			numbers.digits[code] = symbol - '0'
		default:
			return numbers, false
		}
	}
	numbers.past = numbers.zero + count
	numbers.packed = v.width == 4 && count == 10
	return numbers, true
}

// alphabetInts reads the rows of v from first on. ok is false for an integer
// whose spelling is not canonical or has more than 18 digits.
func (v *compactStreamView) alphabetInts(
	numbers *alphabetNumbers, first int, ints []int64, nulls []bool,
) (anyNull, ok bool) {
	width := int(v.width)
	letters, zeroes := uint8(0), uint8(0) // nulls, and spellings of -0
	for at := 0; at < len(ints); {
		block, skip := (first+at)/compactStreamRestart, (first+at)%compactStreamRestart
		base, lengths, bit, rows, lengthWidth := v.alphabetBlock(block)
		var ends [compactStreamRestart]int
		for r := range min(rows, skip+len(ints)-at) {
			ends[r] = int(base + compactReadBits(lengths, r*lengthWidth, lengthWidth))
		}
		for _, length := range ends[:skip] {
			bit += length * width
		}
		count := min(rows-skip, len(ints)-at)
		out, null := ints[at:at+count], nulls[at:at+count]
		at += count
		for r, length := range ends[skip : skip+count] {
			from := bit >> 3
			if !numbers.packed || uint(length-1) >= 15 || from+8 > len(v.data) {
				if out[r], null[r], ok = numbers.read(v.data, bit, length, width); !ok {
					return false, false
				}
				anyNull = anyNull || null[r]
				bit += length * width
				continue
			}
			codes := binary.LittleEndian.Uint64(v.data[from:]) >> (bit & 7)
			bit += 4 * length
			lead := codes & 15
			negative := -int64(boolBit(lead == numbers.minus))
			codes ^= uint64(negative) & (numbers.minus ^ numbers.zero)
			// Zeros before the first digit make sixteen of them.
			const every = 0x1111111111111111
			zeros := numbers.zero * every
			shift := uint(64-4*length) & 63
			codes = (codes<<shift | zeros&(1<<shift-1)) - zeros
			value := int64(sixteenDigits(codes))
			letter := boolBit(lead >= numbers.past)
			zeroes |= uint8(negative) & boolBit(value == 0)
			letters |= letter
			value = (value ^ negative) - negative
			out[r], null[r] = value&(int64(letter)-1), letter != 0
		}
	}
	return anyNull || letters != 0, zeroes == 0
}

// sixteenDigits returns the number whose digits are the four-bit parts of x,
// the lowest first.
func sixteenDigits(x uint64) uint64 {
	x = x&0x0f0f0f0f0f0f0f0f*10 + x>>4&0x0f0f0f0f0f0f0f0f
	x = x&0x00ff00ff00ff00ff*100 + x>>8&0x00ff00ff00ff00ff
	x = x&0x0000ffff0000ffff*10_000 + x>>16&0x0000ffff0000ffff
	return x&0xffffffff*100_000_000 + x>>32
}

func boolBit(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

// read reads one integer or null of length codes a code at a time.
func (n *alphabetNumbers) read(data []byte, bit, length, width int) (value int64, null, ok bool) {
	if length == 0 || length > 19 {
		return 0, false, false
	}
	seen := uint8(0)
	for i := range length {
		digit := n.digits[compactReadBits(data, bit+i*width, width)&15]
		seen |= digit
		value = value*10 + int64(digit&15)
	}
	switch {
	case seen&digitLetter != 0:
		return 0, true, true
	case seen&digitMinus != 0:
		return -value, false, value != 0
	}
	return value, false, length <= 18
}

// BWV1 error, type, constant, and constructor aliases backed by
// github.com/thesyncim/vibecodec/bwv1.
var (
	ErrBWV1Corrupt = bwv1.ErrBWV1Corrupt
	ErrBWV1Op      = bwv1.ErrBWV1Op
)

type (
	BWV1Column = bwv1.BWV1Column
	BWV1Op     = bwv1.BWV1Op
)

const (
	BWV1OpEq      = bwv1.BWV1OpEq
	BWV1OpGT      = bwv1.BWV1OpGT
	BWV1OpGE      = bwv1.BWV1OpGE
	BWV1OpLT      = bwv1.BWV1OpLT
	BWV1OpLE      = bwv1.BWV1OpLE
	BWV1OpBetween = bwv1.BWV1OpBetween
)

func EncodeBWV1Int64(dst []byte, vals []int64) ([]byte, error) {
	return bwv1.EncodeBWV1Int64(dst, vals)
}

func EncodeBWV1Uint64(dst []byte, vals []uint64) ([]byte, error) {
	return bwv1.EncodeBWV1Uint64(dst, vals)
}

func OpenBWV1View(data []byte) (BWV1Column, error) {
	return bwv1.OpenBWV1View(data)
}

// BSL1 bit-sliced column aliases backed by github.com/thesyncim/vibecodec/bwv1.
var ErrBSL1Corrupt = bwv1.ErrBSL1Corrupt

type BitSliceColumn = bwv1.BitSliceColumn

func EncodeBitSliceInt64(dst []byte, vals []int64) ([]byte, error) {
	return bwv1.EncodeBitSliceInt64(dst, vals)
}

func OpenBitSliceView(data []byte) (BitSliceColumn, error) {
	return bwv1.OpenBitSliceView(data)
}
