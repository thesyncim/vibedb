// Derived from Vitess (github.com/vitessio/vitess,
// go/vt/vtgate/vindexes/xxhash.go), Apache License 2.0. The differential harness
// pins upstream v0.24.2; this xxhash keyspace-id algorithm is byte-identical
// across v0.22.0..v0.24.2 (v0.22.0 itself stopped compiling with Go 1.26).
// See LICENSE-VITESS and docs/provenance.md
// (ALGO-VITESS-XXHASH-001).

package vitessroute

import (
	"encoding/binary"

	"github.com/cespare/xxhash/v2"

	"github.com/thesyncim/vibedb/distribution"
)

// validateVindexScalar enforces the closed placement scalar rules matching
// sqltypes.Value.ToBytes without allocating a byte copy:
//
//   - a String contributes its raw bytes verbatim;
//   - a Number is admitted only when it is an exact integer within the upstream
//     signed/unsigned 64-bit domain [-2^63, 2^64-1] and contributes its minimal
//     decimal ASCII, the same rendering Vitess produces for an INT64 or UINT64
//     value. Fractional and out-of-range numbers are rejected.
//
// Provenance: ALGO-VITESS-XXHASH-001.
func validateVindexScalar(v distribution.Scalar) error {
	switch v.Kind() {
	case distribution.KindString:
		return nil
	case distribution.KindNumber:
		spelling, _ := v.NumberSpelling()
		var scratch [maxDecimalASCIIBytes]byte
		_, err := integerDecimalASCIIInto(scratch[:0], spelling)
		return err
	default:
		return &distribution.ShardValueError{Reason: "value is not a supported placement scalar"}
	}
}

// xxhashPoint computes the xxhash Vindex keyspace id for a single value: the
// little-endian 8-byte encoding of xxhash Sum64 over the value's upstream input
// serialization, seed 0. It is byte-for-byte identical to Vitess's vXXHash over
// sqltypes.Value.ToBytes().
func xxhashPoint(v distribution.Scalar) (distribution.KeyspacePoint, error) {
	switch v.Kind() {
	case distribution.KindString:
		s, _ := v.StringValue()
		var p distribution.KeyspacePoint
		binary.LittleEndian.PutUint64(p[:], xxhash.Sum64String(s))
		return p, nil
	case distribution.KindNumber:
		spelling, _ := v.NumberSpelling()
		var scratch [maxDecimalASCIIBytes]byte
		dec, err := integerDecimalASCIIInto(scratch[:0], spelling)
		if err != nil {
			return distribution.KeyspacePoint{}, err
		}
		return xxhashPointFromBytes(dec), nil
	default:
		return distribution.KeyspacePoint{}, &distribution.ShardValueError{Reason: "value is not a supported placement scalar"}
	}
}

// xxhashPointFromBytes frames the raw hash of already-serialized input bytes.
//
// Provenance: ALGO-VITESS-XXHASH-001.
func xxhashPointFromBytes(b []byte) distribution.KeyspacePoint {
	var p distribution.KeyspacePoint
	binary.LittleEndian.PutUint64(p[:], xxhash.Sum64(b))
	return p
}

// uint64 domain bounds as canonical decimal magnitudes: the largest admitted
// unsigned value (2^64-1) and the largest admitted negative magnitude (2^63,
// i.e. the magnitude of the smallest int64).
const (
	maxUnsignedMagnitude = "18446744073709551615"
	maxNegativeMagnitude = "9223372036854775808"
	maxDecimalASCIIBytes = len(maxUnsignedMagnitude) + 1 // optional '-' + 20 digits
)

// expCap saturates a parsed exponent so an enormous but well-formed exponent
// literal (which can only denote an out-of-domain or zero value) never overflows
// int arithmetic or materializes an exponent-sized buffer.
const expCap = 1 << 30

// integerDecimalASCIIInto validates that spelling denotes an exact integer within
// the admitted domain [-2^63, 2^64-1] and appends its minimal decimal ASCII
// form into dst[:0]: no sign for zero (negative zero included), no leading zero,
// no leading plus. Fractional and out-of-range numbers are rejected with a typed
// *distribution.ShardValueError. spelling is a JSON number literal already
// validated by distribution.NewNumber, but this function re-parses defensively
// and trusts no external invariant.
func integerDecimalASCIIInto(dst []byte, spelling string) ([]byte, error) {
	s := spelling
	n := len(s)
	i := 0

	neg := false
	if i < n && s[i] == '-' {
		neg = true
		i++
	}

	intStart := i
	for i < n && isDigit(s[i]) {
		i++
	}
	intEnd := i
	if intEnd == intStart {
		return nil, rejectNumber("number has no integer digits")
	}

	fracStart, fracEnd := i, i
	if i < n && s[i] == '.' {
		i++
		fracStart = i
		for i < n && isDigit(s[i]) {
			i++
		}
		fracEnd = i
		if fracEnd == fracStart {
			return nil, rejectNumber("number has an empty fraction")
		}
	}

	expNeg := false
	var expDigits string
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			expNeg = s[i] == '-'
			i++
		}
		expStart := i
		for i < n && isDigit(s[i]) {
			i++
		}
		if i == expStart {
			return nil, rejectNumber("number has an empty exponent")
		}
		expDigits = s[expStart:i]
	}

	if i != n {
		return nil, rejectNumber("number has trailing characters")
	}

	// value = combined * 10^(expVal - len(frac)), where combined is the integer
	// formed by the concatenated integer and fraction digit runs.
	intPart := s[intStart:intEnd]
	fracPart := s[fracStart:fracEnd]
	fracLen := len(fracPart)

	// Strip leading zeros without concatenating; an all-zero significand is
	// exactly zero regardless of sign or exponent.
	for len(intPart) > 0 && intPart[0] == '0' {
		intPart = intPart[1:]
	}
	if len(intPart) == 0 {
		for len(fracPart) > 0 && fracPart[0] == '0' {
			fracPart = fracPart[1:]
		}
		if len(fracPart) == 0 {
			return append(dst[:0], '0'), nil
		}
	}

	expVal := saturatedExponent(expDigits, expNeg)
	shift := expVal - fracLen

	// Fold trailing zeros of the significand into the power of ten. Afterwards
	// the significand has neither a leading nor a trailing zero, so it is not
	// divisible by ten: a negative residual shift then proves the value is not
	// an integer.
	for len(intPart)+len(fracPart) > 1 {
		if len(fracPart) > 0 {
			if fracPart[len(fracPart)-1] != '0' {
				break
			}
			fracPart = fracPart[:len(fracPart)-1]
			shift++
			continue
		}
		if intPart[len(intPart)-1] != '0' {
			break
		}
		intPart = intPart[:len(intPart)-1]
		shift++
	}
	if shift < 0 {
		return nil, rejectNumber("number is not an exact integer")
	}

	// The integer magnitude is (intPart + fracPart) followed by shift zeros.
	// Its digit count bounds the domain check; anything past the 20-digit
	// unsigned maximum overflows before it is ever materialized.
	digitCount := len(intPart) + len(fracPart) + shift
	if digitCount > len(maxUnsignedMagnitude) {
		return nil, rejectNumber("number is outside the supported 64-bit domain")
	}

	out := dst[:0]
	magStart := 0
	if neg {
		out = append(out, '-')
		magStart = 1
	}
	out = append(out, intPart...)
	out = append(out, fracPart...)
	for range shift {
		out = append(out, '0')
	}

	bound := maxUnsignedMagnitude
	if neg {
		bound = maxNegativeMagnitude
	}
	if compareMagnitudeBytes(out[magStart:], bound) > 0 {
		return nil, rejectNumber("number is outside the supported 64-bit domain")
	}

	return out, nil
}

// saturatedExponent parses a leading-zero-tolerant exponent literal into a
// signed int, clamping the magnitude to expCap so an astronomically large
// exponent stays representable and still forces the domain check to reject.
func saturatedExponent(digits string, neg bool) int {
	v := 0
	for k := 0; k < len(digits); k++ {
		v = v*10 + int(digits[k]-'0')
		if v > expCap {
			v = expCap
			break
		}
	}
	if neg {
		return -v
	}
	return v
}

// compareMagnitudeBytes orders two canonical decimal magnitudes (no leading zero)
// numerically: the longer is larger, and equal lengths compare lexically.
func compareMagnitudeBytes(a []byte, b string) int {
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	for i := range a {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func rejectNumber(reason string) error {
	return &distribution.ShardValueError{Reason: reason}
}
