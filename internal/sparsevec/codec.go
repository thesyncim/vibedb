package sparsevec

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
)

const (
	binFlagFloat16   uint8 = 1 << 0
	binKnownFlagMask uint8 = binFlagFloat16
)

// ParseInto parses PostgreSQL pgvector's 1-based sparsevec text representation
// ("{1:0.42,17:1.5}/250002") into dst, reusing dst.Indices and dst.Values to
// run with 0 B/op, 0 allocs/op once dst has sufficient capacity.
//
// Per pgvector semantics:
//   - Indices in text syntax are 1-based (1..dim) and stored 0-based (0..dim-1).
//   - Entries may appear in any order and are sorted ascending in-place.
//   - Duplicate indices, out-of-range indices, and NaN/Inf values are rejected.
//   - Explicit zero values are validated for uniqueness/range and omitted from
//     the canonical sparse representation.
func ParseInto(dst *SparseVec, text string) error {
	if dst == nil {
		return ErrInvalidSparseVec
	}
	dst.Indices = dst.Indices[:0]
	dst.Values = dst.Values[:0]
	dst.Dim = 0

	n := len(text)
	i := skipASCIIWSString(text, 0)
	if i >= n || text[i] != '{' {
		return fmt.Errorf("%w: expected '{'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSString(text, i)

	sorted := true
	hasZero := false

	if i < n && text[i] != '}' {
		for {
			// Parse 1-based uint32 index.
			idx1, next, ok := parseUint32String(text, i)
			if !ok || idx1 == 0 {
				return fmt.Errorf("%w: invalid 1-based index", ErrInvalidSyntax)
			}
			idx0 := idx1 - 1
			i = skipASCIIWSString(text, next)
			if i >= n || text[i] != ':' {
				return fmt.Errorf("%w: expected ':'", ErrInvalidSyntax)
			}
			i++
			i = skipASCIIWSString(text, i)

			valStart := i
			for i < n && text[i] != ',' && text[i] != '}' && !isASCIIWS(text[i]) {
				i++
			}
			if i == valStart {
				return fmt.Errorf("%w: missing value", ErrInvalidSyntax)
			}
			f64, err := strconv.ParseFloat(text[valStart:i], 32)
			if err != nil {
				return fmt.Errorf("%w: invalid value %q", ErrInvalidSyntax, text[valStart:i])
			}
			val := float32(f64)
			if !isFiniteF32(val) {
				return ErrInvalidValue
			}

			if m := len(dst.Indices); m > 0 {
				prev := dst.Indices[m-1]
				if idx0 == prev {
					return fmt.Errorf("%w: index %d", ErrDuplicateIndex, idx1)
				}
				if idx0 < prev {
					sorted = false
				}
			}
			if val == 0 {
				hasZero = true
			}
			dst.Indices = append(dst.Indices, idx0)
			dst.Values = append(dst.Values, val)

			i = skipASCIIWSString(text, i)
			if i >= n {
				return fmt.Errorf("%w: unterminated '{'", ErrInvalidSyntax)
			}
			if text[i] == '}' {
				break
			}
			if text[i] != ',' {
				return fmt.Errorf("%w: expected ',' or '}'", ErrInvalidSyntax)
			}
			i++
			i = skipASCIIWSString(text, i)
		}
	}

	if i >= n || text[i] != '}' {
		return fmt.Errorf("%w: expected '}'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSString(text, i)
	if i >= n || text[i] != '/' {
		return fmt.Errorf("%w: expected '/'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSString(text, i)

	dim, next, ok := parseUint32String(text, i)
	if !ok || dim == 0 || dim > MaxDim {
		return fmt.Errorf("%w: invalid dimension", ErrInvalidDim)
	}
	i = skipASCIIWSString(text, next)
	if i != n {
		return fmt.Errorf("%w: unexpected trailing input", ErrInvalidSyntax)
	}
	dst.Dim = dim

	return finalizeParsedSparseVec(dst, sorted, hasZero)
}

// ParseBytesInto parses PostgreSQL pgvector's 1-based sparsevec text syntax from
// a byte slice into dst with 0 B/op, 0 allocs/op once dst has sufficient capacity.
func ParseBytesInto(dst *SparseVec, text []byte) error {
	if dst == nil {
		return ErrInvalidSparseVec
	}
	dst.Indices = dst.Indices[:0]
	dst.Values = dst.Values[:0]
	dst.Dim = 0

	n := len(text)
	i := skipASCIIWSBytes(text, 0)
	if i >= n || text[i] != '{' {
		return fmt.Errorf("%w: expected '{'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSBytes(text, i)

	sorted := true
	hasZero := false

	if i < n && text[i] != '}' {
		for {
			idx1, next, ok := parseUint32Bytes(text, i)
			if !ok || idx1 == 0 {
				return fmt.Errorf("%w: invalid 1-based index", ErrInvalidSyntax)
			}
			idx0 := idx1 - 1
			i = skipASCIIWSBytes(text, next)
			if i >= n || text[i] != ':' {
				return fmt.Errorf("%w: expected ':'", ErrInvalidSyntax)
			}
			i++
			i = skipASCIIWSBytes(text, i)

			valStart := i
			for i < n && text[i] != ',' && text[i] != '}' && !isASCIIWS(text[i]) {
				i++
			}
			if i == valStart {
				return fmt.Errorf("%w: missing value", ErrInvalidSyntax)
			}
			val, ok := parseFloat32Bytes(text[valStart:i])
			if !ok {
				return fmt.Errorf("%w: invalid float value", ErrInvalidSyntax)
			}
			if !isFiniteF32(val) {
				return ErrInvalidValue
			}

			if m := len(dst.Indices); m > 0 {
				prev := dst.Indices[m-1]
				if idx0 == prev {
					return fmt.Errorf("%w: index %d", ErrDuplicateIndex, idx1)
				}
				if idx0 < prev {
					sorted = false
				}
			}
			if val == 0 {
				hasZero = true
			}
			dst.Indices = append(dst.Indices, idx0)
			dst.Values = append(dst.Values, val)

			i = skipASCIIWSBytes(text, i)
			if i >= n {
				return fmt.Errorf("%w: unterminated '{'", ErrInvalidSyntax)
			}
			if text[i] == '}' {
				break
			}
			if text[i] != ',' {
				return fmt.Errorf("%w: expected ',' or '}'", ErrInvalidSyntax)
			}
			i++
			i = skipASCIIWSBytes(text, i)
		}
	}

	if i >= n || text[i] != '}' {
		return fmt.Errorf("%w: expected '}'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSBytes(text, i)
	if i >= n || text[i] != '/' {
		return fmt.Errorf("%w: expected '/'", ErrInvalidSyntax)
	}
	i++
	i = skipASCIIWSBytes(text, i)

	dim, next, ok := parseUint32Bytes(text, i)
	if !ok || dim == 0 || dim > MaxDim {
		return fmt.Errorf("%w: invalid dimension", ErrInvalidDim)
	}
	i = skipASCIIWSBytes(text, next)
	if i != n {
		return fmt.Errorf("%w: unexpected trailing input", ErrInvalidSyntax)
	}
	dst.Dim = dim

	return finalizeParsedSparseVec(dst, sorted, hasZero)
}

func finalizeParsedSparseVec(dst *SparseVec, sorted, hasZero bool) error {
	if !sorted {
		sortSparsePairsInPlace(dst.Indices, dst.Values)
	}
	for i, idx := range dst.Indices {
		if idx >= dst.Dim {
			return fmt.Errorf("%w: index %d > dim %d", ErrIndexOutOfRange, idx+1, dst.Dim)
		}
		if i > 0 && idx == dst.Indices[i-1] {
			return fmt.Errorf("%w: index %d", ErrDuplicateIndex, idx+1)
		}
	}
	if hasZero {
		w := 0
		for i, v := range dst.Values {
			if v != 0 {
				dst.Indices[w] = dst.Indices[i]
				dst.Values[w] = v
				w++
			}
		}
		dst.Indices = dst.Indices[:w]
		dst.Values = dst.Values[:w]
	}
	return nil
}

// sortSparsePairsInPlace sorts (indices, values) by ascending index with 0 allocs
// using heapsort for large slices and insertion sort for short slices.
func sortSparsePairsInPlace(idx []uint32, val []float32) {
	n := len(idx)
	if n <= 24 {
		for i := 1; i < n; i++ {
			k := idx[i]
			v := val[i]
			j := i - 1
			for j >= 0 && idx[j] > k {
				idx[j+1] = idx[j]
				val[j+1] = val[j]
				j--
			}
			idx[j+1] = k
			val[j+1] = v
		}
		return
	}
	// In-place heapsort: O(n log n) worst case, 0 stack/heap allocations.
	siftDown := func(root, end int) {
		for {
			child := 2*root + 1
			if child >= end {
				return
			}
			if child+1 < end && idx[child+1] > idx[child] {
				child++
			}
			if idx[root] >= idx[child] {
				return
			}
			idx[root], idx[child] = idx[child], idx[root]
			val[root], val[child] = val[child], val[root]
			root = child
		}
	}
	for start := (n - 2) / 2; start >= 0; start-- {
		siftDown(start, n)
	}
	for end := n - 1; end > 0; end-- {
		idx[0], idx[end] = idx[end], idx[0]
		val[0], val[end] = val[end], val[0]
		siftDown(0, end)
	}
}

// FormatAppend appends v in canonical pgvector 1-based sparsevec text format
// ("{1:0.42,17:1.5}/250002") to dst with 0 B/op, 0 allocs/op when cap(dst) suffices.
func FormatAppend(dst []byte, v SparseVec) []byte {
	n := len(v.Indices)
	if len(v.Values) < n {
		n = len(v.Values)
	}
	dst = append(dst, '{')
	for i := 0; i < n; i++ {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = strconv.AppendUint(dst, uint64(v.Indices[i])+1, 10)
		dst = append(dst, ':')
		dst = strconv.AppendFloat(dst, float64(v.Values[i]), 'g', -1, 32)
	}
	dst = append(dst, '}', '/')
	dst = strconv.AppendUint(dst, uint64(v.Dim), 10)
	return dst
}

// FormatViewAppend appends a borrowed SparseVecView in canonical pgvector 1-based
// sparsevec text format to dst with 0 B/op, 0 allocs/op when cap(dst) suffices.
func FormatViewAppend(dst []byte, v SparseVecView) []byte {
	dst = append(dst, '{')
	off := 0
	var cur uint32
	for i := uint32(0); i < v.nnz; i++ {
		if i > 0 {
			dst = append(dst, ',')
		}
		delta, n := binary.Uvarint(v.idxData[off:])
		off += n
		if i == 0 {
			cur = uint32(delta)
		} else {
			cur += uint32(delta) + 1
		}
		var val float32
		if v.enc == ValueFloat16 {
			pos := int(i) * 2
			val = Float16ToFloat32(binary.LittleEndian.Uint16(v.valData[pos : pos+2]))
		} else {
			pos := int(i) * 4
			val = math.Float32frombits(binary.LittleEndian.Uint32(v.valData[pos : pos+4]))
		}
		dst = strconv.AppendUint(dst, uint64(cur)+1, 10)
		dst = append(dst, ':')
		dst = strconv.AppendFloat(dst, float64(val), 'g', -1, 32)
	}
	dst = append(dst, '}', '/')
	dst = strconv.AppendUint(dst, uint64(v.dim), 10)
	return dst
}

// EncodeAppend appends v to dst in the compact canonical binary sparsevec format:
//
//	[flags:1][dim:uvarint][nnz:uvarint][delta-uvarint indices][packed fp32/fp16 values]
//
// Indices are stored as idx[0] followed by (idx[i] - idx[i-1] - 1) uvarints.
// Runs with 0 B/op, 0 allocs/op when cap(dst) is sufficient.
func EncodeAppend(dst []byte, v SparseVec, enc ValueEncoding) ([]byte, error) {
	if !enc.Valid() {
		return dst, fmt.Errorf("%w: unsupported value encoding %d", ErrInvalidBinary, enc)
	}
	if err := v.Validate(); err != nil {
		return dst, err
	}
	var flags uint8
	if enc == ValueFloat16 {
		flags |= binFlagFloat16
	}
	dst = append(dst, flags)
	dst = binary.AppendUvarint(dst, uint64(v.Dim))
	dst = binary.AppendUvarint(dst, uint64(len(v.Indices)))

	var prev uint32
	for i, idx := range v.Indices {
		var delta uint64
		if i == 0 {
			delta = uint64(idx)
		} else {
			delta = uint64(idx - prev - 1)
		}
		dst = binary.AppendUvarint(dst, delta)
		prev = idx
	}

	if enc == ValueFloat16 {
		for _, val := range v.Values {
			dst = binary.LittleEndian.AppendUint16(dst, Float32ToFloat16(val))
		}
	} else {
		for _, val := range v.Values {
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(val))
		}
	}
	return dst, nil
}

// DecodeView validates raw and returns a zero-allocation SparseVecView borrowing
// raw's backing bytes. Fail-closed on truncated buffers, unknown flags, non-finite
// values, out-of-range indices, or trailing bytes.
func DecodeView(raw []byte) (SparseVecView, error) {
	if len(raw) < 3 {
		return SparseVecView{}, fmt.Errorf("%w: buffer too short", ErrInvalidBinary)
	}
	flags := raw[0]
	if flags&^binKnownFlagMask != 0 {
		return SparseVecView{}, fmt.Errorf("%w: unsupported flags 0x%x", ErrInvalidBinary, flags)
	}
	enc := ValueFloat32
	valSize := 4
	if flags&binFlagFloat16 != 0 {
		enc = ValueFloat16
		valSize = 2
	}

	off := 1
	dim64, n := binary.Uvarint(raw[off:])
	if n <= 0 || dim64 == 0 || dim64 > uint64(MaxDim) {
		return SparseVecView{}, fmt.Errorf("%w: invalid dimension", ErrInvalidBinary)
	}
	off += n
	dim := uint32(dim64)

	nnz64, n := binary.Uvarint(raw[off:])
	if n <= 0 || nnz64 > uint64(dim) {
		return SparseVecView{}, fmt.Errorf("%w: invalid nnz", ErrInvalidBinary)
	}
	off += n
	nnz := uint32(nnz64)

	idxStart := off
	var cur uint64
	for i := uint32(0); i < nnz; i++ {
		delta, dn := binary.Uvarint(raw[off:])
		if dn <= 0 {
			return SparseVecView{}, fmt.Errorf("%w: truncated index delta", ErrInvalidBinary)
		}
		off += dn
		if i == 0 {
			cur = delta
		} else {
			if delta >= uint64(dim) {
				return SparseVecView{}, fmt.Errorf("%w: index overflow", ErrInvalidBinary)
			}
			cur += delta + 1
		}
		if cur >= uint64(dim) {
			return SparseVecView{}, fmt.Errorf("%w: index %d >= dim %d", ErrIndexOutOfRange, cur, dim)
		}
	}
	idxEnd := off

	valBytes := uint64(nnz) * uint64(valSize)
	rem := uint64(len(raw) - idxEnd)
	if rem != valBytes {
		return SparseVecView{}, fmt.Errorf("%w: value payload len %d != expected %d", ErrInvalidBinary, rem, valBytes)
	}
	valData := raw[idxEnd:]
	if enc == ValueFloat16 {
		for i := uint32(0); i < nnz; i++ {
			pos := int(i) * 2
			h := binary.LittleEndian.Uint16(valData[pos : pos+2])
			if (h & 0x7c00) == 0x7c00 {
				return SparseVecView{}, ErrInvalidValue
			}
		}
	} else {
		for i := uint32(0); i < nnz; i++ {
			pos := int(i) * 4
			bits := binary.LittleEndian.Uint32(valData[pos : pos+4])
			if (bits & 0x7f800000) == 0x7f800000 {
				return SparseVecView{}, ErrInvalidValue
			}
		}
	}

	return SparseVecView{
		dim:     dim,
		nnz:     nnz,
		enc:     enc,
		idxData: raw[idxStart:idxEnd],
		valData: valData,
	}, nil
}

// DecodeInto unpacks v into dst, reusing dst.Indices and dst.Values to execute
// with 0 B/op, 0 allocs/op once dst has capacity >= v.NNZ().
func (v SparseVecView) DecodeInto(dst *SparseVec) error {
	if dst == nil {
		return ErrInvalidSparseVec
	}
	nnz := int(v.nnz)
	dst.Dim = v.dim
	if cap(dst.Indices) < nnz {
		dst.Indices = make([]uint32, nnz)
	} else {
		dst.Indices = dst.Indices[:nnz]
	}
	if cap(dst.Values) < nnz {
		dst.Values = make([]float32, nnz)
	} else {
		dst.Values = dst.Values[:nnz]
	}

	off := 0
	var cur uint32
	for i := 0; i < nnz; i++ {
		delta, n := binary.Uvarint(v.idxData[off:])
		off += n
		if i == 0 {
			cur = uint32(delta)
		} else {
			cur += uint32(delta) + 1
		}
		dst.Indices[i] = cur
	}

	if v.enc == ValueFloat16 {
		for i := 0; i < nnz; i++ {
			pos := i * 2
			dst.Values[i] = Float16ToFloat32(binary.LittleEndian.Uint16(v.valData[pos : pos+2]))
		}
	} else {
		for i := 0; i < nnz; i++ {
			pos := i * 4
			dst.Values[i] = math.Float32frombits(binary.LittleEndian.Uint32(v.valData[pos : pos+4]))
		}
	}
	return nil
}

// --- Zero-alloc ASCII parsing helpers ----------------------------------------

func isASCIIWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func skipASCIIWSString(s string, i int) int {
	for i < len(s) && isASCIIWS(s[i]) {
		i++
	}
	return i
}

func skipASCIIWSBytes(b []byte, i int) int {
	for i < len(b) && isASCIIWS(b[i]) {
		i++
	}
	return i
}

func parseUint32String(s string, i int) (uint32, int, bool) {
	start := i
	var v uint64
	for i < len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			break
		}
		v = v*10 + uint64(c-'0')
		if v > math.MaxUint32 {
			return 0, i, false
		}
		i++
	}
	if i == start {
		return 0, i, false
	}
	return uint32(v), i, true
}

func parseUint32Bytes(b []byte, i int) (uint32, int, bool) {
	start := i
	var v uint64
	for i < len(b) {
		c := b[i]
		if c < '0' || c > '9' {
			break
		}
		v = v*10 + uint64(c-'0')
		if v > math.MaxUint32 {
			return 0, i, false
		}
		i++
	}
	if i == start {
		return 0, i, false
	}
	return uint32(v), i, true
}

// pow10Tab covers exact powers of 10 up to 1e22 in IEEE-754 float64.
var pow10Tab = [...]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

// parseFloat32Bytes parses an ASCII decimal float literal (with optional sign,
// fractional part, and scientific exponent) into float32 with 0 allocations.
func parseFloat32Bytes(b []byte) (float32, bool) {
	n := len(b)
	if n == 0 {
		return 0, false
	}
	i := 0
	neg := false
	switch b[0] {
	case '-':
		neg = true
		i++
	case '+':
		i++
	}
	if i >= n {
		return 0, false
	}

	var mant uint64
	digits := 0
	sigDigits := 0
	exp10 := 0
	seenDot := false

	for i < n {
		c := b[i]
		if c >= '0' && c <= '9' {
			digits++
			d := uint64(c - '0')
			if sigDigits == 0 && d == 0 {
				if seenDot {
					exp10--
				}
			} else if sigDigits < 18 {
				mant = mant*10 + d
				sigDigits++
				if seenDot {
					exp10--
				}
			} else if !seenDot {
				exp10++
			}
			i++
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		break
	}
	if digits == 0 {
		return 0, false
	}

	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i >= n {
			return 0, false
		}
		expNeg := false
		switch b[i] {
		case '-':
			expNeg = true
			i++
		case '+':
			i++
		}
		expStart := i
		eVal := 0
		for i < n && b[i] >= '0' && b[i] <= '9' {
			if eVal < 10000 {
				eVal = eVal*10 + int(b[i]-'0')
			}
			i++
		}
		if i == expStart {
			return 0, false
		}
		if expNeg {
			exp10 -= eVal
		} else {
			exp10 += eVal
		}
	}
	if i != n {
		return 0, false
	}
	if mant == 0 {
		if neg {
			return float32(math.Copysign(0, -1)), true
		}
		return 0, true
	}

	f := float64(mant)
	if exp10 > 0 {
		if exp10 > 308 {
			if neg {
				return float32(math.Inf(-1)), true
			}
			return float32(math.Inf(1)), true
		}
		for exp10 >= len(pow10Tab) {
			f *= 1e22
			exp10 -= 22
		}
		f *= pow10Tab[exp10]
	} else if exp10 < 0 {
		if exp10 < -325 {
			f = 0
		} else {
			e := -exp10
			for e >= len(pow10Tab) {
				f /= 1e22
				e -= 22
			}
			f /= pow10Tab[e]
		}
	}
	if neg {
		f = -f
	}
	return float32(f), true
}
