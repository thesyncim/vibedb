package ext

import (
	"unicode"
	"unicode/utf8"
)

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

func isAllASCII(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// CitextEq compares a and b case-insensitively with an ASCII fast path and
// UTF-8 rune-level lowercase folding, doing 0 B/op, 0 allocs/op on all inputs.
func CitextEq(a, b []byte) bool {
	if len(a) == len(b) {
		for i := 0; i < len(a); i++ {
			ca, cb := a[i], b[i]
			if (ca | cb) >= utf8.RuneSelf {
				return citextCmpUTF8(a[i:], b[i:]) == 0
			}
			if ca == cb {
				continue
			}
			if ca >= 'A' && ca <= 'Z' {
				ca += 'a' - 'A'
			}
			if cb >= 'A' && cb <= 'Z' {
				cb += 'a' - 'A'
			}
			if ca != cb {
				return false
			}
		}
		return true
	}
	// Different byte lengths: if both inputs are pure ASCII, they cannot be equal.
	if isAllASCII(a) && isAllASCII(b) {
		return false
	}
	return citextCmpUTF8(a, b) == 0
}

// CitextCmp performs case-insensitive lexicographical comparison returning
// -1, 0, or +1 with an ASCII fast path and UTF-8 rune-level lowercase folding.
// Executes with 0 B/op, 0 allocs/op on both ASCII and UTF-8.
func CitextCmp(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		ca, cb := a[i], b[i]
		if (ca | cb) >= utf8.RuneSelf {
			return citextCmpUTF8(a[i:], b[i:])
		}
		if ca != cb {
			if ca >= 'A' && ca <= 'Z' {
				ca += 'a' - 'A'
			}
			if cb >= 'A' && cb <= 'Z' {
				cb += 'a' - 'A'
			}
			if ca < cb {
				return -1
			}
			if ca > cb {
				return 1
			}
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}

func citextCmpUTF8(a, b []byte) int {
	ia, ib := 0, 0
	for ia < len(a) && ib < len(b) {
		var ra, rb rune
		var sa, sb int
		if a[ia] < utf8.RuneSelf {
			c := a[ia]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			ra, sa = rune(c), 1
		} else {
			ra, sa = utf8.DecodeRune(a[ia:])
			ra = unicode.ToLower(ra)
		}
		if b[ib] < utf8.RuneSelf {
			c := b[ib]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			rb, sb = rune(c), 1
		} else {
			rb, sb = utf8.DecodeRune(b[ib:])
			rb = unicode.ToLower(rb)
		}
		if ra < rb {
			return -1
		}
		if ra > rb {
			return 1
		}
		ia += sa
		ib += sb
	}
	if ia < len(a) {
		return 1
	}
	if ib < len(b) {
		return -1
	}
	return 0
}

// CitextHash computes a deterministic 64-bit FNV-1a hash of the case-folded
// form of a so that CitextEq(a, b) always implies CitextHash(a) == CitextHash(b).
// Executes with 0 B/op, 0 allocs/op on both ASCII and UTF-8.
func CitextHash(a []byte) int64 {
	h := fnvOffset64
	for i := 0; i < len(a); {
		c := a[i]
		if c < utf8.RuneSelf {
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			h ^= uint64(c)
			h *= fnvPrime64
			i++
			continue
		}
		r, size := utf8.DecodeRune(a[i:])
		r = unicode.ToLower(r)
		var enc [utf8.UTFMax]byte
		n := utf8.EncodeRune(enc[:], r)
		for j := 0; j < n; j++ {
			h ^= uint64(enc[j])
			h *= fnvPrime64
		}
		i += size
	}
	return int64(h)
}

func evalCitextEq(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("citext_eq expects 2 text arguments")
	}
	return AppendBool(dst, CitextEq(args[0].Bytes, args[1].Bytes)), KindBool, false, nil
}

func evalCitextNe(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("citext_ne expects 2 text arguments")
	}
	return AppendBool(dst, !CitextEq(args[0].Bytes, args[1].Bytes)), KindBool, false, nil
}

func evalCitextCmp(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 || args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("citext_cmp expects 2 text arguments")
	}
	return AppendInt64(dst, int64(CitextCmp(args[0].Bytes, args[1].Bytes))), KindInt64, false, nil
}

func evalCitextHash(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("citext_hash expects 1 text argument")
	}
	return AppendInt64(dst, CitextHash(args[0].Bytes)), KindInt64, false, nil
}

func evalBatchCitextEq(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch citext_eq expects 2 columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetBool(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = CitextEq(a.BytesAt(i), b.BytesAt(i))
	}
	return nil
}

func evalBatchCitextCmp(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch citext_cmp expects 2 columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetInt64(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = int64(CitextCmp(a.BytesAt(i), b.BytesAt(i)))
	}
	return nil
}

func evalBatchCitextHash(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 1 {
		return errInvalidArg("batch citext_hash expects 1 column")
	}
	a := &inputs[0]
	dst := out.ResetInt64(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = CitextHash(a.BytesAt(i))
	}
	return nil
}

func registerCitext() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "citext",
		Version:     "1.6",
		Comment:     "data type for case-insensitive character strings",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "citext_eq",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalCitextEq),
			},
			{
				Name:       "citext_ne",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalCitextNe),
			},
			{
				Name:       "citext_cmp",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalCitextCmp),
			},
			{
				Name:       "citext_hash",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalCitextHash),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "citext_eq",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindBool,
				Func:       BatchFuncFunc(evalBatchCitextEq),
			},
			{
				Name:       "citext_cmp",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindInt64,
				Func:       BatchFuncFunc(evalBatchCitextCmp),
			},
			{
				Name:       "citext_hash",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindInt64,
				Func:       BatchFuncFunc(evalBatchCitextHash),
			},
		},
	})
}
