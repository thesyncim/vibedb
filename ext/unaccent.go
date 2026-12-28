package ext

import (
	"encoding/binary"
	"unicode/utf8"
)

// latinUnaccentTable maps Unicode code points U+00C0..U+017F (Latin-1
// Supplement letters + Latin Extended-A) to 1 or 2 ASCII replacement bytes.
// Entry {0, 0} means leave the original UTF-8 bytes unchanged (e.g. '×', '÷').
// At 384 bytes total, the entire table fits in 6 CPU cache lines for O(1)
// branch-free diacritic folding on Portuguese and European text.
var latinUnaccentTable = [0x0180 - 0x00C0][2]byte{
	// U+00C0..U+00CF: ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏ
	{'A', 0}, {'A', 0}, {'A', 0}, {'A', 0}, {'A', 0}, {'A', 0}, {'A', 'E'}, {'C', 0},
	{'E', 0}, {'E', 0}, {'E', 0}, {'E', 0}, {'I', 0}, {'I', 0}, {'I', 0}, {'I', 0},
	// U+00D0..U+00DF: ÐÑÒÓÔÕÖ×ØÙÚÛÜÝÞß
	{'D', 0}, {'N', 0}, {'O', 0}, {'O', 0}, {'O', 0}, {'O', 0}, {'O', 0}, {0, 0},
	{'O', 0}, {'U', 0}, {'U', 0}, {'U', 0}, {'U', 0}, {'Y', 0}, {'T', 'H'}, {'s', 's'},
	// U+00E0..U+00EF: àáâãäåæçèéêëìíîï
	{'a', 0}, {'a', 0}, {'a', 0}, {'a', 0}, {'a', 0}, {'a', 0}, {'a', 'e'}, {'c', 0},
	{'e', 0}, {'e', 0}, {'e', 0}, {'e', 0}, {'i', 0}, {'i', 0}, {'i', 0}, {'i', 0},
	// U+00F0..U+00FF: ðñòóôõö÷øùúûüýþÿ
	{'d', 0}, {'n', 0}, {'o', 0}, {'o', 0}, {'o', 0}, {'o', 0}, {'o', 0}, {0, 0},
	{'o', 0}, {'u', 0}, {'u', 0}, {'u', 0}, {'u', 0}, {'y', 0}, {'t', 'h'}, {'y', 0},

	// U+0100..U+010F: ĀāĂăĄąĆćĈĉĊċČčĎď
	{'A', 0}, {'a', 0}, {'A', 0}, {'a', 0}, {'A', 0}, {'a', 0}, {'C', 0}, {'c', 0},
	{'C', 0}, {'c', 0}, {'C', 0}, {'c', 0}, {'C', 0}, {'c', 0}, {'D', 0}, {'d', 0},
	// U+0110..U+011F: ĐđĒēĔĕĖėĘęĚěĜĝĞğ
	{'D', 0}, {'d', 0}, {'E', 0}, {'e', 0}, {'E', 0}, {'e', 0}, {'E', 0}, {'e', 0},
	{'E', 0}, {'e', 0}, {'E', 0}, {'e', 0}, {'G', 0}, {'g', 0}, {'G', 0}, {'g', 0},
	// U+0120..U+012F: ĠġĢģĤĥĦħĨĩĪīĬĭĮį
	{'G', 0}, {'g', 0}, {'G', 0}, {'g', 0}, {'H', 0}, {'h', 0}, {'H', 0}, {'h', 0},
	{'I', 0}, {'i', 0}, {'I', 0}, {'i', 0}, {'I', 0}, {'i', 0}, {'I', 0}, {'i', 0},
	// U+0130..U+013F: İıĲĳĴĵĶķĸĹĺĻļĽľĿ
	{'I', 0}, {'i', 0}, {'I', 'J'}, {'i', 'j'}, {'J', 0}, {'j', 0}, {'K', 0}, {'k', 0},
	{'k', 0}, {'L', 0}, {'l', 0}, {'L', 0}, {'l', 0}, {'L', 0}, {'l', 0}, {'L', 0},
	// U+0140..U+014F: ŀŁłŃńŅņŇňŉŊŋŌōŎŏ
	{'l', 0}, {'L', 0}, {'l', 0}, {'N', 0}, {'n', 0}, {'N', 0}, {'n', 0}, {'N', 0},
	{'n', 0}, {'n', 0}, {'N', 0}, {'n', 0}, {'O', 0}, {'o', 0}, {'O', 0}, {'o', 0},
	// U+0150..U+015F: ŐőŒœŔŕŖŗŘřŚśŜŝŞş
	{'O', 0}, {'o', 0}, {'O', 'E'}, {'o', 'e'}, {'R', 0}, {'r', 0}, {'R', 0}, {'r', 0},
	{'R', 0}, {'r', 0}, {'S', 0}, {'s', 0}, {'S', 0}, {'s', 0}, {'S', 0}, {'s', 0},
	// U+0160..U+016F: ŠšŢţŤťŦŧŨũŪūŬŭŮů
	{'S', 0}, {'s', 0}, {'T', 0}, {'t', 0}, {'T', 0}, {'t', 0}, {'T', 0}, {'t', 0},
	{'U', 0}, {'u', 0}, {'U', 0}, {'u', 0}, {'U', 0}, {'u', 0}, {'U', 0}, {'u', 0},
	// U+0170..U+017F: ŰűŲųŴŵŶŷŸŹźŻżŽžſ
	{'U', 0}, {'u', 0}, {'U', 0}, {'u', 0}, {'W', 0}, {'w', 0}, {'Y', 0}, {'y', 0},
	{'Y', 0}, {'Z', 0}, {'z', 0}, {'Z', 0}, {'z', 0}, {'Z', 0}, {'z', 0}, {'s', 0},
}

// AppendUnaccent removes accents and folds European/Portuguese Latin
// diacritics and ligatures from src directly into dst with 0 B/op, 0 allocs/op.
// Pure ASCII input takes a single SWAR-accelerated bulk-copy fast path.
func AppendUnaccent(dst, src []byte) []byte {
	// Fast path: SWAR 8-byte scan for first non-ASCII byte.
	firstNonASCII := -1
	i := 0
	for ; i+8 <= len(src); i += 8 {
		if binary.LittleEndian.Uint64(src[i:i+8])&0x8080808080808080 != 0 {
			for j := i; j < i+8; j++ {
				if src[j] >= utf8.RuneSelf {
					firstNonASCII = j
					break
				}
			}
			break
		}
	}
	if firstNonASCII < 0 {
		for ; i < len(src); i++ {
			if src[i] >= utf8.RuneSelf {
				firstNonASCII = i
				break
			}
		}
	}
	if firstNonASCII < 0 {
		return append(dst, src...)
	}
	dst = append(dst, src[:firstNonASCII]...)

	i = firstNonASCII
	n := len(src)
	for i < n {
		if src[i] < utf8.RuneSelf {
			start := i
			i++
			for i < n && src[i] < utf8.RuneSelf {
				i++
			}
			dst = append(dst, src[start:i]...)
			continue
		}
		r, size := utf8.DecodeRune(src[i:])
		if r >= 0x00C0 && r < 0x0180 {
			entry := latinUnaccentTable[r-0x00C0]
			if entry[0] != 0 {
				dst = append(dst, entry[0])
				if entry[1] != 0 {
					dst = append(dst, entry[1])
				}
				i += size
				continue
			}
		} else if r >= 0x0300 && r <= 0x036F {
			// Unicode Combining Diacritical Marks (NFD decomposed input): strip.
			i += size
			continue
		} else if folded := unaccentExtendedRune(r); folded != "" {
			dst = append(dst, folded...)
			i += size
			continue
		}
		dst = append(dst, src[i:i+size]...)
		i += size
	}
	return dst
}

// AppendUnaccentLower folds accents/diacritics and ASCII-lowercases src
// directly into dst in a single zero-allocation pass — ideal for Portuguese
// legal canonicalization and search normalization.
func AppendUnaccentLower(dst, src []byte) []byte {
	start := len(dst)
	dst = AppendUnaccent(dst, src)
	for i := start; i < len(dst); i++ {
		c := dst[i]
		if c >= 'A' && c <= 'Z' {
			dst[i] = c + ('a' - 'A')
		}
	}
	return dst
}

func unaccentExtendedRune(r rune) string {
	switch r {
	case 0x0218: // Ș
		return "S"
	case 0x0219: // ș
		return "s"
	case 0x021A: // Ț
		return "T"
	case 0x021B: // ț
		return "t"
	case 0x01CD: // Ǎ
		return "A"
	case 0x01CE: // ǎ
		return "a"
	case 0x01CF: // Ǐ
		return "I"
	case 0x01D0: // ǐ
		return "i"
	case 0x01D1: // Ǒ
		return "O"
	case 0x01D2: // ǒ
		return "o"
	case 0x01D3: // Ǔ
		return "U"
	case 0x01D4: // ǔ
		return "u"
	case 0x1E9E: // ẞ
		return "SS"
	case 0xFB00: // ﬀ
		return "ff"
	case 0xFB01: // ﬁ
		return "fi"
	case 0xFB02: // ﬂ
		return "fl"
	case 0xFB03: // ﬃ
		return "ffi"
	case 0xFB04: // ﬄ
		return "ffl"
	default:
		return ""
	}
}

func evalUnaccent(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	switch len(args) {
	case 1:
		if args[0].Kind != KindText {
			return dst, KindNull, false, errInvalidArg("unaccent expects text argument")
		}
		return AppendUnaccent(dst, args[0].Bytes), KindText, false, nil
	case 2:
		// PostgreSQL overload: unaccent(regdictionary, text).
		if args[0].Kind != KindText || args[1].Kind != KindText {
			return dst, KindNull, false, errInvalidArg("unaccent(dict, text) expects 2 text arguments")
		}
		return AppendUnaccent(dst, args[1].Bytes), KindText, false, nil
	default:
		return dst, KindNull, false, errInvalidArg("unaccent expects 1 or 2 text arguments")
	}
}

func evalBatchUnaccent(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 1 {
		return errInvalidArg("batch unaccent expects 1 text column")
	}
	in := &inputs[0]
	est := len(in.Bytes)
	if in.Broadcast {
		est = len(in.BytesAt(0)) * rows
	}
	out.ResetBytes(KindText, rows, est)
	for i := 0; i < rows; i++ {
		if in.IsNull(i) {
			out.Nulls[i] = true
			out.Offsets[i+1] = int32(len(out.Bytes))
			continue
		}
		out.Bytes = AppendUnaccent(out.Bytes, in.BytesAt(i))
		out.Offsets[i+1] = int32(len(out.Bytes))
	}
	return nil
}

func registerUnaccent() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "unaccent",
		Version:     "1.1",
		Comment:     "text search dictionary that removes accents",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "unaccent",
				MinArgs:    1,
				MaxArgs:    2,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalUnaccent),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "unaccent",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Func:       BatchFuncFunc(evalBatchUnaccent),
			},
		},
	})
}
