package ext

// soundexDigits maps 'A'..'Z' to American Soundex digit bytes ('0' for vowels/H/W/Y).
const soundexDigits = "01230120022455012623010202"

// AppendSoundex appends the 4-character American/NARA Soundex code for src
// directly into dst with 0 B/op, 0 allocs/op. Returns dst unchanged when src
// contains no ASCII letters.
func AppendSoundex(dst, src []byte) []byte {
	i := 0
	var first byte
	for i < len(src) {
		c := src[i]
		i++
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c >= 'A' && c <= 'Z' {
			first = c
			break
		}
	}
	if first == 0 {
		return dst
	}
	var out [4]byte
	out[0] = first
	out[1], out[2], out[3] = '0', '0', '0'
	pos := 1
	prev := soundexDigits[first-'A']

	for ; i < len(src) && pos < 4; i++ {
		c := src[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c < 'A' || c > 'Z' {
			continue
		}
		// In NARA Soundex, H and W are transparent between identical consonant digits;
		// vowels (A,E,I,O,U,Y) separate identical consonant digits.
		if c == 'H' || c == 'W' {
			continue
		}
		code := soundexDigits[c-'A']
		if code == '0' {
			prev = '0'
			continue
		}
		if code != prev {
			out[pos] = code
			pos++
			prev = code
		}
	}
	return append(dst, out[:]...)
}

func evalLevenshtein(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 2 && len(args) != 5 {
		return dst, KindNull, false, errInvalidArg("levenshtein expects 2 or 5 arguments")
	}
	if args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("levenshtein source and target must be text")
	}
	if len(args[0].Bytes) > levMaxInputRunes*4 || len(args[1].Bytes) > levMaxInputRunes*4 {
		return dst, KindNull, false, errInvalidArg("levenshtein argument exceeds maximum length")
	}
	if len(args) == 2 {
		return AppendInt64(dst, int64(Levenshtein(args[0].Bytes, args[1].Bytes))), KindInt64, false, nil
	}
	if args[2].Kind != KindInt64 || args[3].Kind != KindInt64 || args[4].Kind != KindInt64 {
		return dst, KindNull, false, errInvalidArg("levenshtein costs must be int64")
	}
	ins, del, sub := int(args[2].Int64), int(args[3].Int64), int(args[4].Int64)
	if ins < 0 || del < 0 || sub < 0 {
		return dst, KindNull, false, errInvalidArg("levenshtein costs must be non-negative")
	}
	return AppendInt64(dst, int64(LevenshteinWeighted(args[0].Bytes, args[1].Bytes, ins, del, sub))), KindInt64, false, nil
}

func evalLevenshteinLessEqual(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 3 && len(args) != 6 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal expects 3 or 6 arguments")
	}
	if args[0].Kind != KindText || args[1].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal source and target must be text")
	}
	if len(args) == 3 {
		if args[2].Kind != KindInt64 {
			return dst, KindNull, false, errInvalidArg("levenshtein_less_equal max_d must be int64")
		}
		return AppendInt64(dst, int64(LevenshteinLessEqual(args[0].Bytes, args[1].Bytes, int(args[2].Int64)))), KindInt64, false, nil
	}
	if args[2].Kind != KindInt64 || args[3].Kind != KindInt64 || args[4].Kind != KindInt64 || args[5].Kind != KindInt64 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal costs and max_d must be int64")
	}
	ins, del, sub, maxD := int(args[2].Int64), int(args[3].Int64), int(args[4].Int64), int(args[5].Int64)
	if ins < 0 || del < 0 || sub < 0 {
		return dst, KindNull, false, errInvalidArg("levenshtein_less_equal costs must be non-negative")
	}
	d := LevenshteinWeighted(args[0].Bytes, args[1].Bytes, ins, del, sub)
	if d > maxD {
		d = maxD + 1
	}
	return AppendInt64(dst, int64(d)), KindInt64, false, nil
}

func evalSoundex(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("soundex expects 1 text argument")
	}
	return AppendSoundex(dst, args[0].Bytes), KindText, false, nil
}

func evalDMetaphone(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("dmetaphone expects 1 text argument")
	}
	return AppendDMetaphone(dst, args[0].Bytes), KindText, false, nil
}

func evalDMetaphoneAlt(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 || args[0].Kind != KindText {
		return dst, KindNull, false, errInvalidArg("dmetaphone_alt expects 1 text argument")
	}
	return AppendDMetaphoneAlt(dst, args[0].Bytes), KindText, false, nil
}

func evalBatchLevenshtein(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 2 {
		return errInvalidArg("batch levenshtein expects 2 text columns")
	}
	a, b := &inputs[0], &inputs[1]
	dst := out.ResetInt64(rows)
	for i := 0; i < rows; i++ {
		if a.IsNull(i) || b.IsNull(i) {
			out.Nulls[i] = true
			continue
		}
		dst[i] = int64(Levenshtein(a.BytesAt(i), b.BytesAt(i)))
	}
	return nil
}

func evalBatchSoundex(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 1 {
		return errInvalidArg("batch soundex expects 1 text column")
	}
	in := &inputs[0]
	out.ResetBytes(KindText, rows, rows*4)
	for i := 0; i < rows; i++ {
		if in.IsNull(i) {
			out.Nulls[i] = true
			out.Offsets[i+1] = int32(len(out.Bytes))
			continue
		}
		out.Bytes = AppendSoundex(out.Bytes, in.BytesAt(i))
		out.Offsets[i+1] = int32(len(out.Bytes))
	}
	return nil
}

func registerFuzzystrmatch() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "fuzzystrmatch",
		Version:     "1.2",
		Comment:     "determine similarities and distance between strings",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "levenshtein",
				MinArgs:    2,
				MaxArgs:    5,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalLevenshtein),
			},
			{
				Name:       "levenshtein_less_equal",
				MinArgs:    3,
				MaxArgs:    6,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalLevenshteinLessEqual),
			},
			{
				Name:       "soundex",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalSoundex),
			},
			{
				Name:       "dmetaphone",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDMetaphone),
			},
			{
				Name:       "dmetaphone_alt",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalDMetaphoneAlt),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "levenshtein",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindInt64,
				Func:       BatchFuncFunc(evalBatchLevenshtein),
			},
			{
				Name:       "soundex",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindText,
				Func:       BatchFuncFunc(evalBatchSoundex),
			},
		},
	})
}
