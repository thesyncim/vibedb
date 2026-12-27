package query

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (r *statementScalar) evalStringNonStrictFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
	switch name {
	case "concat_ws":
		if argc < 1 {
			return statementScalarValue{}, fmt.Errorf("%w: concat_ws requires at least 1 argument", ErrScalarType)
		}
		first := r.values[argIdx[0]]
		if first.isNull() {
			return nullScalarValue(), nil
		}
		var sep string
		if first.value.kind == kindString {
			sep = first.value.sval
		} else {
			sepLen := scalarDisplayLen(first)
			if err := reserveScalarArena(intermediate, intermediateCharge, arena, sepLen, "scalar concat_ws workspace"); err != nil {
				return statementScalarValue{}, err
			}
			growScalarArena(arena, int(sepLen))
			sepStart := len(*arena)
			*arena = appendScalarDisplay(*arena, first)
			sep = byteview.String((*arena)[sepStart:len(*arena):len(*arena)])
		}
		var need int64
		nonNull := 0
		for _, idx := range argIdx[1:] {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			if nonNull > 0 {
				need = saturatedBytes(need, int64(len(sep)))
			}
			need = saturatedBytes(need, scalarDisplayLen(a))
			nonNull++
		}
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar concat_ws workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		wrote := false
		for _, idx := range argIdx[1:] {
			a := r.values[idx]
			if a.isNull() {
				continue
			}
			if wrote {
				*arena = append(*arena, sep...)
			}
			*arena = appendScalarDisplay(*arena, a)
			wrote = true
		}
		return arenaStringValue(arena, start), nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalStringFunc(
	node *statementScalarNode,
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
	switch name {
	case "trim", "btrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimRightSpaceFast(trimLeftSpaceFast(s))}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.Trim(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "ltrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimLeftSpaceFast(s)}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.TrimLeft(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "rtrim":
		if argc == 1 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: trimRightSpaceFast(s)}}, nil
		}
		if argc == 2 {
			s, err := requireStringArg(name, r.values[argIdx[0]])
			if err != nil {
				return statementScalarValue{}, err
			}
			cut, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: strings.TrimRight(s, cut)}}, nil
		}
		return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
	case "replace":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: replace requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		oldS, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		newS, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReplaceAll(arena, s, oldS, newS, intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "substring", "substr":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		startF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		hasLen := argc == 3
		var nF float64
		if hasLen {
			nF, err = requireNumberArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if nF < 0 {
				return statementScalarValue{}, fmt.Errorf("%w: negative substring length", ErrScalarNumericRange)
			}
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: substrSlice(s, startF, hasLen, nF)}}, nil
	case "left":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: left requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: leftSlice(s, nF)}}, nil
	case "right":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: right requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: rightSlice(s, nF)}}, nil
	case "split_part":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: split_part requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		delim, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		fieldF, err := requireNumberArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		field := clampFloatToInt(fieldF)
		if field == 0 {
			return statementScalarValue{}, fmt.Errorf("%w: field position must not be zero", ErrScalarNumericRange)
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: splitPartSlice(s, delim, field)}}, nil
	case "strpos":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: strpos requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		sub, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		idx := strings.Index(s, sub)
		if idx < 0 {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		pos := runeCountFast(s[:idx]) + 1
		return statementScalarValue{value: arenaIntScalar(arena, int64(pos))}, nil
	case "reverse":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReverse(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "repeat":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: repeat requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if nF <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if len(s) == 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if nF > float64((1<<20)/len(s)) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		total := saturatedProduct(int64(n), int64(len(s)))
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, total, "scalar repeat workspace"); err != nil {
			return statementScalarValue{}, err
		}
		need := int(total)
		growScalarArena(arena, need)
		start := len(*arena)
		*arena = (*arena)[:start+need]
		dst := (*arena)[start : start+need]
		copied := copy(dst, s)
		for copied < need {
			copied += copy(dst[copied:], dst[:copied])
		}
		return arenaStringValue(arena, start), nil
	case "lpad", "rpad":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		nF, err := requireNumberArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		fill := " "
		if argc == 3 {
			fill, err = requireStringArg(name, r.values[argIdx[2]])
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		if nF <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		if nF > float64(1<<20) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
		}
		out, err := appendPad(arena, s, n, fill, name == "lpad", intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "initcap":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendInitcap(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "md5":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		sum := md5.Sum(byteview.Bytes(s))
		var hexBuf [32]byte
		hex.Encode(hexBuf[:], sum[:])
		start := len(*arena)
		*arena = append(*arena, hexBuf[:]...)
		return arenaStringValue(arena, start), nil
	case "ascii":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if s == "" {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		ch, _ := utf8.DecodeRuneInString(s)
		return statementScalarValue{value: arenaIntScalar(arena, int64(ch))}, nil
	case "chr":
		nF, err := r.requireOneNumber(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		ch := utf8.RuneError
		if nF >= 0 && nF <= utf8.MaxRune {
			ch = rune(int(nF))
		}
		start := len(*arena)
		*arena = utf8.AppendRune(*arena, ch)
		return arenaStringValue(arena, start), nil
	case "starts_with":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: starts_with requires 2 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		pref, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: strings.HasPrefix(s, pref)}}, nil
	case "translate":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: translate requires 3 arguments", ErrScalarType)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		from, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		to, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendTranslate(arena, s, from, to, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	case "regexp_like", "regexp_count", "regexp_substr":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		src, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		cr := node.compiledRegex
		if cr == nil {
			cr = node.boundRegex
		}
		if cr == nil {
			pat, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			flags := ""
			if argc == 3 {
				flags, err = requireStringArg(name, r.values[argIdx[2]])
				if err != nil {
					return statementScalarValue{}, err
				}
			}
			cr, err = cachedCompiledPGRegexp(pat, flags)
			if err != nil {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
			}
		}
		switch name {
		case "regexp_like":
			return statementScalarValue{value: scalar{kind: kindBool, bval: cr.re.MatchString(src)}}, nil
		case "regexp_count":
			count, err := regexpCount(cr, src, cancel)
			if err != nil {
				return statementScalarValue{}, err
			}
			return statementScalarValue{value: arenaIntScalar(arena, count)}, nil
		default:
			b := byteview.Bytes(src)
			if len(b) == 0 {
				b = emptyNonNilBytes
			}
			m := cr.re.Find(b)
			if m == nil {
				return nullScalarValue(), nil
			}
			if len(m) == 0 {
				return statementScalarValue{value: scalar{kind: kindString, sval: ""}}, nil
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(m)}}, nil
		}
	case "similar_to_escape":
		// PostgreSQL's similar_to_escape(pattern [, escape]): strict, so a
		// NULL pattern or escape yields NULL (handled by the caller's strict
		// NULL short-circuit); one argument selects the default backslash.
		if argc < 1 || argc > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: similar_to_escape takes 1 or 2 arguments", ErrScalarType)
		}
		pat, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		esc := ""
		if argc == 2 {
			if esc, err = requireStringArg(name, r.values[argIdx[1]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		need := int64(len(pat))*4 + 16
		if err := reserveScalarArena(intermediate, intermediateCharge, arena, need, "scalar similar_to_escape workspace"); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		out, err := sqlast.AppendSimilarToRegex(*arena, pat, esc, argc == 2)
		if err != nil {
			return statementScalarValue{}, err
		}
		*arena = out
		return arenaStringValue(arena, start), nil
	case "regexp_replace":
		if argc < 3 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: regexp_replace takes 3 or 4 arguments", ErrScalarType)
		}
		src, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		repl, err := requireStringArg(name, r.values[argIdx[2]])
		if err != nil {
			return statementScalarValue{}, err
		}
		cr := node.compiledRegex
		if cr == nil {
			cr = node.boundRegex
		}
		flags := ""
		if cr != nil {
			if argc == 4 {
				flags = r.values[argIdx[3]].value.sval
			}
		} else {
			pat, err := requireStringArg(name, r.values[argIdx[1]])
			if err != nil {
				return statementScalarValue{}, err
			}
			if argc == 4 {
				flags, err = requireStringArg(name, r.values[argIdx[3]])
				if err != nil {
					return statementScalarValue{}, err
				}
			}
			cr, err = cachedCompiledPGRegexp(pat, flags)
			if err != nil {
				return statementScalarValue{}, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
			}
		}
		global := strings.ContainsRune(flags, 'g')
		out, err := appendRegexpReplace(arena, cr, src, repl, global, intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: out}}, nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}
