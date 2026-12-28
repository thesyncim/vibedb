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
			if err := intermediate.reserveScalarArena(intermediateCharge, arena, sepLen, "scalar concat_ws workspace"); err != nil {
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
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar concat_ws workspace"); err != nil {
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

func (r *statementScalar) requireStringPair(name string, argIdx []int32) (string, string, error) {
	if len(argIdx) != 2 {
		return "", "", fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
	}
	a, err := requireStringArg(name, r.values[argIdx[0]])
	if err != nil {
		return "", "", err
	}
	b, err := requireStringArg(name, r.values[argIdx[1]])
	return a, b, err
}

func (r *statementScalar) requireStringTriple(name string, argIdx []int32) (string, string, string, error) {
	if len(argIdx) != 3 {
		return "", "", "", fmt.Errorf("%w: %s requires 3 arguments", ErrScalarType, name)
	}
	a, err := requireStringArg(name, r.values[argIdx[0]])
	if err != nil {
		return "", "", "", err
	}
	b, err := requireStringArg(name, r.values[argIdx[1]])
	if err != nil {
		return "", "", "", err
	}
	c, err := requireStringArg(name, r.values[argIdx[2]])
	return a, b, c, err
}

func (r *statementScalar) requireStringNum(name string, argIdx []int32) (string, float64, error) {
	if len(argIdx) != 2 {
		return "", 0, fmt.Errorf("%w: %s requires 2 arguments", ErrScalarType, name)
	}
	s, err := requireStringArg(name, r.values[argIdx[0]])
	if err != nil {
		return "", 0, err
	}
	n, err := requireNumberArg(name, r.values[argIdx[1]])
	return s, n, err
}

func (r *statementScalar) resolveRegex(node *statementScalarNode, name string, argIdx []int32, patIdx, flagsIdx int) (*compiledPGRegexp, string, error) {
	flags := ""
	if flagsIdx < len(argIdx) {
		var err error
		if flags, err = requireStringArg(name, r.values[argIdx[flagsIdx]]); err != nil {
			return nil, "", err
		}
	}
	if node.compiledRegex != nil {
		return node.compiledRegex, flags, nil
	}
	if node.boundRegex != nil {
		return node.boundRegex, flags, nil
	}
	pat, err := requireStringArg(name, r.values[argIdx[patIdx]])
	if err != nil {
		return nil, "", err
	}
	cr, err := cachedCompiledPGRegexp(pat, flags)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrInvalidPattern, err)
	}
	return cr, flags, nil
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
	strVal := func(s string) statementScalarValue {
		return statementScalarValue{value: scalar{kind: kindString, sval: s}}
	}
	switch name {
	case "trim", "btrim", "ltrim", "rtrim":
		if argc < 1 || argc > 2 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 1 or 2 arguments", ErrScalarType, name)
		}
		s, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		if argc == 1 {
			switch name {
			case "ltrim":
				return strVal(trimLeftSpaceFast(s)), nil
			case "rtrim":
				return strVal(trimRightSpaceFast(s)), nil
			default:
				return strVal(trimRightSpaceFast(trimLeftSpaceFast(s))), nil
			}
		}
		cut, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		switch name {
		case "ltrim":
			return strVal(strings.TrimLeft(s, cut)), nil
		case "rtrim":
			return strVal(strings.TrimRight(s, cut)), nil
		default:
			return strVal(strings.Trim(s, cut)), nil
		}
	case "replace":
		s, oldS, newS, err := r.requireStringTriple(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReplaceAll(arena, s, oldS, newS, intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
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
			if nF, err = requireNumberArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
			if nF < 0 {
				return statementScalarValue{}, fmt.Errorf("%w: negative substring length", ErrScalarNumericRange)
			}
		}
		return strVal(substrSlice(s, startF, hasLen, nF)), nil
	case "left", "right":
		s, nF, err := r.requireStringNum(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if name == "left" {
			return strVal(leftSlice(s, nF)), nil
		}
		return strVal(rightSlice(s, nF)), nil
	case "split_part":
		if argc != 3 {
			return statementScalarValue{}, fmt.Errorf("%w: split_part requires 3 arguments", ErrScalarType)
		}
		s, delim, err := r.requireStringPair(name, argIdx[:2])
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
		return strVal(splitPartSlice(s, delim, field)), nil
	case "strpos":
		s, sub, err := r.requireStringPair(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		idx := strings.Index(s, sub)
		if idx < 0 {
			return statementScalarValue{value: arenaIntScalar(arena, 0)}, nil
		}
		return statementScalarValue{value: arenaIntScalar(arena, int64(runeCountFast(s[:idx])+1))}, nil
	case "reverse":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendReverse(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
	case "repeat":
		s, nF, err := r.requireStringNum(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		if nF <= 0 || len(s) == 0 {
			return strVal(""), nil
		}
		if nF > float64((1<<20)/len(s)) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return strVal(""), nil
		}
		total := saturatedProduct(int64(n), int64(len(s)))
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, total, "scalar repeat workspace"); err != nil {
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
		s, nF, err := r.requireStringNum(name, argIdx[:2])
		if err != nil {
			return statementScalarValue{}, err
		}
		fill := " "
		if argc == 3 {
			if fill, err = requireStringArg(name, r.values[argIdx[2]]); err != nil {
				return statementScalarValue{}, err
			}
		}
		if nF <= 0 {
			return strVal(""), nil
		}
		if nF > float64(1<<20) {
			return statementScalarValue{}, ErrScalarNumericRange
		}
		n := int(nF)
		if n <= 0 {
			return strVal(""), nil
		}
		out, err := appendPad(arena, s, n, fill, name == "lpad", intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
	case "initcap":
		s, err := r.requireOneString(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendInitcap(arena, s, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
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
		s, pref, err := r.requireStringPair(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		return statementScalarValue{value: scalar{kind: kindBool, bval: strings.HasPrefix(s, pref)}}, nil
	case "translate":
		s, from, to, err := r.requireStringTriple(name, argIdx)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendTranslate(arena, s, from, to, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
	case "regexp_like", "regexp_count", "regexp_substr":
		if argc < 2 || argc > 3 {
			return statementScalarValue{}, fmt.Errorf("%w: %s takes 2 or 3 arguments", ErrScalarType, name)
		}
		src, err := requireStringArg(name, r.values[argIdx[0]])
		if err != nil {
			return statementScalarValue{}, err
		}
		cr, _, err := r.resolveRegex(node, name, argIdx, 1, 2)
		if err != nil {
			return statementScalarValue{}, err
		}
		switch name {
		case "regexp_like":
			return statementScalarValue{value: scalar{kind: kindBool, bval: cr.re.MatchString(src)}}, nil
		case "regexp_count":
			count, err := cr.count(src, cancel)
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
				return strVal(""), nil
			}
			return strVal(byteview.String(m)), nil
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
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar similar_to_escape workspace"); err != nil {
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
		cr, flags, err := r.resolveRegex(node, name, argIdx, 1, 3)
		if err != nil {
			return statementScalarValue{}, err
		}
		out, err := appendRegexpReplace(arena, cr, src, repl, strings.ContainsRune(flags, 'g'), intermediate, intermediateCharge, cancel)
		if err != nil {
			return statementScalarValue{}, err
		}
		return strVal(out), nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}
