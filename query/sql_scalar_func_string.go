package query

import (
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode"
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

func regexpCount(cr *compiledPGRegexp, src string, cancel *CancelFlag) (int64, error) {
	re := cr.re
	if !cr.hasLeftAnchor {
		if prefix, complete := re.LiteralPrefix(); complete {
			if prefix == "" {
				return int64(runeCountFast(src) + 1), nil
			}
			return int64(strings.Count(src, prefix)), nil
		}
		var count int64
		pos := 0
		prevMatchEnd := -1
		iter := 0
		for pos <= len(src) {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return 0, err
			}
			iter++
			loc := re.FindStringIndex(src[pos:])
			if loc == nil {
				break
			}
			m0 := pos + loc[0]
			m1 := pos + loc[1]
			accept := true
			if m1 == pos {
				if m0 == prevMatchEnd {
					accept = false
				}
				if pos < len(src) {
					_, width := utf8.DecodeRuneInString(src[pos:])
					pos += width
				} else {
					pos = len(src) + 1
				}
			} else {
				pos = m1
			}
			prevMatchEnd = m1
			if accept {
				count++
			}
		}
		return count, nil
	}
	if cr.beginTextOnly {
		if re.MatchString(src) {
			return 1, nil
		}
		return 0, nil
	}
	return int64(len(re.FindAllStringIndex(src, -1))), nil
}

func extractRegexpExpandName(str string) (name string, num int, rest string, ok bool) {
	if str == "" {
		return "", 0, "", false
	}
	brace := false
	if str[0] == '{' {
		brace = true
		str = str[1:]
	}
	i := 0
	for i < len(str) {
		r, size := utf8.DecodeRuneInString(str[i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			break
		}
		i += size
	}
	if i == 0 {
		return "", 0, "", false
	}
	name = str[:i]
	if brace {
		if i >= len(str) || str[i] != '}' {
			return "", 0, "", false
		}
		i++
	}
	num = 0
	for j := 0; j < len(name); j++ {
		if name[j] < '0' || name[j] > '9' || num >= 1e8 {
			num = -1
			break
		}
		num = num*10 + int(name[j]) - '0'
	}
	if name[0] == '0' && len(name) > 1 {
		num = -1
	}
	return name, num, str[i:], true
}

func regexpExpandLen(re *regexp.Regexp, template string, match []int) int64 {
	var total int64
	for len(template) > 0 {
		before, after, ok := strings.Cut(template, "$")
		if !ok {
			total = saturatedBytes(total, int64(len(template)))
			break
		}
		total = saturatedBytes(total, int64(len(before)))
		template = after
		if template != "" && template[0] == '$' {
			total = saturatedBytes(total, 1)
			template = template[1:]
			continue
		}
		name, num, rest, ok := extractRegexpExpandName(template)
		if !ok {
			total = saturatedBytes(total, 1)
			continue
		}
		template = rest
		if num >= 0 {
			if 2*num+1 < len(match) && match[2*num] >= 0 {
				total = saturatedBytes(total, int64(match[2*num+1]-match[2*num]))
			}
		} else if idx := re.SubexpIndex(name); idx >= 0 && 2*idx+1 < len(match) && match[2*idx] >= 0 {
			total = saturatedBytes(total, int64(match[2*idx+1]-match[2*idx]))
		}
	}
	return total
}

func appendRegexpReplace(
	arena *[]byte,
	cr *compiledPGRegexp,
	src, repl string,
	global bool,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	const resource = "scalar regexp_replace workspace"
	re := cr.re
	hasExpand := strings.IndexByte(repl, '$') >= 0
	if !global || cr.beginTextOnly {
		if !hasExpand {
			loc := re.FindStringIndex(src)
			if loc == nil {
				return src, nil
			}
			need := saturatedBytes(saturatedBytes(int64(loc[0]), int64(len(repl))), int64(len(src)-loc[1]))
			if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, src[:loc[0]]...)
			*arena = append(*arena, repl...)
			*arena = append(*arena, src[loc[1]:]...)
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		loc := re.FindStringSubmatchIndex(src)
		if loc == nil {
			return src, nil
		}
		expanded := regexpExpandLen(re, repl, loc)
		need := saturatedBytes(saturatedBytes(int64(loc[0]), expanded), int64(len(src)-loc[1]))
		if err := reserveScalarArena(intermediate, charge, arena, need, resource); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, src[:loc[0]]...)
		*arena = re.ExpandString(*arena, repl, src, loc)
		*arena = append(*arena, src[loc[1]:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	if !cr.hasLeftAnchor {
		if !hasExpand {
			if prefix, complete := re.LiteralPrefix(); complete {
				return appendReplaceAll(arena, src, prefix, repl, intermediate, charge, cancel)
			}
		}
		var loc []int
		if !hasExpand {
			loc = re.FindStringIndex(src)
		} else {
			loc = re.FindStringSubmatchIndex(src)
		}
		if loc == nil {
			return src, nil
		}
		start := len(*arena)
		lastMatchEnd := 0
		searchPos := 0
		iter := 0
		for {
			if iter > 0 {
				if err := cancellationCheckpoint(cancel, iter); err != nil {
					return "", err
				}
				if searchPos > len(src) {
					break
				}
				if !hasExpand {
					loc = re.FindStringIndex(src[searchPos:])
				} else {
					loc = re.FindStringSubmatchIndex(src[searchPos:])
				}
				if loc == nil {
					break
				}
				for j := range loc {
					if loc[j] >= 0 {
						loc[j] += searchPos
					}
				}
			}
			iter++
			a0, a1 := loc[0], loc[1]
			unmatched := int64(a0 - lastMatchEnd)
			var replLen int64
			doReplace := a1 > lastMatchEnd || a0 == 0
			if doReplace {
				if !hasExpand {
					replLen = int64(len(repl))
				} else {
					replLen = regexpExpandLen(re, repl, loc)
				}
			}
			if err := reserveScalarArena(intermediate, charge, arena, saturatedBytes(unmatched, replLen), resource); err != nil {
				return "", err
			}
			*arena = append(*arena, src[lastMatchEnd:a0]...)
			if doReplace {
				if !hasExpand {
					*arena = append(*arena, repl...)
				} else {
					*arena = re.ExpandString(*arena, repl, src, loc)
				}
			}
			lastMatchEnd = a1
			_, width := utf8.DecodeRuneInString(src[searchPos:])
			if searchPos+width > a1 {
				searchPos += width
			} else if searchPos+1 > a1 {
				searchPos++
			} else {
				searchPos = a1
			}
		}
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(src)-lastMatchEnd), resource); err != nil {
			return "", err
		}
		*arena = append(*arena, src[lastMatchEnd:]...)
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}

	// Left-context anchored global pattern ((?m)^, \b, \B, a|^b).
	if !re.MatchString(src) {
		return src, nil
	}
	maxMatches := -1
	if !hasExpand && len(repl) > 0 {
		rem := intermediate.remaining()
		if rem >= 0 {
			limitMatches := rem/int64(len(repl)) + 2
			if limitMatches < int64(math.MaxInt) {
				maxMatches = int(limitMatches)
			}
		}
	}
	var locs [][]int
	if !hasExpand {
		locs = re.FindAllStringIndex(src, maxMatches)
	} else {
		locs = re.FindAllStringSubmatchIndex(src, maxMatches)
	}
	if len(locs) == 0 {
		return src, nil
	}
	var total int64
	lastEnd := 0
	for i, loc := range locs {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return "", err
		}
		total = saturatedBytes(total, int64(loc[0]-lastEnd))
		if !hasExpand {
			total = saturatedBytes(total, int64(len(repl)))
		} else {
			total = saturatedBytes(total, regexpExpandLen(re, repl, loc))
		}
		lastEnd = loc[1]
	}
	total = saturatedBytes(total, int64(len(src)-lastEnd))
	if err := reserveScalarArena(intermediate, charge, arena, total, resource); err != nil {
		return "", err
	}
	growScalarArena(arena, int(total))
	start := len(*arena)
	lastEnd = 0
	for _, loc := range locs {
		*arena = append(*arena, src[lastEnd:loc[0]]...)
		if !hasExpand {
			*arena = append(*arena, repl...)
		} else {
			*arena = re.ExpandString(*arena, repl, src, loc)
		}
		lastEnd = loc[1]
	}
	*arena = append(*arena, src[lastEnd:]...)
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

const (
	swarHighBits uint64 = 0x8080808080808080
	swarSpaces   uint64 = 0x2020202020202020
)

func isASCII(s string) bool {
	b := byteview.Bytes(s)
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&swarHighBits != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func runeCountFast(s string) int {
	b := byteview.Bytes(s)
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&swarHighBits != 0 {
			for ; i < len(b); i++ {
				if b[i] >= utf8.RuneSelf {
					return i + utf8.RuneCountInString(s[i:])
				}
			}
			return len(b)
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= utf8.RuneSelf {
			return i + utf8.RuneCountInString(s[i:])
		}
	}
	return len(b)
}

func appendLower(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	b := byteview.Bytes(s)
	var orAll, upperMask uint64
	i := 0
	for ; i+16 <= len(b); i += 16 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		orAll |= w0 | w1
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'A' <= byte <= 'Z'.
		upperMask |= ((w0 + 0x3f3f3f3f3f3f3f3f) ^ (w0 + 0x2525252525252525)) |
			((w1 + 0x3f3f3f3f3f3f3f3f) ^ (w1 + 0x2525252525252525))
	}
	for ; i+8 <= len(b); i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		orAll |= w
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'A' <= byte <= 'Z'.
		upperMask |= (w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)
	}
	if orAll&swarHighBits == 0 {
		needsChange := upperMask&swarHighBits != 0
		nonASCIIIdx := -1
		for ; i < len(b); i++ {
			c := b[i]
			if c >= utf8.RuneSelf {
				nonASCIIIdx = i
				break
			}
			if c >= 'A' && c <= 'Z' {
				needsChange = true
			}
		}
		if nonASCIIIdx < 0 {
			if !needsChange {
				return s, nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(b)), "scalar lower workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, len(b))
			start := len(*arena)
			dst := (*arena)[start : start+len(b)]
			j := 0
			for ; j+16 <= len(b); j += 16 {
				w0 := binary.LittleEndian.Uint64(b[j:])
				w1 := binary.LittleEndian.Uint64(b[j+8:])
				m0 := ((w0 + 0x3f3f3f3f3f3f3f3f) ^ (w0 + 0x2525252525252525)) & swarHighBits
				m1 := ((w1 + 0x3f3f3f3f3f3f3f3f) ^ (w1 + 0x2525252525252525)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w0|(m0>>2))
				binary.LittleEndian.PutUint64(dst[j+8:], w1|(m1>>2))
			}
			for ; j+8 <= len(b); j += 8 {
				w := binary.LittleEndian.Uint64(b[j:])
				mask := ((w + 0x3f3f3f3f3f3f3f3f) ^ (w + 0x2525252525252525)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w|(mask>>2))
			}
			for ; j < len(b); j++ {
				c := b[j]
				if c >= 'A' && c <= 'Z' {
					c += 'a' - 'A'
				}
				dst[j] = c
			}
			*arena = (*arena)[:start+len(b)]
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
	}
	return appendLowerSlowUTF8(arena, s, intermediate, charge)
}

func appendLowerSlowUTF8(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar lower workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'A' && dst[j] <= 'Z' {
						dst[j] += 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'A' && b <= 'Z' {
						b += 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'A' && c <= 'Z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar lower workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'A' && dst[i] <= 'Z' {
			dst[i] += 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendUpper(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	b := byteview.Bytes(s)
	var orAll, lowerMask uint64
	i := 0
	for ; i+16 <= len(b); i += 16 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		orAll |= w0 | w1
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'a' <= byte <= 'z'.
		lowerMask |= ((w0 + 0x1f1f1f1f1f1f1f1f) ^ (w0 + 0x0505050505050505)) |
			((w1 + 0x1f1f1f1f1f1f1f1f) ^ (w1 + 0x0505050505050505))
	}
	for ; i+8 <= len(b); i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		orAll |= w
		// Carry-free for ASCII bytes (<= 0x7f): bit 7 is set iff 'a' <= byte <= 'z'.
		lowerMask |= (w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)
	}
	if orAll&swarHighBits == 0 {
		needsChange := lowerMask&swarHighBits != 0
		nonASCIIIdx := -1
		for ; i < len(b); i++ {
			c := b[i]
			if c >= utf8.RuneSelf {
				nonASCIIIdx = i
				break
			}
			if c >= 'a' && c <= 'z' {
				needsChange = true
			}
		}
		if nonASCIIIdx < 0 {
			if !needsChange {
				return s, nil
			}
			if err := reserveScalarArena(intermediate, charge, arena, int64(len(b)), "scalar upper workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, len(b))
			start := len(*arena)
			dst := (*arena)[start : start+len(b)]
			j := 0
			for ; j+16 <= len(b); j += 16 {
				w0 := binary.LittleEndian.Uint64(b[j:])
				w1 := binary.LittleEndian.Uint64(b[j+8:])
				m0 := ((w0 + 0x1f1f1f1f1f1f1f1f) ^ (w0 + 0x0505050505050505)) & swarHighBits
				m1 := ((w1 + 0x1f1f1f1f1f1f1f1f) ^ (w1 + 0x0505050505050505)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w0&^(m0>>2))
				binary.LittleEndian.PutUint64(dst[j+8:], w1&^(m1>>2))
			}
			for ; j+8 <= len(b); j += 8 {
				w := binary.LittleEndian.Uint64(b[j:])
				mask := ((w + 0x1f1f1f1f1f1f1f1f) ^ (w + 0x0505050505050505)) & swarHighBits
				binary.LittleEndian.PutUint64(dst[j:], w&^(mask>>2))
			}
			for ; j < len(b); j++ {
				c := b[j]
				if c >= 'a' && c <= 'z' {
					c -= 'a' - 'A'
				}
				dst[j] = c
			}
			*arena = (*arena)[:start+len(b)]
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
	}
	return appendUpperSlowUTF8(arena, s, intermediate, charge)
}

func appendUpperSlowUTF8(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	needsChange := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			need := int64(i)
			for j := i; j < len(s); {
				b := s[j]
				if b < utf8.RuneSelf {
					need++
					j++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[j:])
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
				j += size
			}
			if err := reserveScalarArena(intermediate, charge, arena, need, "scalar upper workspace"); err != nil {
				return "", err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, s[:i]...)
			if needsChange {
				dst := (*arena)[start : start+i]
				for j := range dst {
					if dst[j] >= 'a' && dst[j] <= 'z' {
						dst[j] -= 'a' - 'A'
					}
				}
			}
			for i < len(s) {
				b := s[i]
				if b < utf8.RuneSelf {
					if b >= 'a' && b <= 'z' {
						b -= 'a' - 'A'
					}
					*arena = append(*arena, b)
					i++
					continue
				}
				ch, size := utf8.DecodeRuneInString(s[i:])
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				i += size
			}
			return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
		}
		if c >= 'a' && c <= 'z' {
			needsChange = true
		}
	}
	if !needsChange {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar upper workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	*arena = append(*arena, s...)
	dst := (*arena)[start:len(*arena)]
	for i := range dst {
		if dst[i] >= 'a' && dst[i] <= 'z' {
			dst[i] -= 'a' - 'A'
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

func trimLeftSpaceFast(s string) string {
	b := byteview.Bytes(s)
	i := 0
	if len(b) >= 8 && b[0] == ' ' {
		for i+8 <= len(b) && binary.LittleEndian.Uint64(b[i:]) == swarSpaces {
			i += 8
		}
	}
	for i < len(b) {
		c := b[i]
		if c >= utf8.RuneSelf {
			return strings.TrimLeftFunc(s[i:], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[i:]
		}
		i++
	}
	return ""
}

func trimRightSpaceFast(s string) string {
	b := byteview.Bytes(s)
	i := len(b)
	if i >= 8 && b[i-1] == ' ' {
		for i >= 8 && binary.LittleEndian.Uint64(b[i-8:]) == swarSpaces {
			i -= 8
		}
	}
	for i > 0 {
		c := b[i-1]
		if c >= utf8.RuneSelf {
			return strings.TrimRightFunc(s[:i], unicode.IsSpace)
		}
		if !isASCIISpace(c) {
			return s[:i]
		}
		i--
	}
	return ""
}

func appendReplaceAll(
	arena *[]byte,
	s, oldS, newS string,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (string, error) {
	if oldS == newS {
		return s, nil
	}
	if oldS == "" {
		runes := int64(runeCountFast(s))
		need := saturatedBytes(int64(len(s)), saturatedProduct(saturatedBytes(runes, 1), int64(len(newS))))
		if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, newS...)
		iter := 0
		for i := 0; i < len(s); {
			if err := cancellationCheckpoint(cancel, iter); err != nil {
				return "", err
			}
			iter++
			_, size := utf8.DecodeRuneInString(s[i:])
			*arena = append(*arena, s[i:i+size]...)
			*arena = append(*arena, newS...)
			i += size
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	idx := strings.Index(s, oldS)
	if idx < 0 {
		return s, nil
	}
	count := int64(strings.Count(s[idx:], oldS))
	var need int64
	if len(newS) >= len(oldS) {
		need = saturatedBytes(int64(len(s)), saturatedProduct(count, int64(len(newS)-len(oldS))))
	} else {
		need = int64(len(s)) - count*int64(len(oldS)-len(newS))
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar replace workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	pos := 0
	iter := 0
	for {
		if err := cancellationCheckpoint(cancel, iter); err != nil {
			return "", err
		}
		iter++
		*arena = append(*arena, s[pos:pos+idx]...)
		*arena = append(*arena, newS...)
		pos += idx + len(oldS)
		idx = strings.Index(s[pos:], oldS)
		if idx < 0 {
			*arena = append(*arena, s[pos:]...)
			break
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func clampFloatToInt(f float64) int {
	if f >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if f <= float64(math.MinInt32) {
		return math.MinInt32
	}
	return int(f)
}

func substrSlice(s string, startF float64, hasLen bool, nF float64) string {
	if s == "" {
		return ""
	}
	start := 0
	if startF > 1 {
		if startF > float64(len(s))+1 {
			return ""
		}
		start = int(startF) - 1
	}
	maxLen := len(s)
	limit := maxLen
	if hasLen {
		if nF <= 0 {
			return ""
		}
		if nF < float64(maxLen) {
			limit = int(nF)
		}
		if start < len(s) {
			end := len(s)
			if start+limit < end {
				end = start + limit
			}
			if isASCII(s[:end]) {
				return s[start:end]
			}
		}
	} else if isASCII(s) {
		if start >= len(s) {
			return ""
		}
		return s[start:]
	}
	runeIdx := 0
	byteStart := -1
	byteEnd := len(s)
	targetEnd := -1
	if hasLen {
		targetEnd = start + limit
	}
	for i := 0; i < len(s); {
		if runeIdx == start {
			byteStart = i
		}
		if targetEnd >= 0 && runeIdx == targetEnd {
			byteEnd = i
			break
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		runeIdx++
	}
	if byteStart < 0 {
		return ""
	}
	return s[byteStart:byteEnd]
}

func leftSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[:n]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := 0; i < len(s); {
		if count == n {
			return s[:i]
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
		count++
	}
	return s
}

func rightSlice(s string, nF float64) string {
	if s == "" {
		return ""
	}
	if isASCII(s) {
		n := clampFloatToInt(nF)
		if n < 0 {
			n = len(s) + n
		}
		if n <= 0 {
			return ""
		}
		if n >= len(s) {
			return s
		}
		return s[len(s)-n:]
	}
	n := clampFloatToInt(nF)
	if n < 0 {
		n = utf8.RuneCountInString(s) + n
	}
	if n <= 0 {
		return ""
	}
	count := 0
	for i := len(s); i > 0; {
		if count == n {
			return s[i:]
		}
		_, size := utf8.DecodeLastRuneInString(s[:i])
		i -= size
		count++
	}
	return s
}

func splitPartSlice(s, delim string, field int) string {
	if delim == "" {
		total := runeCountFast(s)
		if field < 0 {
			field = total + field + 1
		}
		if field < 1 || field > total {
			return ""
		}
		if isASCII(s) {
			return s[field-1 : field]
		}
		idx := 1
		for i := 0; i < len(s); {
			_, size := utf8.DecodeRuneInString(s[i:])
			if idx == field {
				return s[i : i+size]
			}
			i += size
			idx++
		}
		return ""
	}
	if field < 0 {
		total := strings.Count(s, delim) + 1
		field = total + field + 1
		if field < 1 || field > total {
			return ""
		}
	}
	part := 1
	rem := s
	for {
		idx := strings.Index(rem, delim)
		if idx < 0 {
			if part == field {
				return rem
			}
			return ""
		}
		if part == field {
			return rem[:idx]
		}
		rem = rem[idx+len(delim):]
		part++
	}
}

func appendReverse(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if len(s) <= 1 {
		return s, nil
	}
	if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar reverse workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, len(s))
	start := len(*arena)
	if isASCII(s) {
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, j := 0, len(dst)-1; i < j; i, j = i+1, j-1 {
			dst[i], dst[j] = dst[j], dst[i]
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		*arena = append(*arena, s[i-size:i]...)
		i -= size
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendPad(
	arena *[]byte,
	s string,
	n int,
	fill string,
	leftPad bool,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	runeLen := runeCountFast(s)
	if runeLen >= n {
		return leftSlice(s, float64(n)), nil
	}
	if fill == "" {
		return s, nil
	}
	need := n - runeLen
	asciiFill := isASCII(fill)
	var outBytes int64
	var full int
	var remStr string
	if asciiFill {
		outBytes = saturatedBytes(int64(len(s)), int64(need))
	} else {
		fillRunes := runeCountFast(fill)
		full = need / fillRunes
		rem := need % fillRunes
		if rem > 0 {
			remStr = leftSlice(fill, float64(rem))
		}
		outBytes = saturatedBytes(
			saturatedBytes(int64(len(s)), saturatedProduct(int64(full), int64(len(fill)))),
			int64(len(remStr)),
		)
	}
	if err := reserveScalarArena(intermediate, charge, arena, outBytes, "scalar pad workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(outBytes))
	start := len(*arena)
	if !leftPad {
		*arena = append(*arena, s...)
	}
	if asciiFill {
		for need > 0 {
			chunk := len(fill)
			if chunk > need {
				chunk = need
			}
			*arena = append(*arena, fill[:chunk]...)
			need -= chunk
		}
	} else {
		for i := 0; i < full; i++ {
			*arena = append(*arena, fill...)
		}
		if len(remStr) > 0 {
			*arena = append(*arena, remStr...)
		}
	}
	if leftPad {
		*arena = append(*arena, s...)
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendInitcap(
	arena *[]byte,
	s string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" {
		return "", nil
	}
	newWord := true
	if isASCII(s) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar initcap workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		*arena = append(*arena, s...)
		dst := (*arena)[start:len(*arena)]
		for i, c := range dst {
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
				if newWord {
					if c >= 'a' && c <= 'z' {
						dst[i] = c - ('a' - 'A')
					}
					newWord = false
				} else if c >= 'A' && c <= 'Z' {
					dst[i] = c + ('a' - 'A')
				}
			} else {
				newWord = true
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
	scanNewWord := true
	for _, ch := range s {
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			if scanNewWord {
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToUpper(ch))))
				scanNewWord = false
			} else {
				need = saturatedBytes(need, int64(utf8.RuneLen(unicode.ToLower(ch))))
			}
		} else {
			need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
			scanNewWord = true
		}
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar initcap workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) {
			if newWord {
				*arena = utf8.AppendRune(*arena, unicode.ToUpper(ch))
				newWord = false
			} else {
				*arena = utf8.AppendRune(*arena, unicode.ToLower(ch))
			}
		} else {
			*arena = utf8.AppendRune(*arena, ch)
			newWord = true
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}

func appendTranslate(
	arena *[]byte,
	s, from, to string,
	intermediate *intermediateBudget,
	charge *int64,
) (string, error) {
	if s == "" || from == "" {
		return s, nil
	}
	if isASCII(s) && isASCII(from) && isASCII(to) {
		if err := reserveScalarArena(intermediate, charge, arena, int64(len(s)), "scalar translate workspace"); err != nil {
			return "", err
		}
		growScalarArena(arena, len(s))
		start := len(*arena)
		var tbl [128]int16
		for i := range tbl {
			tbl[i] = -1
		}
		for i := 0; i < len(from); i++ {
			ch := from[i]
			if tbl[ch] != -1 {
				continue
			}
			if i < len(to) {
				tbl[ch] = int16(to[i])
			} else {
				tbl[ch] = -2
			}
		}
		for i := 0; i < len(s); i++ {
			mapped := tbl[s[i]]
			if mapped == -2 {
				continue
			}
			if mapped >= 0 {
				*arena = append(*arena, byte(mapped))
			} else {
				*arena = append(*arena, s[i])
			}
		}
		return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
	}
	var need int64
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			need = saturatedBytes(need, int64(utf8.RuneLen(ch)))
			continue
		}
		ti := 0
		for _, tc := range to {
			if ti == matchIdx {
				need = saturatedBytes(need, int64(utf8.RuneLen(tc)))
				break
			}
			ti++
		}
	}
	if err := reserveScalarArena(intermediate, charge, arena, need, "scalar translate workspace"); err != nil {
		return "", err
	}
	growScalarArena(arena, int(need))
	start := len(*arena)
	for _, ch := range s {
		matchIdx := -1
		fi := 0
		for _, fc := range from {
			if fc == ch {
				matchIdx = fi
				break
			}
			fi++
		}
		if matchIdx < 0 {
			*arena = utf8.AppendRune(*arena, ch)
			continue
		}
		ti := 0
		found := false
		for _, tc := range to {
			if ti == matchIdx {
				*arena = utf8.AppendRune(*arena, tc)
				found = true
				break
			}
			ti++
		}
		if !found {
			// Deleted rune (matchIdx >= len(to runes)).
			continue
		}
	}
	return byteview.String((*arena)[start:len(*arena):len(*arena)]), nil
}
