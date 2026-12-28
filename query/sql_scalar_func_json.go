package query

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

var errJSONStop = errors.New("json stop")

var jsonNullLiteral = []byte("null")

func (r *statementScalar) evalJSONNonStrictFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
) (statementScalarValue, error) {
	switch name {
	case "json_build_array", "jsonb_build_array":
		var need int64 = 2
		for i, idx := range argIdx {
			if i > 0 {
				need = saturatedBytes(need, 1)
			}
			need = saturatedBytes(need, scalarJSONEncodedLen(r.values[idx]))
		}
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar json_build_array workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, '[')
		for i, idx := range argIdx {
			if i > 0 {
				*arena = append(*arena, ',')
			}
			*arena = appendScalarJSON(*arena, r.values[idx])
		}
		*arena = append(*arena, ']')
		return arenaJSONValue(arena, start), nil
	case "json_build_object", "jsonb_build_object":
		if argc%2 != 0 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires an even number of arguments", ErrScalarType, name)
		}
		nPairs := argc / 2
		if name == "jsonb_build_object" && nPairs > 1 {
			var keyStack [16]string
			var keys []string
			if nPairs <= len(keyStack) {
				keys = keyStack[:nPairs]
			} else {
				keys = make([]string, nPairs)
			}
			for i := 0; i < nPairs; i++ {
				k := r.values[argIdx[i*2]]
				if k.isNull() {
					return statementScalarValue{}, fmt.Errorf("%w: %s key must not be null", ErrScalarType, name)
				}
				if k.value.kind == kindString {
					keys[i] = k.value.sval
				} else {
					kLen := scalarDisplayLen(k)
					if err := intermediate.reserveScalarArena(intermediateCharge, arena, kLen, "scalar jsonb_build_object workspace"); err != nil {
						return statementScalarValue{}, err
					}
					growScalarArena(arena, int(kLen))
					ks := len(*arena)
					*arena = appendScalarDisplay(*arena, k)
					keys[i] = byteview.String((*arena)[ks:len(*arena):len(*arena)])
				}
			}
			var need int64 = 2
			var dupMask uint64
			wroteCount := false
			for i := 0; i < nPairs; i++ {
				dup := false
				for j := i + 1; j < nPairs; j++ {
					if keys[j] == keys[i] {
						dup = true
						break
					}
				}
				if dup {
					if i < 64 {
						dupMask |= uint64(1) << uint(i)
					}
					continue
				}
				if wroteCount {
					need = saturatedBytes(need, 1)
				}
				wroteCount = true
				need = saturatedBytes(need, jsonStringEncodedLen(keys[i]))
				need = saturatedBytes(need, 1)
				need = saturatedBytes(need, scalarJSONEncodedLen(r.values[argIdx[i*2+1]]))
			}
			if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar jsonb_build_object workspace"); err != nil {
				return statementScalarValue{}, err
			}
			growScalarArena(arena, int(need))
			start := len(*arena)
			*arena = append(*arena, '{')
			wrote := false
			for i := 0; i < nPairs; i++ {
				var dup bool
				if i < 64 {
					dup = dupMask&(uint64(1)<<uint(i)) != 0
				} else {
					for j := i + 1; j < nPairs; j++ {
						if keys[j] == keys[i] {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				if wrote {
					*arena = append(*arena, ',')
				}
				wrote = true
				*arena = appendJSONString(*arena, keys[i])
				*arena = append(*arena, ':')
				*arena = appendScalarJSON(*arena, r.values[argIdx[i*2+1]])
			}
			*arena = append(*arena, '}')
			return arenaJSONValue(arena, start), nil
		}
		var need int64 = 2
		for i := 0; i < argc; i += 2 {
			k := r.values[argIdx[i]]
			if k.isNull() {
				return statementScalarValue{}, fmt.Errorf("%w: %s key must not be null", ErrScalarType, name)
			}
			if i > 0 {
				need = saturatedBytes(need, 1)
			}
			need = saturatedBytes(need, scalarDisplayJSONStringLen(k))
			need = saturatedBytes(need, 1)
			need = saturatedBytes(need, scalarJSONEncodedLen(r.values[argIdx[i+1]]))
		}
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar json_build_object workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = append(*arena, '{')
		for i := 0; i < argc; i += 2 {
			k := r.values[argIdx[i]]
			if i > 0 {
				*arena = append(*arena, ',')
			}
			if k.value.kind == kindString {
				*arena = appendJSONString(*arena, k.value.sval)
			} else if (k.direct || k.exact) && len(k.cell.raw) != 0 {
				*arena = appendJSONString(*arena, byteview.String(k.cell.raw))
			} else {
				var kbuf [64]byte
				kb := appendScalarDisplay(kbuf[:0], k)
				*arena = appendJSONString(*arena, byteview.String(kb))
			}
			*arena = append(*arena, ':')
			*arena = appendScalarJSON(*arena, r.values[argIdx[i+1]])
		}
		*arena = append(*arena, '}')
		return arenaJSONValue(arena, start), nil
	case "to_json", "to_jsonb":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		need := scalarJSONEncodedLen(r.values[argIdx[0]])
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar to_json workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendScalarJSON(*arena, r.values[argIdx[0]])
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar to_json workspace")
	case "json_typeof", "jsonb_typeof":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		v := r.values[argIdx[0]]
		if v.isNull() {
			return nullScalarValue(), nil
		}
		return statementScalarValue{value: scalar{kind: kindString, sval: scalarJSONTypeOf(v)}}, nil
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func (r *statementScalar) evalJSONFunc(
	name string,
	argIdx []int32,
	argc int,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
	switch name {
	case "json_array_length", "jsonb_array_length":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		raw := scalarJSONBytes(r.values[argIdx[0]], arena)
		var count int64
		if err := vibejson.EachArray(raw, func(_ int, _ vibejson.RawValue) error {
			count++
			return nil
		}); err != nil {
			return statementScalarValue{}, fmt.Errorf("%w: %s expects a JSON array", ErrScalarType, name)
		}
		return statementScalarValue{value: arenaIntScalar(arena, count)}, nil
	case "json_extract_path", "jsonb_extract_path", "json_extract_path_text", "jsonb_extract_path_text":
		if argc < 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires at least 1 argument", ErrScalarType, name)
		}
		rawBytes, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar json_extract_path workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		raw := trimASCIIBytes(rawBytes)
		if !vibejson.Valid(raw) {
			return nullScalarValue(), nil
		}
		cur := vibejson.RawValue{Src: raw}
		for _, pathIdx := range argIdx[1:] {
			key, err := requireStringArg(name, r.values[pathIdx])
			if err != nil {
				return statementScalarValue{}, err
			}
			switch cur.Kind() {
			case document.Object:
				var next vibejson.RawValue
				found := false
				if err := vibejson.EachObject(cur.Bytes(), func(k string, v vibejson.RawValue) error {
					if k == key {
						next = v
						found = true
					}
					return nil
				}); err != nil || !found {
					return nullScalarValue(), nil
				}
				cur = next
			case document.Array:
				idx, ok := parseASCIIInt(key)
				if !ok || idx < 0 {
					return nullScalarValue(), nil
				}
				var next vibejson.RawValue
				found := false
				if err := vibejson.EachArray(cur.Bytes(), func(i int, v vibejson.RawValue) error {
					if i == idx {
						next = v
						found = true
						return errJSONStop
					}
					return nil
				}); (err != nil && !errors.Is(err, errJSONStop)) || !found {
					return nullScalarValue(), nil
				}
				cur = next
			default:
				return nullScalarValue(), nil
			}
		}
		if cur.IsNull() {
			if strings.HasSuffix(name, "_text") {
				return nullScalarValue(), nil
			}
			return statementScalarValue{
				value: scalar{kind: kindNull, raw: jsonNullLiteral},
				cell:  Cell{kind: TypeNull, raw: jsonNullLiteral},
				exact: true,
			}, nil
		}
		if strings.HasSuffix(name, "_text") {
			if cur.Kind() == document.String {
				if content, clean := cur.StringBytes(); clean {
					return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(content)}}, nil
				}
				curBytes := cur.Bytes()
				if err := intermediate.reserveScalarArena(intermediateCharge, arena, int64(len(curBytes)), "scalar json_extract_path workspace"); err != nil {
					return statementScalarValue{}, err
				}
				start := len(*arena)
				var ok bool
				var err error
				*arena, ok, err = cur.AppendText(*arena)
				if !ok || err != nil {
					*arena = append(*arena, curBytes...)
				}
				return arenaStringValue(arena, start), nil
			}
			return statementScalarValue{value: scalar{kind: kindString, sval: byteview.String(cur.Bytes())}}, nil
		}
		curBytes := cur.Bytes()
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, int64(len(curBytes)), "scalar json_extract_path workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, len(curBytes))
		start := len(*arena)
		*arena = append(*arena, curBytes...)
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar json_extract_path workspace")
	case "json_strip_nulls", "jsonb_strip_nulls":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 1 argument", ErrScalarType, name)
		}
		rawBytes, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar json_strip_nulls workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		raw := trimASCIIBytes(rawBytes)
		if err := vibejson.Validate(raw); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		if err := appendStripJSONNulls(arena, vibejson.RawValue{Src: raw}, intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar json_strip_nulls workspace")
	case "jsonb_pretty":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: jsonb_pretty requires 1 argument", ErrScalarType)
		}
		raw, err := scalarJSONBytesBounded(r.values[argIdx[0]], arena, intermediate, intermediateCharge, "scalar jsonb_pretty workspace")
		if err != nil {
			return statementScalarValue{}, err
		}
		if err := vibejson.Validate(raw); err != nil {
			return statementScalarValue{}, err
		}
		need := jsonPrettyUpperBound(raw)
		if err := intermediate.reserveScalarArena(intermediateCharge, arena, need, "scalar jsonb_pretty workspace"); err != nil {
			return statementScalarValue{}, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena, err = vibejson.AppendIndent(*arena, raw, "", "    ")
		if err != nil {
			return statementScalarValue{}, err
		}
		return arenaStringValue(arena, start), nil
	case "jsonb_set", "json_set":
		if argc < 3 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: %s requires 3 or 4 arguments", ErrScalarType, name)
		}
		targetRaw, err := scalarJSONSetTarget(r.values[argIdx[0]], arena, intermediate, intermediateCharge)
		if err != nil {
			if isScalarControlErr(err) {
				return statementScalarValue{}, err
			}
			return statementScalarValue{}, fmt.Errorf("%w: %s target is not valid JSON", ErrScalarType, name)
		}
		pathStr, err := requireStringArg(name, r.values[argIdx[1]])
		if err != nil {
			return statementScalarValue{}, err
		}
		var pathBuf [16]string
		segments, err := parsePGJSONPathInto(pathStr, pathBuf[:0], arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		newValRaw, err := scalarJSONSetValue(r.values[argIdx[2]], arena, intermediate, intermediateCharge)
		if err != nil {
			return statementScalarValue{}, err
		}
		createMissing := true
		if argc == 4 && r.values[argIdx[3]].value.kind == kindBool {
			createMissing = r.values[argIdx[3]].value.bval
		}
		start := len(*arena)
		if err := appendJSONSetPath(arena, vibejson.RawValue{Src: targetRaw}, segments, newValRaw, createMissing, intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		return arenaJSONValueBounded(arena, start, intermediate, intermediateCharge, "scalar jsonb_set workspace")
	default:
		return r.evalExtOrCustomFunc(name, argIdx, arena)
	}
}

func jsonPrettyUpperBound(raw []byte) int64 {
	total := int64(len(raw))
	var depth int64
	inString := false
	escaped := false
	for _, b := range raw {
		if inString {
			if escaped {
				escaped = false
			} else if b == '\\' {
				escaped = true
			} else if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		case ',':
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		case ':':
			total = saturatedBytes(total, 1)
		case '}', ']':
			if depth > 0 {
				depth--
			}
			total = saturatedBytes(total, saturatedBytes(1, saturatedProduct(depth, 4)))
		}
	}
	return total
}

func parsePGJSONPathInto(
	s string,
	dst []string,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]string, error) {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
		inner := s[1 : len(s)-1]
		if inner == "" {
			return dst, nil
		}
		rem := inner
		for {
			idx := strings.IndexByte(rem, ',')
			var part string
			if idx < 0 {
				part = rem
			} else {
				part = rem[:idx]
			}
			part = strings.Trim(strings.TrimSpace(part), `"`)
			dst = append(dst, part)
			if idx < 0 {
				break
			}
			rem = rem[idx+1:]
		}
		return dst, nil
	}
	if len(s) >= 2 && s[0] == '[' && s[len(s)-1] == ']' {
		baseLen := len(dst)
		var controlErr error
		err := vibejson.EachArray(byteview.Bytes(s), func(_ int, elem vibejson.RawValue) error {
			if elem.Kind() != document.String {
				return ErrScalarType
			}
			if content, clean := elem.StringBytes(); clean {
				dst = append(dst, byteview.String(content))
				return nil
			}
			if err := intermediate.reserveScalarArena(charge, arena, int64(len(elem.Bytes())), "scalar jsonb_set workspace"); err != nil {
				controlErr = err
				return err
			}
			start := len(*arena)
			var ok bool
			var decErr error
			*arena, ok, decErr = elem.AppendText(*arena)
			if !ok || decErr != nil {
				return ErrScalarType
			}
			dst = append(dst, byteview.String((*arena)[start:len(*arena):len(*arena)]))
			return nil
		})
		if controlErr != nil {
			return nil, controlErr
		}
		if err == nil {
			return dst, nil
		}
		dst = dst[:baseLen]
	}
	if s == "" {
		return dst, nil
	}
	return append(dst, s), nil
}

func trimASCIIBytes(b []byte) []byte {
	start := 0
	for start < len(b) && isASCIISpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isASCIISpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func scalarJSONSetTarget(
	v statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]byte, error) {
	const resource = "scalar jsonb_set workspace"
	if !v.direct && !v.exact && v.value.kind == kindString {
		trimmed := strings.TrimSpace(v.value.sval)
		if len(trimmed) > 0 && vibejson.Valid(byteview.Bytes(trimmed)) {
			return byteview.Bytes(trimmed), nil
		}
		need := jsonStringEncodedLen(v.value.sval)
		if err := intermediate.reserveScalarArena(charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, v.value.sval)
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	rawBytes, err := scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
	if err != nil {
		return nil, err
	}
	raw := trimASCIIBytes(rawBytes)
	if err := vibejson.Validate(raw); err != nil {
		return nil, err
	}
	rv := vibejson.RawValue{Src: raw}
	if rv.Kind() == document.String {
		if content, clean := rv.StringBytes(); clean {
			trimmed := trimASCIIBytes(content)
			if len(trimmed) > 0 && vibejson.Valid(trimmed) {
				return trimmed, nil
			}
		} else {
			if err := intermediate.reserveScalarArena(charge, arena, int64(len(raw)), resource); err != nil {
				return nil, err
			}
			start := len(*arena)
			if decoded, ok, err := rv.AppendText(*arena); ok && err == nil {
				*arena = decoded
				cand := trimASCIIBytes((*arena)[start:len(*arena):len(*arena)])
				if len(cand) > 0 && vibejson.Valid(cand) {
					return cand, nil
				}
			}
		}
	}
	return raw, nil
}

func scalarJSONSetValue(
	v statementScalarValue,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]byte, error) {
	const resource = "scalar jsonb_set workspace"
	if v.direct || v.exact {
		raw, err := scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
		if err != nil {
			return nil, err
		}
		if vibejson.Valid(raw) {
			return raw, nil
		}
		need := jsonStringEncodedLen(byteview.String(raw))
		if err := intermediate.reserveScalarArena(charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, byteview.String(raw))
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	if v.value.kind == kindString {
		if vibejson.Valid(byteview.Bytes(v.value.sval)) {
			return byteview.Bytes(v.value.sval), nil
		}
		need := jsonStringEncodedLen(v.value.sval)
		if err := intermediate.reserveScalarArena(charge, arena, need, resource); err != nil {
			return nil, err
		}
		growScalarArena(arena, int(need))
		start := len(*arena)
		*arena = appendJSONString(*arena, v.value.sval)
		return (*arena)[start:len(*arena):len(*arena)], nil
	}
	return scalarJSONBytesBounded(v, arena, intermediate, charge, resource)
}

func appendJSONSetPath(
	arena *[]byte,
	target vibejson.RawValue,
	path []string,
	newVal []byte,
	createMissing bool,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) error {
	const resource = "scalar jsonb_set workspace"
	if len(path) == 0 {
		if err := intermediate.reserveScalarArena(charge, arena, int64(len(newVal)), resource); err != nil {
			return err
		}
		*arena = append(*arena, newVal...)
		return nil
	}
	key := path[0]
	switch target.Kind() {
	case document.Object:
		if err := intermediate.reserveScalarArena(charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '{')
		first := true
		found := false
		count := 0
		err := vibejson.EachObject(target.Bytes(), func(k string, v vibejson.RawValue) error {
			if err := cancel.checkpoint(count); err != nil {
				return err
			}
			count++
			keyBytes := saturatedBytes(jsonStringEncodedLen(k), 2)
			if err := intermediate.reserveScalarArena(charge, arena, keyBytes, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			first = false
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			if k == key {
				found = true
				if len(path) == 1 {
					if err := intermediate.reserveScalarArena(charge, arena, int64(len(newVal)), resource); err != nil {
						return err
					}
					*arena = append(*arena, newVal...)
					return nil
				}
				return appendJSONSetPath(arena, v, path[1:], newVal, createMissing, intermediate, charge, cancel)
			}
			vb := v.Bytes()
			if err := intermediate.reserveScalarArena(charge, arena, int64(len(vb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, vb...)
			return nil
		})
		if err != nil {
			return err
		}
		if !found && createMissing && len(path) == 1 {
			add := saturatedBytes(saturatedBytes(jsonStringEncodedLen(key), 2), int64(len(newVal)))
			if err := intermediate.reserveScalarArena(charge, arena, add, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, key)
			*arena = append(*arena, ':')
			*arena = append(*arena, newVal...)
		}
		*arena = append(*arena, '}')
		return nil
	case document.Array:
		idx, ok := parseASCIIInt(key)
		if !ok {
			tb := target.Bytes()
			if err := intermediate.reserveScalarArena(charge, arena, int64(len(tb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, tb...)
			return nil
		}
		arrLen := 0
		if err := vibejson.EachArray(target.Bytes(), func(_ int, _ vibejson.RawValue) error {
			arrLen++
			return nil
		}); err != nil {
			return err
		}
		if idx < 0 {
			idx = arrLen + idx
		}
		if idx < 0 || idx >= arrLen {
			if !createMissing || len(path) != 1 {
				tb := target.Bytes()
				if err := intermediate.reserveScalarArena(charge, arena, int64(len(tb)), resource); err != nil {
					return err
				}
				*arena = append(*arena, tb...)
				return nil
			}
			if err := intermediate.reserveScalarArena(charge, arena, saturatedBytes(int64(len(newVal)), 3), resource); err != nil {
				return err
			}
			*arena = append(*arena, '[')
			first := true
			if idx < 0 {
				*arena = append(*arena, newVal...)
				first = false
			}
			if err := vibejson.EachArray(target.Bytes(), func(i int, v vibejson.RawValue) error {
				if err := cancel.checkpoint(i); err != nil {
					return err
				}
				vb := v.Bytes()
				if err := intermediate.reserveScalarArena(charge, arena, saturatedBytes(int64(len(vb)), 1), resource); err != nil {
					return err
				}
				if !first {
					*arena = append(*arena, ',')
				}
				first = false
				*arena = append(*arena, vb...)
				return nil
			}); err != nil {
				return err
			}
			if idx >= arrLen {
				if !first {
					*arena = append(*arena, ',')
				}
				*arena = append(*arena, newVal...)
			}
			*arena = append(*arena, ']')
			return nil
		}
		if err := intermediate.reserveScalarArena(charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '[')
		err := vibejson.EachArray(target.Bytes(), func(i int, v vibejson.RawValue) error {
			if err := cancel.checkpoint(i); err != nil {
				return err
			}
			if i > 0 {
				if err := intermediate.reserveScalarArena(charge, arena, 1, resource); err != nil {
					return err
				}
				*arena = append(*arena, ',')
			}
			if i == idx {
				if len(path) == 1 {
					if err := intermediate.reserveScalarArena(charge, arena, int64(len(newVal)), resource); err != nil {
						return err
					}
					*arena = append(*arena, newVal...)
					return nil
				}
				return appendJSONSetPath(arena, v, path[1:], newVal, createMissing, intermediate, charge, cancel)
			}
			vb := v.Bytes()
			if err := intermediate.reserveScalarArena(charge, arena, int64(len(vb)), resource); err != nil {
				return err
			}
			*arena = append(*arena, vb...)
			return nil
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, ']')
		return nil
	default:
		tb := target.Bytes()
		if err := intermediate.reserveScalarArena(charge, arena, int64(len(tb)), resource); err != nil {
			return err
		}
		*arena = append(*arena, tb...)
		return nil
	}
}

func appendStripJSONNulls(
	arena *[]byte,
	raw vibejson.RawValue,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) error {
	const resource = "scalar json_strip_nulls workspace"
	switch raw.Kind() {
	case document.Object:
		if err := intermediate.reserveScalarArena(charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '{')
		first := true
		count := 0
		err := vibejson.EachObject(raw.Bytes(), func(k string, v vibejson.RawValue) error {
			if err := cancel.checkpoint(count); err != nil {
				return err
			}
			count++
			if v.IsNull() {
				return nil
			}
			add := saturatedBytes(jsonStringEncodedLen(k), 2)
			if err := intermediate.reserveScalarArena(charge, arena, add, resource); err != nil {
				return err
			}
			if !first {
				*arena = append(*arena, ',')
			}
			first = false
			*arena = appendJSONString(*arena, k)
			*arena = append(*arena, ':')
			return appendStripJSONNulls(arena, v, intermediate, charge, cancel)
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, '}')
		return nil
	case document.Array:
		if err := intermediate.reserveScalarArena(charge, arena, 2, resource); err != nil {
			return err
		}
		*arena = append(*arena, '[')
		err := vibejson.EachArray(raw.Bytes(), func(i int, v vibejson.RawValue) error {
			if err := cancel.checkpoint(i); err != nil {
				return err
			}
			if i > 0 {
				if err := intermediate.reserveScalarArena(charge, arena, 1, resource); err != nil {
					return err
				}
				*arena = append(*arena, ',')
			}
			return appendStripJSONNulls(arena, v, intermediate, charge, cancel)
		})
		if err != nil {
			return err
		}
		*arena = append(*arena, ']')
		return nil
	default:
		rb := raw.Bytes()
		if err := intermediate.reserveScalarArena(charge, arena, int64(len(rb)), resource); err != nil {
			return err
		}
		*arena = append(*arena, rb...)
		return nil
	}
}

func jsonTypeFromRaw(raw []byte) string {
	for _, b := range raw {
		if isASCIISpace(b) {
			continue
		}
		switch b {
		case '{':
			return "object"
		case '[':
			return "array"
		case '"':
			return "string"
		case 't', 'f':
			return "boolean"
		case 'n':
			return "null"
		default:
			return "number"
		}
	}
	return "null"
}

func scalarJSONTypeOf(v statementScalarValue) string {
	if v.direct || v.exact {
		switch v.cell.kind {
		case TypeNull:
			return "null"
		case TypeBool:
			return "boolean"
		case TypeNumber:
			return "number"
		case TypeString:
			return "string"
		default:
			return jsonTypeFromRaw(v.cell.raw)
		}
	}
	switch v.value.kind {
	case kindString:
		return "string"
	case kindBool:
		return "boolean"
	case kindNumber:
		return "number"
	case kindNull:
		return "null"
	default:
		return jsonTypeFromRaw(v.value.raw)
	}
}
