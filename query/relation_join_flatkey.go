package query

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson"
)

func flatJSONKeyEligible(key string) bool {
	for i := 0; i < len(key); i++ {
		b := key[i]
		if b < 0x20 || b == '"' || b == '\\' || b == '/' || b == '~' {
			return false
		}
	}
	return true
}

func skipFlatJSONWS(raw []byte, i int) int {
	for i < len(raw) {
		b := raw[i]
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			break
		}
		i++
	}
	return i
}

// findFlatObjectKeyLastWins scans a trusted top-level JSON object for key
// without allocating or constructing a vibejson trustedSeeker. It enforces
// exact last-wins duplicate-key semantics and returns ok=false on nested
// containers, escaped keys, or unexpected syntax so callers fall back to
// CompiledPointer.GetRawTrusted.
func findFlatObjectKeyLastWins(raw []byte, key string) (resolved []byte, found bool, ok bool) {
	n := len(raw)
	i := 0
	if i < n && raw[i] <= ' ' {
		i = skipFlatJSONWS(raw, i)
	}
	if i >= n || raw[i] != '{' {
		return nil, false, false
	}
	i++
	if i < n && raw[i] <= ' ' {
		i = skipFlatJSONWS(raw, i)
	}
	if i < n && raw[i] == '}' {
		return nil, false, true
	}
	keyLen := len(key)
	var keyFirst byte
	if keyLen > 0 {
		keyFirst = key[0]
	}
	for {
		if i >= n || raw[i] != '"' {
			return nil, false, false
		}
		kStart := i + 1
		i = kStart
		for i < n {
			b := raw[i]
			if b == '"' {
				break
			}
			if b == '\\' {
				return nil, false, false
			}
			i++
		}
		if i >= n {
			return nil, false, false
		}
		match := i-kStart == keyLen && (keyLen == 0 || (raw[kStart] == keyFirst && string(raw[kStart:i]) == key))
		i++
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n || raw[i] != ':' {
			return nil, false, false
		}
		i++
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n {
			return nil, false, false
		}
		vStart := i
		switch raw[i] {
		case '{', '[':
			return nil, false, false
		case '"':
			i++
			for i < n {
				b := raw[i]
				if b == '"' {
					break
				}
				if b == '\\' {
					i += 2
					continue
				}
				i++
			}
			if i >= n {
				return nil, false, false
			}
			i++
		default:
			for i < n {
				b := raw[i]
				if b == ',' || b == '}' {
					break
				}
				if b <= ' ' {
					if b == ' ' || b == '\t' || b == '\r' || b == '\n' {
						break
					}
				} else if b == '{' || b == '[' || b == ']' || b == '"' {
					return nil, false, false
				}
				i++
			}
		}
		if match {
			resolved = raw[vStart:i]
			found = true
		}
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n {
			return nil, false, false
		}
		if raw[i] == ',' {
			i++
			if i < n && raw[i] <= ' ' {
				i = skipFlatJSONWS(raw, i)
			}
			continue
		}
		if raw[i] == '}' {
			return resolved, found, true
		}
		return nil, false, false
	}
}

func parseFastJSONInt64(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 || n > 19 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
		if i >= n || raw[i] == '0' {
			return 0, false
		}
	} else if n > 1 && raw[0] == '0' {
		return 0, false
	}
	if n-i > 18 {
		return 0, false
	}
	var v int64
	for ; i < n; i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + int64(d)
	}
	if neg {
		return -v, true
	}
	return v, true
}

func (spool *relationSpool) joinPathInt64Fast(
	row int,
	path relationJoinPath,
	text *[]byte,
) (key int64, isNull bool, ok bool, fallback scalar, err error) {
	if spool == nil || path.column < 0 || path.column >= len(spool.columns) ||
		row < 0 || row >= spool.rows {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	root := spool.scalarAt(path.column, row)
	raw := root.raw
	if len(raw) == 0 {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	resolved, found, flatOK := findFlatObjectKeyLastWins(raw, path.spec[1:])
	if flatOK {
		if !found {
			return 0, true, false, scalar{kind: kindNull}, nil
		}
		if iv, intOK := parseFastJSONInt64(resolved); intOK {
			return iv, false, true, scalar{}, nil
		}
		if len(resolved) == 4 && string(resolved) == "null" {
			return 0, true, false, scalar{kind: kindNull}, nil
		}
		*text = (*text)[:0]
		s := classifyRawInto(vibejson.RawValue{Src: resolved}, text)
		if s.kind == kindNull {
			return 0, true, false, s, nil
		}
		if s.kind == kindNumber && s.isInt {
			return s.ival, false, true, scalar{}, nil
		}
		return 0, false, false, s, nil
	}
	*text = (*text)[:0]
	rawResolved, found, err := path.suffix.GetRawTrusted(raw)
	if err != nil {
		return 0, false, false, scalar{}, err
	}
	if !found {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	s := classifyRawInto(rawResolved, text)
	if s.kind == kindNull {
		return 0, true, false, s, nil
	}
	if s.kind == kindNumber && s.isInt {
		return s.ival, false, true, scalar{}, nil
	}
	return 0, false, false, s, nil
}

func (spool *relationSpool) joinPathScalar(
	row int,
	path relationJoinPath,
	text *[]byte,
) (scalar, error) {
	if spool == nil || path.column < 0 || path.column >= len(spool.columns) ||
		row < 0 || row >= spool.rows {
		return scalar{kind: kindNull}, nil
	}
	root := spool.scalarAt(path.column, row)
	if path.root {
		return root, nil
	}
	raw := root.raw
	if len(raw) == 0 {
		return scalar{kind: kindNull}, nil
	}
	if path.singleKeyOK {
		if resolved, found, ok := findFlatObjectKeyLastWins(raw, path.spec[1:]); ok {
			if !found {
				return scalar{kind: kindNull}, nil
			}
			return classifyRawInto(vibejson.RawValue{Src: resolved}, text), nil
		}
	}
	resolved, ok, err := path.suffix.GetRawTrusted(raw)
	if err != nil {
		return scalar{}, err
	}
	if !ok {
		return scalar{kind: kindNull}, nil
	}
	return classifyRawInto(resolved, text), nil
}

func scalarExactInt64(v scalar) (int64, bool) {
	if v.kind != kindNumber {
		return 0, false
	}
	if v.isInt {
		return v.ival, true
	}
	if len(v.num) == 0 {
		return 0, false
	}
	if iv, ok := parseExactInt64JSON(v.num); ok {
		return iv, true
	}
	d := filterterm.ParseDecimal(v.num)
	return decimalToExactInt64(&d)
}

func (j *statementRelationJoin) probeHashInto(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	probeRight bool,
	probeOut []scalar,
) (uint64, bool, error) {
	j.probeText = j.probeText[:0]
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i := range stage.keys {
		path := stage.keys[i].right
		spool := right
		if !probeRight {
			path = stage.keys[i].left
			spool = left
		}
		var value scalar
		if path.root && spool != nil && path.column >= 0 && path.column < len(spool.columns) && row >= 0 && row < spool.rows {
			value = spool.scalarAt(path.column, row)
		} else {
			var err error
			value, err = spool.joinPathScalar(row, path, &j.probeText)
			if err != nil {
				return 0, false, err
			}
		}
		probeOut[i] = value
		if value.kind == kindNull {
			known = false
			continue
		}
		if err := validateRelationJoinKeyDomains(
			stage.keySemAt(i),
			stage.keyPositions[i], stage.keyReversed[i],
			j.keyKinds[i], value, probeRight,
		); err != nil {
			return 0, false, err
		}
		part := hashSemanticValue(j.seed, stage.keySemAt(i), value)
		hash ^= bits.RotateLeft64(part+uint64(i)*0x517cc1b727220a95, (i*17+11)&63)
		hash *= 0x9ddfea08eb382d69
	}
	return hash, known, nil
}

func (j *statementRelationJoin) keysMatchCachedProbe(
	stage *relationJoinStage,
	buildSpool *relationSpool,
	buildRow int,
	probeRight bool,
	probeKeys []scalar,
) (bool, error) {
	for i := range stage.keys {
		var buildPath relationJoinPath
		if probeRight {
			buildPath = stage.keys[i].left
		} else {
			buildPath = stage.keys[i].right
		}
		var bv scalar
		if buildPath.root && buildSpool != nil && buildPath.column >= 0 && buildPath.column < len(buildSpool.columns) && buildRow >= 0 && buildRow < buildSpool.rows {
			bv = buildSpool.scalarAt(buildPath.column, buildRow)
		} else {
			j.rightText = j.rightText[:0]
			var err error
			bv, err = buildSpool.joinPathScalar(buildRow, buildPath, &j.rightText)
			if err != nil {
				return false, err
			}
		}
		pv := probeKeys[i]
		sem := stage.keySemAt(i)
		// Fast exact equality for matching primitive kinds (domains already
		// validated during probeHashInto; kindContainer still falls through).
		if sem == semanticDefault && bv.kind == pv.kind {
			switch bv.kind {
			case kindNumber:
				if bv.isInt && pv.isInt {
					if bv.ival != pv.ival {
						return false, nil
					}
					continue
				}
			case kindString:
				if bv.sval != pv.sval {
					return false, nil
				}
				continue
			case kindBool:
				if bv.bval != pv.bval {
					return false, nil
				}
				continue
			}
		}
		var leftValue, rightValue scalar
		if probeRight {
			leftValue, rightValue = bv, pv
		} else {
			leftValue, rightValue = pv, bv
		}
		if stage.keyReversed[i] {
			leftValue, rightValue = rightValue, leftValue
		}
		value, err := compareSQLPathScalarsSemantic(
			sem, stage.keyPositions[i], leftValue, Eq, rightValue,
		)
		if err != nil {
			return false, err
		}
		if value != triTrue {
			return false, nil
		}
	}
	return true, nil
}
