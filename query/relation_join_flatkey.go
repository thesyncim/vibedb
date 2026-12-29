package query

import (
	"math/bits"

	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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

// skipFlatJSONContainer advances past a trusted '{'/']' container (ASCII +2).
func skipFlatJSONContainer(raw []byte, i int) int {
	var stack [64]byte
	if i >= len(raw) || (raw[i] != '{' && raw[i] != '[') {
		return -1
	}
	stack[0], i = raw[i]+2, i+1
	for sp := 1; i < len(raw); i++ {
		switch b := raw[i]; b {
		case '"':
			for i++; i < len(raw) && raw[i] != '"'; i++ {
				if raw[i] == '\\' {
					i++
				}
			}
			if i >= len(raw) {
				return -1
			}
		case '{', '[':
			if sp >= len(stack) {
				return -1
			}
			stack[sp], sp = b+2, sp+1
		case '}', ']':
			if sp == 0 || stack[sp-1] != b {
				return -1
			}
			if sp--; sp == 0 {
				return i + 1
			}
		}
	}
	return -1
}

// findFlatObjectKeyLastWins scans a trusted top-level JSON object for key
// without allocating; skips nested containers and falls back on escaped keys.
func findFlatObjectKeyLastWins(raw []byte, key string) (resolved []byte, found bool, ok bool) {
	n := len(raw)
	i := skipFlatJSONWS(raw, 0)
	if i >= n || raw[i] != '{' {
		return nil, false, false
	}
	i = skipFlatJSONWS(raw, i+1)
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
		for i = kStart; i < n && raw[i] != '"'; i++ {
			if raw[i] == '\\' {
				return nil, false, false
			}
		}
		if i >= n {
			return nil, false, false
		}
		match := i-kStart == keyLen && (keyLen == 0 || (raw[kStart] == keyFirst && string(raw[kStart:i]) == key))
		i = skipFlatJSONWS(raw, i+1)
		if i >= n || raw[i] != ':' {
			return nil, false, false
		}
		i = skipFlatJSONWS(raw, i+1)
		if i >= n {
			return nil, false, false
		}
		vStart := i
		switch raw[i] {
		case '{', '[':
			end := skipFlatJSONContainer(raw, i)
			if end < 0 {
				return nil, false, false
			}
			i = end
		case '"':
			for i++; i < n && raw[i] != '"'; i++ {
				if raw[i] == '\\' {
					i++
				}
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
		i = skipFlatJSONWS(raw, i)
		if i >= n {
			return nil, false, false
		}
		if raw[i] == ',' {
			i = skipFlatJSONWS(raw, i+1)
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
	if n == 0 || (raw[0] == '0' && n > 1) || (raw[0] == '-' && (n == 1 || raw[1] == '0' || n > 19)) || (raw[0] != '-' && n > 18) {
		return 0, false
	}
	return int64Spelling(byteview.String(raw))
}

const (
	relationJoinHashInit uint64 = 0x9e3779b97f4a7c15
	relationJoinHashMix  uint64 = 0x517cc1b727220a95
	relationJoinHashMul  uint64 = 0x9ddfea08eb382d69
)

func mixRelationJoinHash(hash, part uint64, i int) uint64 {
	hash ^= bits.RotateLeft64(part+uint64(i)*relationJoinHashMix, (i*17+11)&63)
	return hash * relationJoinHashMul
}

func classifyInt64Scalar(raw vibejson.RawValue, text *[]byte) (key int64, isNull, ok bool, fallback scalar) {
	*text = (*text)[:0]
	s := classifyRawInto(raw, text)
	if s.kind == kindNull {
		return 0, true, false, s
	}
	if s.kind == kindNumber && s.isInt {
		return s.ival, false, true, scalar{}
	}
	return 0, false, false, s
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
		if iv, intOK := int64Spelling(byteview.String(resolved)); intOK {
			return iv, false, true, scalar{}, nil
		}
		if len(resolved) == 4 && string(resolved) == "null" {
			return 0, true, false, scalar{kind: kindNull}, nil
		}
		k, null, isInt, fb := classifyInt64Scalar(vibejson.RawValue{Src: resolved}, text)
		return k, null, isInt, fb, nil
	}
	rawResolved, found, err := path.suffix.GetRawTrusted(raw)
	if err != nil {
		return 0, false, false, scalar{}, err
	}
	if !found {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	k, null, isInt, fb := classifyInt64Scalar(rawResolved, text)
	return k, null, isInt, fb, nil
}

// readRelationJoinInt64 reads row's single join-key value from spool, taking
// the inline root-cell and flat-object int64 fast paths before falling back to
// a general scalar.
func readRelationJoinInt64(
	spool *relationSpool,
	path relationJoinPath,
	row int,
	useRoot bool,
	col []spoolCell,
	owner *relationSpool,
	text *[]byte,
) (key int64, isNull, keyOK bool, val scalar, err error) {
	if useRoot {
		c := col[row]
		if c.flags&spoolFlagExternal == 0 {
			k := c.kind()
			if k == kindNull {
				return 0, true, false, scalar{}, nil
			}
			if k == kindNumber && c.isInt() {
				return c.ival, false, true, scalar{}, nil
			}
		}
		val = owner.scalarOf(c)
	} else if path.singleKeyOK {
		return spool.joinPathInt64Fast(row, path, text)
	} else {
		*text = (*text)[:0]
		val, err = spool.joinPathScalar(row, path, text)
		if err != nil {
			return 0, false, false, scalar{}, err
		}
	}
	if val.kind == kindNull {
		return 0, true, false, val, nil
	}
	if val.kind == kindNumber && val.isInt {
		return val.ival, false, true, val, nil
	}
	return 0, false, false, val, nil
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

func (j *statementRelationJoin) hashStageRowInto(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	fromRight bool,
	build bool,
	probeOut []scalar,
	text *[]byte,
) (uint64, bool, error) {
	hash := relationJoinHashInit
	known := true
	for i := range stage.keys {
		path := stage.keys[i].right
		spool := right
		if !fromRight {
			path = stage.keys[i].left
			spool = left
		}
		var value scalar
		if probeOut != nil && path.root && spool != nil && path.column >= 0 && path.column < len(spool.columns) && row >= 0 && row < spool.rows {
			value = spool.scalarAt(path.column, row)
		} else {
			if probeOut == nil {
				*text = (*text)[:0]
			}
			var err error
			value, err = spool.joinPathScalar(row, path, text)
			if err != nil {
				return 0, false, err
			}
		}
		if probeOut != nil {
			probeOut[i] = value
		}
		if value.kind == kindNull {
			known = false
			continue
		}
		if build {
			j.keyKinds[i] |= uint8(1) << value.kind
		} else if err := validateRelationJoinKeyDomains(
			stage.keySemAt(i),
			stage.keyPositions[i], stage.keyReversed[i],
			j.keyKinds[i], value, fromRight,
		); err != nil {
			return 0, false, err
		}
		hash = mixRelationJoinHash(hash, hashSemanticValue(j.seed, stage.keySemAt(i), value), i)
	}
	return hash, known, nil
}

func (j *statementRelationJoin) probeHashInto(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	probeRight bool,
	probeOut []scalar,
) (uint64, bool, error) {
	j.probeText = j.probeText[:0]
	return j.hashStageRowInto(stage, left, right, row, probeRight, false, probeOut, &j.probeText)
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
		if sem == semanticDefault {
			if matched, decided := matchExactPrimitiveScalar(bv, pv); decided {
				if !matched {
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
