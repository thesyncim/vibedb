package driver

import (
	"bytes"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
)

type scalarKind uint8

const (
	scalarNone scalarKind = iota
	scalarBool
	scalarNumber
	scalarString
)

type scalarBound struct {
	kind        scalarKind
	boolV       bool
	intV        int64
	isInt       bool
	rawPending  bool
	rawUnquoted bool
	decScale    int8
	floatV      float64
	raw         []byte
}

func (b *scalarBound) materializeRaw() {
	if !b.rawPending && !b.rawUnquoted {
		return
	}
	if b.rawUnquoted {
		quoted := appendColumnarJSONString(make([]byte, 0, len(b.raw)+2), b.raw)
		b.raw = quoted
		b.rawUnquoted = false
		b.rawPending = false
		return
	}
	switch b.kind {
	case scalarBool:
		if b.boolV {
			b.raw = append(b.raw[:0], "true"...)
		} else {
			b.raw = append(b.raw[:0], "false"...)
		}
	case scalarNumber:
		if b.decScale > 0 {
			b.raw = appendColumnarScaledInt64(b.raw[:0], b.intV, int(b.decScale))
		} else if b.isInt {
			b.raw = strconv.AppendInt(b.raw[:0], b.intV, 10)
		} else {
			b.raw = pginput.AppendFloat8(b.raw[:0], b.floatV)
		}
	}
	b.rawPending = false
}

func (b *scalarBound) jsonString() string {
	b.materializeRaw()
	return string(b.raw)
}

func parseScalarBound(raw []byte, jsonKind byte) (scalarBound, bool) {
	if len(raw) == 0 || len(raw) > maxStatScalarBytes {
		return scalarBound{}, false
	}
	switch jsonKind {
	case 't':
		return scalarBound{kind: scalarBool, boolV: true, raw: raw}, true
	case 'f':
		return scalarBound{kind: scalarBool, boolV: false, raw: raw}, true
	case 'n':
		if iv, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
			return scalarBound{kind: scalarNumber, intV: iv, isInt: true, floatV: float64(iv), raw: raw}, true
		}
		if fv, err := strconv.ParseFloat(string(raw), 64); err == nil && !math.IsNaN(fv) {
			return scalarBound{kind: scalarNumber, floatV: fv, raw: raw}, true
		}
		return scalarBound{}, false
	case '"':
		return scalarBound{kind: scalarString, raw: raw}, true
	default:
		return scalarBound{}, false
	}
}

func compareScalarBound(a, b scalarBound) int {
	if a.kind != b.kind {
		if a.kind < b.kind {
			return -1
		}
		return 1
	}
	switch a.kind {
	case scalarBool:
		if a.boolV == b.boolV {
			return 0
		}
		if !a.boolV && b.boolV {
			return -1
		}
		return 1
	case scalarNumber:
		if a.isInt && b.isInt && a.decScale == b.decScale {
			if a.intV < b.intV {
				return -1
			}
			if a.intV > b.intV {
				return 1
			}
			return 0
		}
		if a.floatV < b.floatV {
			return -1
		}
		if a.floatV > b.floatV {
			return 1
		}
		return 0
	case scalarString:
		if a.rawUnquoted && b.rawUnquoted {
			return bytes.Compare(a.raw, b.raw)
		}
		if a.rawUnquoted || b.rawUnquoted {
			aa, bb := a, b
			aa.materializeRaw()
			bb.materializeRaw()
			return compareJSONStrings(aa.raw, bb.raw)
		}
		return compareJSONStrings(a.raw, b.raw)
	default:
		return 0
	}
}

func compareJSONStrings(a, b []byte) int {
	// Fast path: neither JSON string contains an escape sequence.
	if len(a) >= 2 && len(b) >= 2 && bytes.IndexByte(a, '\\') < 0 && bytes.IndexByte(b, '\\') < 0 {
		return bytes.Compare(a[1:len(a)-1], b[1:len(b)-1])
	}
	var ua, ub string
	if errA := vibejson.Unmarshal(a, &ua); errA == nil {
		if errB := vibejson.Unmarshal(b, &ub); errB == nil {
			return strings.Compare(ua, ub)
		}
	}
	return bytes.Compare(a, b)
}

func unquoteJSONString(raw []byte) (string, bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return "", false
	}
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return string(inner), true
	}
	var s string
	if err := vibejson.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func clampHLL(est, nonNull uint64) uint64 {
	if nonNull == 0 {
		return 0
	}
	if est < 1 {
		return 1
	}
	if est > nonNull {
		return nonNull
	}
	return est
}

// colStatsAccumulator tracks both legacy ColumnStats fields and full VCS1
// column inputs (VCS1HLL with 1,024 registers, exact NDV <= 64, equi-depth
// histograms, MCVs, and avgWidth).
type colStatsAccumulator struct {
	name         string
	nullCount    uint64
	nonNullCount uint64
	hll          storeio.VCS1HLL
	hasMinMax    bool
	minVal       scalarBound
	maxVal       scalarBound

	// VCS1 typed observation state. Disabled when a column mixes incompatible
	// JSON types or contains objects/arrays.
	vcs1Kind    storeio.VCS1Kind
	vcs1Invalid bool
	vcs1Spec    storeio.VCS1ColSpec
	// Numeric tracking for Pearson correlation (bounded to vcs1CorrSampleCap).
	sampleFull bool
}

func (c *colStatsAccumulator) observeValue(raw []byte, kind byte, rowIdx uint64) {
	if kind == '0' { // JSON null
		c.nullCount++
		if !c.vcs1Invalid {
			c.vcs1Spec.AddNull()
		}
		return
	}
	c.nonNullCount++
	bound, ok := parseScalarBound(raw, kind)
	if ok {
		if !c.hasMinMax {
			minCopy := bound
			minCopy.raw = append(c.minVal.raw[:0], bound.raw...)
			maxCopy := bound
			maxCopy.raw = append(c.maxVal.raw[:0], bound.raw...)
			c.minVal = minCopy
			c.maxVal = maxCopy
			c.hasMinMax = true
		} else {
			if compareScalarBound(bound, c.minVal) < 0 {
				rawBuf := append(c.minVal.raw[:0], bound.raw...)
				c.minVal = bound
				c.minVal.raw = rawBuf
			}
			if compareScalarBound(bound, c.maxVal) > 0 {
				rawBuf := append(c.maxVal.raw[:0], bound.raw...)
				c.maxVal = bound
				c.maxVal.raw = rawBuf
			}
		}
	}

	// Track VCS1 typed stats and VCS1HLL.
	hllRecorded := false
	if !c.vcs1Invalid {
		if rowIdx >= vcs1FullSampleCap {
			c.sampleFull = true
		}
		switch kind {
		case 't', 'f':
			b := kind == 't'
			if c.vcs1Kind == 0 {
				c.vcs1Kind = storeio.VCS1KindBool
				c.vcs1Spec.Kind = storeio.VCS1KindBool
			} else if c.vcs1Kind != storeio.VCS1KindBool {
				c.vcs1Invalid = true
			}
			if !c.vcs1Invalid {
				if !c.sampleFull {
					c.vcs1Spec.AddBool(b)
				} else {
					c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(b))
				}
				hllRecorded = true
			}
		case 'n':
			if !ok {
				c.vcs1Invalid = true
			} else if bound.isInt {
				if c.vcs1Kind == 0 {
					c.vcs1Kind = storeio.VCS1KindInt64
					c.vcs1Spec.Kind = storeio.VCS1KindInt64
				} else if c.vcs1Kind == storeio.VCS1KindFloat64 {
					bound.isInt = false
					bound.floatV = float64(bound.intV)
				} else if c.vcs1Kind != storeio.VCS1KindInt64 {
					c.vcs1Invalid = true
				}
				if !c.vcs1Invalid {
					if c.vcs1Kind == storeio.VCS1KindInt64 {
						if !c.sampleFull {
							c.vcs1Spec.AddInt64(bound.intV)
						} else {
							c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyInt64(bound.intV))
						}
					} else {
						if !c.sampleFull {
							c.vcs1Spec.AddFloat64(bound.floatV)
						} else {
							c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(bound.floatV))
						}
					}
					hllRecorded = true
				}
			} else {
				if c.vcs1Kind == 0 {
					c.vcs1Kind = storeio.VCS1KindFloat64
					c.vcs1Spec.Kind = storeio.VCS1KindFloat64
				} else if c.vcs1Kind == storeio.VCS1KindInt64 {
					c.promoteIntToFloat()
				} else if c.vcs1Kind != storeio.VCS1KindFloat64 {
					c.vcs1Invalid = true
				}
				if !c.vcs1Invalid {
					if !c.sampleFull {
						c.vcs1Spec.AddFloat64(bound.floatV)
					} else {
						c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(bound.floatV))
					}
					hllRecorded = true
				}
			}
		case '"':
			if c.vcs1Kind == 0 {
				c.vcs1Kind = storeio.VCS1KindString
				c.vcs1Spec.Kind = storeio.VCS1KindString
			} else if c.vcs1Kind != storeio.VCS1KindString {
				c.vcs1Invalid = true
			}
			if !c.vcs1Invalid {
				s, sOK := unquoteJSONString(raw)
				if !sOK {
					c.vcs1Invalid = true
				} else {
					if !c.sampleFull {
						c.vcs1Spec.AddString(s)
					} else {
						hk := storeio.VCS1HashString(s)
						c.vcs1Spec.HLL.AddHash(vcs1Mix64(hk))
					}
					hllRecorded = true
				}
			}
		default:
			c.vcs1Invalid = true
		}
	}
	if !hllRecorded {
		c.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(string(raw))))
	}
}

func (c *colStatsAccumulator) promoteIntToFloat() {
	c.vcs1Kind = storeio.VCS1KindFloat64
	c.vcs1Spec.Kind = storeio.VCS1KindFloat64
	c.vcs1Spec.HLL.Reset()
	for i, k := range c.vcs1Spec.Values {
		iv := int64(k ^ (1 << 63))
		fk := storeio.VCS1OrderKeyFloat64(float64(iv))
		c.vcs1Spec.Values[i] = fk
		c.vcs1Spec.HLL.AddUint64(fk)
	}
}

func vcs1Mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// scanTopLevelJSONObject walks a validated JSON object's top-level key/value
// pairs in a single linear pass with zero heap allocations.
// kind is: '0' (null), 't' (true), 'f' (false), 'n' (number), '"' (string),
// '{' (object), '[' (array).
func scanTopLevelJSONObject(doc []byte, visit func(key, rawVal []byte, kind byte)) {
	n := len(doc)
	i := skipJSONSpace(doc, 0)
	if i >= n || doc[i] != '{' {
		return
	}
	i = skipJSONSpace(doc, i+1)
	if i >= n || doc[i] == '}' {
		return
	}
	for i < n {
		if doc[i] != '"' {
			return
		}
		keyStart := i + 1
		keyEnd := skipJSONString(doc, i)
		if keyEnd <= keyStart || keyEnd > n {
			return
		}
		keyBytes := doc[keyStart : keyEnd-1]
		if bytes.IndexByte(keyBytes, '\\') >= 0 {
			var unescaped string
			if err := vibejson.Unmarshal(doc[i:keyEnd], &unescaped); err == nil {
				keyBytes = []byte(unescaped)
			}
		}
		i = skipJSONSpace(doc, keyEnd)
		if i >= n || doc[i] != ':' {
			return
		}
		i = skipJSONSpace(doc, i+1)
		if i >= n {
			return
		}
		valStart := i
		valEnd, kind := skipJSONValue(doc, i)
		if valEnd <= valStart || valEnd > n {
			return
		}
		visit(keyBytes, doc[valStart:valEnd], kind)
		i = skipJSONSpace(doc, valEnd)
		if i >= n {
			return
		}
		if doc[i] == ',' {
			i = skipJSONSpace(doc, i+1)
			continue
		}
		if doc[i] == '}' {
			return
		}
		return
	}
}

func skipJSONSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// skipJSONString starts at the opening '"' and returns the index just past the
// closing '"'.
func skipJSONString(b []byte, i int) int {
	i++ // skip opening '"'
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return len(b)
}

func skipJSONValue(b []byte, i int) (int, byte) {
	if i >= len(b) {
		return i, 0
	}
	switch b[i] {
	case '"':
		return skipJSONString(b, i), '"'
	case '{', '[':
		kind := b[i]
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i = skipJSONString(b, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		return i, kind
	case 't':
		if i+4 <= len(b) {
			return i + 4, 't'
		}
		return len(b), 't'
	case 'f':
		if i+5 <= len(b) {
			return i + 5, 'f'
		}
		return len(b), 'f'
	case 'n':
		if i+4 <= len(b) {
			return i + 4, '0'
		}
		return len(b), '0'
	default:
		// Number
		start := i
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, 'n'
			}
			i++
		}
		if i > start {
			return i, 'n'
		}
		return i, 0
	}
}
