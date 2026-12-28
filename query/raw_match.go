package query

import (
	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// rawTopLevelScalarMatch scans a validated JSON value without building a
// structural tape. It is deliberately narrower than the general query
// parser: it handles an exact top-level key whose spelling is not escaped and
// returns complete=false when an escaped key could affect the answer. The
// durable reader has already validated its bytes, so a root that is not an
// object is a complete non-match; malformed input still falls back to the
// authoritative Segment path.
func rawTopLevelScalarMatch(
	src []byte,
	key string,
	lit scalar,
	text *[]byte,
) (matched, complete bool) {
	i := rawSkipSpace(src, 0)
	if i >= len(src) || src[i] != '{' {
		return false, true
	}
	i++
	for {
		i = rawSkipSpace(src, i)
		if i >= len(src) {
			return false, false
		}
		if src[i] == '}' {
			return matched, true
		}
		if src[i] != '"' {
			return false, false
		}
		keyStart := i
		keyEnd, escaped, ok := rawScanString(src, i)
		if !ok || escaped {
			// An escaped key can decode to key even when its raw spelling does
			// not equal key. Let the structural path handle that exact case.
			return false, false
		}
		isTarget := keyEnd-keyStart == len(key)+2 &&
			rawEqualString(src[keyStart+1:keyEnd-1], key)
		i = rawSkipSpace(src, keyEnd)
		if i >= len(src) || src[i] != ':' {
			return false, false
		}
		i = rawSkipSpace(src, i+1)
		valueStart := i
		valueEnd, ok := rawSkipValue(src, i)
		if !ok {
			return false, false
		}
		if isTarget {
			matched = rawEqualsScalar(
				vibejson.RawValue{Src: src[valueStart:valueEnd]}, lit, text,
			)
		}
		i = rawSkipSpace(src, valueEnd)
		if i >= len(src) {
			return false, false
		}
		switch src[i] {
		case ',':
			i++
		case '}':
			return matched, true
		default:
			return false, false
		}
	}
}

// rawTopLevelPathName recognizes a path whose value can be recovered while
// walking one top-level object. Dotted single-field paths already retain their
// decoded name. A one-token JSON pointer is equally cheap when it contains no
// escape: the bytes after the slash are the decoded member name verbatim.
func rawTopLevelPathName(path compiledPath) (string, bool) {
	if path.join != joinPathOuter || !path.topLevel {
		return "", false
	}
	return path.name, true
}

// rawTopLevelScalars extracts one row of simple top-level paths from a
// validated JSON object without building a structural tape. dst has one
// column per path and already contains a slot for row. Duplicate object keys
// retain the last value, matching Node.Get. An escaped key or a non-object
// root declines the lane because either can change JSON Pointer semantics.
func rawTopLevelScalars(
	src []byte,
	paths []compiledPath,
	dst [][]vibejson.RawValue,
	row int,
) bool {
	return rawTopLevelScalarsFiltered(src, paths, -1, -1, dst, row)
}

// rawTopLevelScalarsFiltered extracts one row of simple top-level paths from a
// validated JSON object without building a structural tape. Paths matching
// innerJoinSlot or skipCol are ignored (pass -1 to disable either filter).
func rawTopLevelScalarsFiltered(
	src []byte,
	paths []compiledPath,
	innerJoinSlot, skipCol int,
	dst [][]vibejson.RawValue,
	row int,
) bool {
	i := rawSkipSpace(src, 0)
	if i >= len(src) || src[i] != '{' {
		return false
	}
	i++
	for {
		i = rawSkipSpace(src, i)
		if i >= len(src) {
			return false
		}
		if src[i] == '}' {
			return true
		}
		if src[i] != '"' {
			return false
		}
		keyStart := i
		keyEnd, escaped, ok := rawScanString(src, i)
		if !ok || escaped {
			return false
		}
		i = rawSkipSpace(src, keyEnd)
		if i >= len(src) || src[i] != ':' {
			return false
		}
		i = rawSkipSpace(src, i+1)
		valueStart := i
		valueEnd, ok := rawSkipValue(src, i)
		if !ok {
			return false
		}
		key := src[keyStart+1 : keyEnd-1]
		value := vibejson.RawValue{Src: src[valueStart:valueEnd]}
		if innerJoinSlot < 0 && skipCol < 0 && len(paths) <= 3 {
			switch len(paths) {
			case 1:
				if rawEqualString(key, paths[0].name) {
					dst[0][row] = value
				}
			case 2:
				if rawEqualString(key, paths[0].name) {
					dst[0][row] = value
				} else if rawEqualString(key, paths[1].name) {
					dst[1][row] = value
				}
			case 3:
				if rawEqualString(key, paths[0].name) {
					dst[0][row] = value
				} else if rawEqualString(key, paths[1].name) {
					dst[1][row] = value
				} else if rawEqualString(key, paths[2].name) {
					dst[2][row] = value
				}
			}
		} else {
			for col := range paths {
				if col == skipCol || (innerJoinSlot >= 0 && paths[col].join == innerJoinSlot) {
					continue
				}
				if rawEqualString(key, paths[col].name) {
					dst[col][row] = value
					break
				}
			}
		}
		i = rawSkipSpace(src, valueEnd)
		if i >= len(src) {
			return false
		}
		switch src[i] {
		case ',':
			i++
		case '}':
			return true
		default:
			return false
		}
	}
}

func rawEqualString(value []byte, want string) bool {
	if len(value) != len(want) {
		return false
	}
	wantBytes := byteview.Bytes(want)
	for i, b := range value {
		if b != wantBytes[i] {
			return false
		}
	}
	return true
}

func rawSkipSpace(src []byte, i int) int {
	for i < len(src) {
		switch src[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func rawScanString(src []byte, start int) (end int, escaped, ok bool) {
	for i := start + 1; i < len(src); i++ {
		switch src[i] {
		case '\\':
			escaped = true
			i++
		case '"':
			return i + 1, escaped, true
		}
	}
	return 0, false, false
}

func rawSkipValue(src []byte, start int) (end int, ok bool) {
	if start >= len(src) {
		return 0, false
	}
	switch src[start] {
	case '"':
		end, _, ok = rawScanString(src, start)
		return end, ok
	case '{', '[':
		depth := 0
		for i := start; i < len(src); i++ {
			switch src[i] {
			case '"':
				var next int
				next, _, ok = rawScanString(src, i)
				if !ok {
					return 0, false
				}
				i = next - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
		}
		return 0, false
	default:
		for i := start; i < len(src); i++ {
			switch src[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, i > start
			}
		}
		return len(src), len(src) > start
	}
}

// scalarCountPath recognizes the exact plan shape handled by the fused count
// kernels. Keeping this proof in one place prevents a fast lane from silently
// widening to a query whose result or predicate semantics need the general
// executor.
func (p *plan) scalarCountEqualityPath() (compiledPath, scalar, bool) {
	if p.where == nil || p.where.kind != predCmp || p.where.op != Eq ||
		p.grouped || !p.singleRow || p.where.col < 0 ||
		p.where.col >= len(p.valuePaths) {
		return compiledPath{}, scalar{}, false
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return compiledPath{}, scalar{}, false
		}
	}
	return p.valuePaths[p.where.col], p.where.lit, true
}

// scalarCountIntegerOrderPath recognizes the strict ordered COUNT shape. The
// storage lane only accepts an actual int64 literal: decimal and floating
// literals retain the generic executor's exact-number semantics.
func (p *plan) scalarCountIntegerOrderPath() (compiledPath, scalar, Op, bool) {
	if p.where == nil || p.where.kind != predCmp ||
		!orderedRangeOp(p.where.op) || p.grouped || !p.singleRow ||
		p.where.col < 0 || p.where.col >= len(p.valuePaths) ||
		p.where.lit.kind != kindNumber || !p.where.lit.isInt {
		return compiledPath{}, scalar{}, 0, false
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return compiledPath{}, scalar{}, 0, false
		}
	}
	return p.valuePaths[p.where.col], p.where.lit, p.where.op, true
}

// scalarCountIntegerIntervalPath recognizes exactly two ordered integer
// comparisons conjoined on one path. The storage lane consumes a normalized
// half-open interval [lower, upper); an empty interval is represented by
// lower >= upper and remains exact without endpoint overflow.
func (p *plan) scalarCountIntegerIntervalPath() (
	path compiledPath,
	lower, upper int64,
	upperUnbounded bool,
	ok bool,
) {
	if p == nil || p.where == nil || p.where.kind != predAnd ||
		len(p.where.kids) != 2 || p.grouped || !p.singleRow {
		return compiledPath{}, 0, 0, false, false
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return compiledPath{}, 0, 0, false, false
		}
	}
	const maxInt64Value = int64(1<<63 - 1)
	var pathSet, lowerSet, upperSet, empty bool
	for _, kid := range p.where.kids {
		if kid == nil || kid.kind != predCmp || !orderedRangeOp(kid.op) ||
			kid.col < 0 || kid.col >= len(p.valuePaths) ||
			kid.lit.kind != kindNumber || !kid.lit.isInt {
			return compiledPath{}, 0, 0, false, false
		}
		candidate := p.valuePaths[kid.col]
		if !candidate.single {
			return compiledPath{}, 0, 0, false, false
		}
		if !pathSet {
			path, pathSet = candidate, true
		} else if path.indexPath() != candidate.indexPath() || path.join != candidate.join {
			return compiledPath{}, 0, 0, false, false
		}
		switch kid.op {
		case Gt:
			if lowerSet {
				return compiledPath{}, 0, 0, false, false
			}
			lowerSet = true
			if kid.lit.ival == maxInt64Value {
				// MaxInt64 + 1 is outside the int64 domain. Mark the
				// interval empty without overflowing the endpoint.
				lower, upper = maxInt64Value, maxInt64Value
				empty = true
			} else {
				lower = kid.lit.ival + 1
			}
		case Ge:
			if lowerSet {
				return compiledPath{}, 0, 0, false, false
			}
			lowerSet = true
			lower = kid.lit.ival
		case Lt:
			if upperSet {
				return compiledPath{}, 0, 0, false, false
			}
			upperSet = true
			upper = kid.lit.ival
		case Le:
			if upperSet {
				return compiledPath{}, 0, 0, false, false
			}
			upperSet = true
			if kid.lit.ival == maxInt64Value {
				upperUnbounded = true
				upper = maxInt64Value
			} else {
				upper = kid.lit.ival + 1
			}
		}
	}
	if !lowerSet || !upperSet {
		return compiledPath{}, 0, 0, false, false
	}
	if empty {
		upperUnbounded = false
		upper = lower
	}
	return path, lower, upper, upperUnbounded, true
}

// scalarIntegerExtremaPath recognizes the deliberately narrow durable
// aggregate lane: every output is MIN or MAX of the same named, single,
// outer path, with no predicate or relational operators left for the generic
// executor to evaluate. Numeric values that are absent, null, or otherwise
// non-integer remain the generic path's concern; the storage lane engages
// only after its complete target streams prove exact FOR integers.
func (p *plan) scalarIntegerExtremaPath() (compiledPath, bool) {
	if p == nil || p.where != nil || p.grouped || !p.singleRow ||
		p.runtimeSQLPaths || len(p.joins) != 0 || len(p.marks) != 0 ||
		len(p.columns) == 0 {
		return compiledPath{}, false
	}
	var path compiledPath
	pathSet := false
	for _, col := range p.columns {
		if (col.agg != aggMin && col.agg != aggMax) ||
			col.num < 0 || col.num >= len(p.numPaths) {
			return compiledPath{}, false
		}
		candidate := p.numPaths[col.num]
		if !candidate.single || candidate.join != joinPathOuter {
			return compiledPath{}, false
		}
		storagePath := candidate.indexPath()
		if storagePath == "" || storagePath == "/" {
			return compiledPath{}, false
		}
		if !pathSet {
			path, pathSet = candidate, true
			continue
		}
		if path.indexPath() != storagePath || path.join != candidate.join {
			return compiledPath{}, false
		}
	}
	return path, pathSet
}

func (p *plan) scalarCountPath() (compiledPath, scalar, bool) {
	path, lit, ok := p.scalarCountEqualityPath()
	if !ok || !path.single {
		return compiledPath{}, scalar{}, false
	}
	return path, lit, true
}

// rawEqualsScalar is the narrow comparison used by the fused scalar-count
// lanes. It preserves the query scalar contract: strings compare by decoded
// content and numbers by exact decimal value. Stored values have already
// passed JSON validation, so defensive failures are simply non-matches.
func rawEqualsScalar(raw vibejson.RawValue, lit scalar, text *[]byte) bool {
	switch lit.kind {
	case kindBool:
		value, ok := raw.Bool()
		return ok && value == lit.bval
	case kindNumber:
		value, ok := raw.NumberBytes()
		return ok && filterterm.CompareValidatedJSONNumbers(value, lit.num) == 0
	case kindString:
		if value, ok := raw.StringBytes(); ok {
			return rawEqualString(value, lit.sval)
		}
		bytes := raw.Bytes()
		if len(bytes) == 0 || bytes[0] != '"' {
			return false
		}
		decoded, ok, err := raw.AppendText((*text)[:0])
		if err != nil || !ok {
			return false
		}
		*text = decoded
		return rawEqualString(decoded, lit.sval)
	default:
		return false
	}
}
